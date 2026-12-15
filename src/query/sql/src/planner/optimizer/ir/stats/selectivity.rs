// Copyright 2021 Datafuse Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::collections::HashMap;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::Constant;
use databend_common_expression::ConstantFolder;
use databend_common_expression::Domain;
use databend_common_expression::Expr;
use databend_common_expression::ExprVisitor;
use databend_common_expression::FunctionContext;
use databend_common_expression::Scalar;
use databend_common_expression::StatEvaluator;
use databend_common_expression::stat_distribution::ArgStat;
use databend_common_expression::stat_distribution::StatCardinality;
use databend_common_expression::stat_distribution::StatCount;
use databend_common_expression::types::DataType;
use databend_common_expression::types::nullable::NullableDomain;
use databend_common_expression::visit_expr;
use databend_common_functions::BUILTIN_FUNCTIONS;
use jiff::Zoned;
use jiff::tz::TimeZone;

use super::constraint::ValueConstraint;
use super::constraint::clear_for_empty_result;
use crate::ColumnBinding;
use crate::Symbol;
use crate::optimizer::ir::ColumnStat;
use crate::optimizer::ir::ColumnStatSet;
use crate::plans::ComparisonOp;
use crate::plans::FunctionCall;
use crate::plans::ScalarExpr;

/// A default selectivity factor for a predicate
/// that we cannot estimate the selectivity for it.
/// This factor comes from the paper
/// "Access Path Selection in a Relational Database Management System"
pub const DEFAULT_SELECTIVITY: f64 = 1f64 / 5f64;
/// A non-zero floor for predicates whose column statistics estimate no matches.
///
/// Column statistics can lag behind appended data, so an estimated zero must not
/// become a proof that the input is empty. Using the generic unknown fallback
/// here is also too pessimistic for large tables: it turns a narrow out-of-range
/// predicate into 20% of the table and can reverse the hash-join build side.
pub const SMALL_SELECTIVITY: f64 = 1f64 / 2500f64;
pub const UNKNOWN_COL_STATS_FILTER_SEL_LOWER_BOUND: f64 = 0.5_f64;
pub const MAX_SELECTIVITY: f64 = 1f64;

/// Some constants for like predicate selectivity estimation.
const FIXED_CHAR_SEL: f64 = 0.5;
const ANY_CHAR_SEL: f64 = 0.9; // not 1, since it won't match end-of-string
const FULL_WILDCARD_SEL: f64 = 2.0;

pub struct SelectivityEstimator {
    cardinality: StatCardinality,
    column_stats: ColumnStatSet,
    overrides: ColumnStatSet,
    proven_empty: bool,
    statistics_zero_fallback: bool,
    /// Selectivity of the last applied predicates with every stale range
    /// estimate replaced by the unknown-filter fallback. Non-stale conjuncts
    /// keep their statistics-based selectivity, so adding a predicate can only
    /// tighten the conservative bound derived from it.
    bound_selectivity: f64,
}

impl SelectivityEstimator {
    pub fn new(input_stat: ColumnStatSet, cardinality: StatCardinality) -> Self {
        Self {
            cardinality,
            column_stats: input_stat,
            overrides: ColumnStatSet::new(),
            proven_empty: cardinality == StatCardinality::Exact(0),
            statistics_zero_fallback: false,
            bound_selectivity: MAX_SELECTIVITY,
        }
    }

    /// Returns true when the predicates deterministically produce no rows.
    ///
    /// This is deliberately stronger than an estimated cardinality of zero.
    pub fn is_proven_empty(&self) -> bool {
        self.proven_empty
    }

    /// Conservative output bound used for cardinality-sensitive physical choices.
    ///
    /// A statistics-derived zero uses a small expected cardinality for join
    /// ordering, while this bound treats the stale range predicate as a generic
    /// unknown filter so stale statistics cannot make a large input look safe to
    /// broadcast. The remaining conjuncts keep their statistics-based
    /// selectivity: a selective equality predicate bounds the output whether or
    /// not the range statistics are stale.
    pub fn max_cardinality(&self, estimated_cardinality: f64, input_max_cardinality: f64) -> f64 {
        if self.statistics_zero_fallback {
            self.bound_cardinality(estimated_cardinality, input_max_cardinality)
        } else {
            estimated_cardinality
        }
    }

    /// Applies the conservative selectivity of the last applied predicates to an
    /// input bound that is itself conservative (for example a stale range scan
    /// below a filter), so the bound keeps shrinking through selective filters.
    pub fn bound_cardinality(&self, estimated_cardinality: f64, input_max_cardinality: f64) -> f64 {
        (input_max_cardinality * self.bound_selectivity).max(estimated_cardinality)
    }

    pub fn uses_stale_range_statistics(&self) -> bool {
        self.statistics_zero_fallback
    }

    fn merged_column_stats(&self) -> ColumnStatSet {
        let mut merged = self.column_stats.clone();
        merged.extend(self.overrides.clone());
        merged
    }

    pub fn column_stats(&self) -> ColumnStatSet {
        self.merged_column_stats()
    }

    pub fn into_column_stats(self) -> ColumnStatSet {
        if self.overrides.is_empty() {
            return self.column_stats;
        }
        let mut merged = self.column_stats;
        merged.extend(self.overrides);
        merged
    }

    pub fn apply(&mut self, predicates: &[ScalarExpr]) -> Result<f64> {
        if self.cardinality == StatCardinality::Exact(0) {
            self.bound_selectivity = 0.0;
            self.clear_column_stats_for_empty_result();
            return Ok(0.0);
        }

        let scalar_expr = match predicates {
            [pred] => pred.clone(),
            predicates => ScalarExpr::FunctionCall(FunctionCall {
                span: None,
                func_name: "and_filters".to_string(),
                params: vec![],
                arguments: predicates.to_vec(),
            }),
        };
        let expr = scalar_expr.as_expr()?;
        // Statistics derivation has no query context, so it folds with
        // `FunctionContext::default()`. Query-time functions such as `now()` and
        // `today()` stay symbolic in the logical plan and would fold to the Unix
        // epoch here, turning `ts < now()` into a provably false predicate. Keep
        // non-deterministic predicates unfolded, so nothing derived from them
        // can prove the filter empty; the visitor below estimates their
        // comparisons against the planning-time clock instead.
        let (expr, output_domain) = if expr.is_deterministic(&BUILTIN_FUNCTIONS) {
            let input_domains = self.build_constraint_domains(&expr)?;
            ConstantFolder::fold_with_domain(
                &expr,
                &input_domains,
                &FunctionContext::default(),
                &BUILTIN_FUNCTIONS,
            )
        } else {
            (expr, None)
        };

        // ConstantFolder owns expression/domain reasoning: boolean shortcuts and
        // contradictions visible from input column domains. It can still leave
        // SQL-truthy constants such as `WHERE 1`, so handle constant predicates
        // here before falling through to estimation rules.
        if let Expr::Constant(constant) = &expr {
            return match constant_filter_truthiness(&constant.scalar) {
                Some(true) => {
                    self.bound_selectivity = MAX_SELECTIVITY;
                    Ok(self.cardinality.value())
                }
                Some(false) => {
                    self.proven_empty = true;
                    self.bound_selectivity = 0.0;
                    self.clear_column_stats_for_empty_result();
                    Ok(0.0)
                }
                None => {
                    // Non-boolean constants can survive folding in legacy SQL
                    // truthiness paths. Leave the exact interpretation to
                    // execution and use the normal unknown-filter fallback.
                    let selectivity =
                        self.update_other_statistic_by_selectivity(Selectivity::Unknown);
                    Ok(self.cardinality.value() * selectivity)
                }
            };
        }
        if output_domain.as_ref().is_some_and(|domain| match domain {
            Domain::Boolean(domain)
            | Domain::Nullable(NullableDomain {
                value: Some(box Domain::Boolean(domain)),
                ..
            }) => !domain.has_true,
            _ => false,
        }) {
            // These domains contain only type constraints and exact all-null
            // facts, so an expression with no true result is deterministically
            // false for every input row.
            self.proven_empty = true;
            self.bound_selectivity = 0.0;
            self.clear_column_stats_for_empty_result();
            return Ok(0.0);
        }

        let mut visitor = SelectivityVisitor {
            cardinality: self.cardinality,
            selectivity: Selectivity::Unknown,
            column_stats: &self.column_stats,
            overrides: ColumnStatSet::new(),
        };
        visitor.visit_expr(&expr)?;

        let SelectivityVisitor {
            selectivity,
            overrides,
            ..
        } = visitor;
        self.overrides = overrides;
        let selectivity = self.update_other_statistic_by_selectivity(selectivity);

        Ok(self.cardinality.value() * selectivity)
    }

    fn build_constraint_domains(
        &self,
        expr: &Expr<ColumnBinding>,
    ) -> Result<HashMap<ColumnBinding, Domain>> {
        expr.column_refs()
            .into_iter()
            .map(|(binding, data_type)| {
                if matches!(data_type, DataType::Nullable(_))
                    && let StatCardinality::Exact(cardinality) = self.cardinality
                    && self
                        .column_stats
                        .get(&binding.index)
                        .is_some_and(|stat| stat.null_count == StatCount::Exact(cardinality))
                {
                    return Ok((
                        binding,
                        Domain::Nullable(NullableDomain {
                            has_null: true,
                            value: None,
                        }),
                    ));
                }

                Ok((binding, Domain::full(&data_type)))
            })
            .collect()
    }

    fn clear_column_stats_for_empty_result(&mut self) {
        for (index, column_stat) in &self.column_stats {
            let mut column_stat = column_stat.clone();
            clear_for_empty_result(&mut column_stat);
            self.overrides.insert(*index, column_stat);
        }
    }

    // Update other columns' statistic according to selectivity.
    pub fn update_other_statistic_by_selectivity(&mut self, selectivity: Selectivity) -> f64 {
        let (selectivity, bound_selectivity) = match selectivity {
            Selectivity::Unknown => (DEFAULT_SELECTIVITY, DEFAULT_SELECTIVITY),
            Selectivity::LowerBound => (
                UNKNOWN_COL_STATS_FILTER_SEL_LOWER_BOUND,
                UNKNOWN_COL_STATS_FILTER_SEL_LOWER_BOUND,
            ),
            Selectivity::StatisticsZero(StaleRangeSelectivity { expected, bound }) => {
                self.statistics_zero_fallback = true;
                (expected, bound)
            }
            Selectivity::Zero => {
                self.proven_empty = true;
                self.bound_selectivity = 0.0;
                self.clear_column_stats_for_empty_result();
                return 0.0;
            }
            Selectivity::All => {
                self.bound_selectivity = MAX_SELECTIVITY;
                return MAX_SELECTIVITY;
            }
            Selectivity::N(n) => (n, n),
        };
        self.bound_selectivity = bound_selectivity;

        if selectivity == MAX_SELECTIVITY {
            return selectivity;
        }
        if selectivity == 0.0 {
            return selectivity;
        }

        for (index, column_stat) in &self.column_stats {
            if self.overrides.contains_key(index) {
                continue;
            }
            let mut column_stat = column_stat.clone();
            apply_unconstrained_filter(&mut column_stat, selectivity);

            self.overrides.insert(*index, column_stat);
        }

        selectivity
    }
}

fn constant_filter_truthiness(scalar: &Scalar) -> Option<bool> {
    match scalar {
        Scalar::Null => Some(false),
        Scalar::Boolean(value) => Some(*value),
        _ => scalar
            .clone()
            .to_datum()
            .and_then(|datum| datum.as_double().ok())
            .map(|value| value != 0.0),
    }
}

fn apply_unconstrained_filter(column_stat: &mut ColumnStat, selectivity: f64) {
    column_stat.ndv = column_stat.ndv.reduce_by_selectivity(selectivity);
    column_stat.null_count = column_stat.null_count.reduce_by_selectivity(selectivity);

    if let Some(histogram) = &mut column_stat.histogram {
        if histogram.accuracy() {
            // If selectivity < 0.2, most buckets are invalid and
            // the accuracy histogram can be discarded.
            // Todo: find a better way to update histogram.
            if selectivity < 0.2 {
                column_stat.histogram = None;
            }
        } else if column_stat.ndv.expected as u64 <= 2 {
            column_stat.histogram = None;
        } else {
            histogram.scale_counts(selectivity);
        }
    }
}

fn as_comparison(expr: &Expr<ColumnBinding>) -> Option<(ComparisonOp, &ExprCall)> {
    let Expr::FunctionCall(call) = expr else {
        return None;
    };
    let op = ComparisonOp::try_from_func_name(&call.function.signature.name)?;
    Some((op, call))
}

/// Limits what an estimate made with the planning-time clock may claim.
///
/// The clock exists to recognise a selective query-time window, which the
/// unknown-filter default overestimates badly on a large table. It must not
/// raise an estimate above that default: a window matching most rows would
/// then drop out of a conjunction (which keeps the smallest conjunct) and the
/// filtered input would look as large as an unfiltered one, flipping the
/// hash-join build side the other way.
fn cap_planning_clock_selectivity(selectivity: Selectivity) -> Selectivity {
    match selectivity {
        Selectivity::N(n) if n >= DEFAULT_SELECTIVITY => Selectivity::Unknown,
        selectivity => selectivity,
    }
}

/// Zero-argument functions that are constant within one query execution.
///
/// They are registered as non-deterministic because their value changes
/// between executions, but for cardinality estimation the planning-time clock
/// is a good stand-in for the execution-time one.
const QUERY_TIME_FUNCTIONS: &[&str] = &["now", "today", "yesterday", "tomorrow"];

/// Function context used only to estimate comparisons against query-time
/// functions.
///
/// Statistics derivation has no query context, so this reads the wall clock in
/// UTC. The value may differ slightly from the one the query executes with (a
/// cached plan, a session time zone shifting `today()` by a day), which is
/// acceptable for an estimate and is the reason it must never feed constant
/// folding or an emptiness proof.
fn query_time_estimation_context() -> FunctionContext {
    FunctionContext {
        now: Zoned::now().with_time_zone(TimeZone::UTC),
        ..Default::default()
    }
}

#[derive(Clone)]
struct SelectivityVisitor<'a> {
    cardinality: StatCardinality,
    selectivity: Selectivity,
    column_stats: &'a ColumnStatSet,
    overrides: ColumnStatSet,
}

/// Selectivity of a predicate whose range statistics estimate no matches.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct StaleRangeSelectivity {
    /// Small non-zero selectivity used for the expected cardinality only.
    pub expected: f64,
    /// Conservative selectivity for the risk bound: the stale range predicate
    /// counts as an unknown filter while the other conjuncts keep their
    /// statistics-based selectivity.
    pub bound: f64,
}

#[derive(Debug, Clone, Copy, Default, enum_as_inner::EnumAsInner)]
pub enum Selectivity {
    #[default]
    Unknown,
    LowerBound,
    /// Column statistics estimate no matches, but may lag behind appended data.
    StatisticsZero(StaleRangeSelectivity),
    // A deterministic false predicate produced by constants, boolean logic, or
    // exact local rules. This is stronger than an estimated `N(0.0)`.
    Zero,
    // A deterministic true predicate produced by constants, boolean logic, or
    // exact local rules. This is stronger than an estimated `N(1.0)`.
    All,
    N(f64),
}

type ExprCall = databend_common_expression::FunctionCall<ColumnBinding>;

impl Selectivity {
    fn checked_estimate(value: f64) -> Result<Self> {
        // A generic statistics-derived zero is not proof of emptiness. Callers
        // with narrower semantics (currently range comparisons) may replace it
        // with StatisticsZero before using the unknown fallback.
        if value == 0.0 {
            return Ok(Selectivity::Unknown);
        }
        if value.is_finite() && (0.0..=1.0).contains(&value) {
            return Ok(Selectivity::N(value));
        }

        let msg = format!("invalid selectivity estimate: {value:?}");
        log::warn!(msg; "Invalid selectivity estimate");
        Ok(Selectivity::Unknown)
    }
}

impl SelectivityVisitor<'_> {
    fn build_input_stats<'s>(
        &'s self,
        expr: &Expr<ColumnBinding>,
    ) -> Result<Option<HashMap<ColumnBinding, ArgStat<'s>>>> {
        let column_refs = expr.column_refs();
        if column_refs.is_empty() {
            return Ok(None);
        }

        let mut input_stats = HashMap::with_capacity(column_refs.len());
        for (binding, data_type) in column_refs {
            let Some(column_stat) = self.get_column_stat(binding.index) else {
                return Ok(None);
            };

            match data_type.remove_nullable() {
                DataType::Boolean
                | DataType::Binary
                | DataType::String
                | DataType::Number(_)
                | DataType::Decimal(_)
                | DataType::Date
                | DataType::Timestamp => (),
                _ => return Ok(None),
            }

            match column_stat.to_arg_stat(&data_type) {
                Ok(arg_stat) => {
                    input_stats.insert(binding, arg_stat);
                }
                Err(msg) => {
                    return if cfg!(debug_assertions) {
                        Err(ErrorCode::Internal(format!(
                            "Failed to_arg_stat {msg} {:?} {:?}",
                            column_stat, data_type
                        )))
                    } else {
                        log::warn!(data_type:?, msg; "to_arg_stat failed");
                        Ok(None)
                    };
                }
            }
        }

        Ok(Some(input_stats))
    }

    fn compute_comparison(&mut self, op: ComparisonOp, func: &ExprCall) -> Result<Selectivity> {
        let (selectivity, overrides_before_clock) = self.compute_uncapped_comparison(op, func)?;
        let Some(overrides_before_clock) = overrides_before_clock else {
            return Ok(selectivity);
        };
        let selectivity = cap_planning_clock_selectivity(selectivity);
        if matches!(selectivity, Selectivity::Unknown) {
            // An unknown filter knows nothing about the column either: drop the
            // range the clock value narrowed it to, so the column statistics
            // are scaled with the others instead of keeping every distinct
            // value for a fifth of the rows.
            self.overrides = overrides_before_clock;
        }
        Ok(selectivity)
    }

    /// Estimates a comparison without the planning-clock cap.
    ///
    /// When the estimate relies on the planning-time clock, the column
    /// statistics overrides as they were before it are returned as well. The
    /// caller applies [`cap_planning_clock_selectivity`] to the predicate it
    /// finally estimates, which for `NOT (comparison)` is the negated
    /// selectivity, and can restore the overrides if that is an unknown filter.
    fn compute_uncapped_comparison(
        &mut self,
        op: ComparisonOp,
        func: &ExprCall,
    ) -> Result<(Selectivity, Option<ColumnStatSet>)> {
        if Expr::FunctionCall(func.clone()).is_deterministic(&BUILTIN_FUNCTIONS) {
            return Ok((self.compute_deterministic_comparison(op, func)?, None));
        }

        // A bound such as `now()` or `subtract_minutes(now(), 30)` is constant
        // within one execution. Estimate against the planning-time clock rather
        // than falling back to the unknown-filter default: on a large table a
        // flat 20% for a narrow time window can exceed every dimension table
        // and flip the hash-join build side onto them.
        let Some(func) = self.fold_query_time_functions(func) else {
            return Ok((Selectivity::Unknown, None));
        };
        let overrides_before_clock = self.overrides.clone();
        let selectivity = match self.compute_deterministic_comparison(op, &func) {
            // The clock value is only an estimate of the execution-time one, so
            // it may refine the selectivity but never prove the filter empty or
            // always true.
            Ok(Selectivity::Zero | Selectivity::All) => Selectivity::Unknown,
            Ok(selectivity) => selectivity,
            // Nor may it fail planning: an error raised for the substituted
            // value (for example the constant checks of `x % 0 = <value>`) says
            // nothing about the value the query will execute with. Log the
            // error code only; the message can quote column statistics.
            Err(err) => {
                let code = err.code();
                log::warn!(code; "Failed to estimate a comparison against a query-time function");
                Selectivity::Unknown
            }
        };
        Ok((selectivity, Some(overrides_before_clock)))
    }

    /// Replaces query-time functions in the comparison arguments with their
    /// value under the estimation context and folds the arguments.
    ///
    /// Returns `None` when the comparison is still non-deterministic afterwards
    /// (for example `rand()`), in which case it stays an unknown filter.
    fn fold_query_time_functions(&self, func: &ExprCall) -> Option<ExprCall> {
        struct QueryTimeFolder<'a> {
            func_ctx: &'a FunctionContext,
        }

        impl ExprVisitor<ColumnBinding> for QueryTimeFolder<'_> {
            fn enter_function_call(
                &mut self,
                call: &ExprCall,
            ) -> std::result::Result<Option<Expr<ColumnBinding>>, Self::Error> {
                if call.args.is_empty()
                    && QUERY_TIME_FUNCTIONS.contains(&call.function.signature.name.as_str())
                {
                    let (folded, _) = ConstantFolder::fold(
                        &Expr::FunctionCall(call.clone()),
                        self.func_ctx,
                        &BUILTIN_FUNCTIONS,
                    );
                    return Ok(folded.is_constant().then_some(folded));
                }
                Self::visit_function_call(call, self)
            }
        }

        let func_ctx = query_time_estimation_context();
        let mut folder = QueryTimeFolder {
            func_ctx: &func_ctx,
        };
        let args = func
            .args
            .iter()
            .map(|arg| {
                let Ok(replaced) = visit_expr(arg, &mut folder);
                let arg = replaced.unwrap_or_else(|| arg.clone());
                if !arg.is_deterministic(&BUILTIN_FUNCTIONS) {
                    return None;
                }
                let (folded, _) = ConstantFolder::fold(&arg, &func_ctx, &BUILTIN_FUNCTIONS);
                Some(folded)
            })
            .collect::<Option<Vec<_>>>()?;

        Some(ExprCall {
            args,
            ..func.clone()
        })
    }

    fn compute_deterministic_comparison(
        &mut self,
        op: ComparisonOp,
        func: &ExprCall,
    ) -> Result<Selectivity> {
        let left = &func.args[0];
        let right = &func.args[1];
        match (left, right) {
            (Expr::ColumnRef(column_ref), Expr::Constant(constant))
            | (Expr::Constant(constant), Expr::ColumnRef(column_ref)) => {
                let column_index = column_ref.id.index;
                let Some(mut column_stat) = self.get_column_stat(column_index).cloned() else {
                    // The column is derived column, give a small selectivity currently.
                    // Need to improve it later.
                    // Another case: column is from system table, such as numbers. We shouldn't use numbers() table to test cardinality estimation.
                    return Ok(Selectivity::LowerBound);
                };
                let op = if left.is_constant() { op.reverse() } else { op };
                let selectivity = self.derive_function_selectivity(
                    func,
                    matches!(
                        op,
                        ComparisonOp::LT | ComparisonOp::LTE | ComparisonOp::GT | ComparisonOp::GTE
                    ),
                )?;

                let can_apply_constant_constraint = {
                    use DataType::*;
                    matches!(
                        (
                            column_ref.data_type.remove_nullable(),
                            constant.data_type.remove_nullable(),
                        ),
                        (Number(_), Number(_))
                            | (Boolean, Boolean)
                            | (String, String)
                            | (Binary, Binary)
                            | (Date, Date)
                            | (Timestamp, Timestamp)
                            | (Decimal(_), Decimal(_))
                    )
                };
                if !can_apply_constant_constraint {
                    return Ok(selectivity);
                }
                let Some(const_datum) = constant.scalar.clone().to_datum() else {
                    return Ok(selectivity);
                };
                let constraint = ValueConstraint::from_comparison(op, const_datum);
                constraint.apply(&mut column_stat, selectivity)?;
                self.overrides.insert(column_index, column_stat);
                return Ok(selectivity);
            }
            (Expr::FunctionCall(func), Expr::Constant(val))
                if op == ComparisonOp::Equal && func.function.signature.name == "modulo" =>
            {
                if let Expr::Constant(mod_num) = &func.args[1]
                    && let Some(mod_num) = mod_num.scalar.clone().to_datum()
                {
                    let mod_num = mod_num.as_double()?;
                    if mod_num == 0.0 {
                        return Err(ErrorCode::SemanticError("modulus by zero".to_string()));
                    }
                    // `Zero` is treated as a proof of emptiness downstream
                    // (`precise_cardinality = Some(0)`), so it must only be
                    // claimed when no value can satisfy the predicate. The
                    // remainder takes the sign of the dividend and is bounded
                    // by `|x % m| < |m|`, so compare magnitudes; a negative
                    // modulus such as `x % -10 = 5` is satisfiable.
                    let mod_abs = mod_num.abs();
                    return if let Some(remainder) = val.scalar.clone().to_datum()
                        && remainder.as_double()?.abs() >= mod_abs
                    {
                        Ok(Selectivity::Zero)
                    } else {
                        Selectivity::checked_estimate(1.0 / mod_abs)
                    };
                }
            }
            _ => (),
        }

        self.derive_function_selectivity(func, false)
    }

    fn derive_function_selectivity(
        &self,
        func: &ExprCall,
        preserve_statistics_zero: bool,
    ) -> Result<Selectivity> {
        let cardinality = match self.cardinality {
            StatCardinality::Estimate(0.0) => return Ok(Selectivity::N(0.0)),
            cardinality => cardinality.value(),
        };
        let expr = Expr::FunctionCall(func.clone());
        // Non-deterministic arguments (`now()`, `today()`, `rand()`, ...) cannot be
        // evaluated without the query context; the default context would read
        // them as the Unix epoch and report a statistics-derived zero.
        if !expr.is_deterministic(&BUILTIN_FUNCTIONS) {
            return Ok(Selectivity::Unknown);
        }
        let Some(input_stats) = self.build_input_stats(&expr)? else {
            return Ok(Selectivity::Unknown);
        };
        let Some(stat) = StatEvaluator::run(
            &expr,
            &FunctionContext::default(),
            &BUILTIN_FUNCTIONS,
            self.cardinality,
            &input_stats,
        )?
        else {
            return Ok(Selectivity::Unknown);
        };

        let stat = stat.as_ref();
        let Some(distr) = stat.boolean_distribution() else {
            return Ok(Selectivity::Unknown);
        };
        let value = distr.true_count.expected / cardinality;
        if preserve_statistics_zero && value == 0.0 {
            Ok(Selectivity::StatisticsZero(StaleRangeSelectivity {
                expected: SMALL_SELECTIVITY,
                bound: DEFAULT_SELECTIVITY,
            }))
        } else {
            Selectivity::checked_estimate(value)
        }
    }

    // The method uses probability predication to compute like selectivity.
    // The core idea is from postgresql.
    fn compute_like(&mut self, func: &ExprCall) -> Result<Selectivity> {
        let Expr::Constant(Constant {
            scalar: Scalar::String(patt),
            ..
        }) = &func.args[1]
        else {
            return Ok(Selectivity::Unknown);
        };
        let mut sel = 1.0_f64;

        // Skip any leading %; it's already factored into initial sel
        let mut chars = patt.chars().peekable();
        if matches!(chars.peek(), Some(&'%') | Some(&'_')) {
            chars.next(); // consume the leading %
        }

        while let Some(c) = chars.next() {
            match c {
                '%' => sel *= FULL_WILDCARD_SEL,
                '_' => sel *= ANY_CHAR_SEL,
                '\\' => {
                    if chars.peek().is_some() {
                        chars.next();
                    }
                    sel *= FIXED_CHAR_SEL;
                }
                _ => sel *= FIXED_CHAR_SEL,
            }
        }

        // Could get sel > 1 if multiple wildcards
        if sel > 1.0 {
            sel = 1.0;
        }
        Ok(Selectivity::N(sel))
    }

    fn compute_is_not_null(&mut self, expr: &Expr<ColumnBinding>) -> Result<Selectivity> {
        let Expr::ColumnRef(column_ref) = expr else {
            return Ok(Selectivity::Unknown);
        };
        let Some(column_stat) = self.get_column_stat(column_ref.id.index) else {
            return Ok(Selectivity::Unknown);
        };
        match self.cardinality {
            StatCardinality::Estimate(0.0) => Ok(Selectivity::N(0.0)),
            StatCardinality::Exact(cardinality) => {
                let cardinality = cardinality as f64;
                Selectivity::checked_estimate(
                    (cardinality - column_stat.null_count.expected()) / cardinality,
                )
            }
            StatCardinality::Estimate(cardinality) => Selectivity::checked_estimate(
                (cardinality - column_stat.null_count.expected()) / cardinality,
            ),
        }
    }

    fn get_column_stat(&self, index: Symbol) -> Option<&ColumnStat> {
        self.overrides
            .get(&index)
            .or_else(|| self.column_stats.get(&index))
    }

    fn spawn_child(&self) -> SelectivityVisitor<'_> {
        SelectivityVisitor {
            cardinality: self.cardinality,
            selectivity: Selectivity::Unknown,
            column_stats: self.column_stats,
            overrides: self.overrides.clone(),
        }
    }

    fn visit_expr(&mut self, expr: &Expr<ColumnBinding>) -> Result<()> {
        match expr {
            Expr::Constant(constant) => {
                // Top-level constants are consumed in SelectivityEstimator::apply.
                // Nested constants can still appear after domain folding, so keep
                // their boolean identity for logical composition.
                self.selectivity = constant_filter_truthiness(&constant.scalar)
                    .map(|value| {
                        if value {
                            Selectivity::All
                        } else {
                            Selectivity::Zero
                        }
                    })
                    .unwrap_or(Selectivity::Unknown);
                Ok(())
            }
            Expr::ColumnRef(_) => {
                self.selectivity = Selectivity::LowerBound;
                Ok(())
            }
            Expr::Cast(cast) => self.visit_expr(&cast.expr),
            Expr::FunctionCall(func) => self.visit_function_call(func),
            Expr::LambdaFunctionCall(_) => {
                self.selectivity = Selectivity::Unknown;
                Ok(())
            }
        }
    }

    fn visit_function_call(&mut self, func: &ExprCall) -> Result<()> {
        let func_name = func.function.signature.name.as_str();
        match func_name {
            "and_filters" => {
                // Logical composition here combines estimates for predicates that
                // survived constant folding. It should not duplicate expression-only
                // boolean simplification such as `false AND x`.
                let mut has_unknown = false;
                let mut has_lower_bound = false;
                let mut has_statistics_zero = false;
                let mut has_zero = false;
                let mut has_n = false;
                let mut acc = 1.0_f64;
                // Conservative counterpart of `acc`: stale range estimates
                // contribute their unknown-filter bound instead of the small
                // expected selectivity, every other conjunct contributes the
                // same value as in `acc`.
                let mut bound_acc = 1.0_f64;
                for arg in &func.args {
                    let mut sub_visitor = self.spawn_child();
                    sub_visitor.visit_expr(arg)?;
                    match sub_visitor.selectivity {
                        Selectivity::Unknown => has_unknown = true,
                        Selectivity::LowerBound => has_lower_bound = true,
                        Selectivity::StatisticsZero(StaleRangeSelectivity { expected, bound }) => {
                            has_statistics_zero = true;
                            acc = acc.min(expected);
                            bound_acc = bound_acc.min(bound);
                        }
                        Selectivity::Zero => {
                            has_zero = true;
                            acc = 0.0;
                            bound_acc = 0.0;
                        }
                        Selectivity::All => {}
                        Selectivity::N(n) => {
                            has_n = true;
                            acc = acc.min(n);
                            bound_acc = bound_acc.min(n);
                        }
                    }
                    self.overrides.extend(sub_visitor.overrides);
                }

                self.selectivity = if has_zero {
                    Selectivity::Zero
                } else if !has_unknown && !has_lower_bound && !has_n && !has_statistics_zero {
                    Selectivity::All
                } else if has_statistics_zero && acc < DEFAULT_SELECTIVITY {
                    // With the stale conjunct treated as unknown, the conjunction
                    // would resolve to `min(bound_acc, DEFAULT_SELECTIVITY)`; the
                    // stale bound itself never exceeds `DEFAULT_SELECTIVITY`, so
                    // `bound_acc` already is that value.
                    Selectivity::StatisticsZero(StaleRangeSelectivity {
                        expected: acc,
                        bound: bound_acc,
                    })
                } else if (!has_unknown && !has_lower_bound) || acc < DEFAULT_SELECTIVITY {
                    Selectivity::N(acc)
                } else if has_unknown {
                    Selectivity::Unknown
                } else if has_lower_bound {
                    Selectivity::LowerBound
                } else {
                    Selectivity::Unknown
                };
            }

            "or_filters" => {
                // Keep constant false as `Zero` for boolean composition, but keep
                // numeric `N(0.0)` as an estimate that does not prove emptiness.
                let mut has_unknown = false;
                let mut has_lower_bound = false;
                let mut has_zero = false;
                let mut has_all = false;
                let mut acc = 0.0_f64;
                let mut has_numeric_selectivity = false;
                for arg in &func.args {
                    let mut sub_visitor = self.spawn_child();
                    sub_visitor.visit_expr(arg)?;
                    match sub_visitor.selectivity {
                        Selectivity::Unknown | Selectivity::StatisticsZero(_) => {
                            // A statistics-derived zero is not a safe lower bound
                            // for OR: stale data may satisfy this branch.
                            has_unknown = true;
                        }
                        Selectivity::LowerBound => has_lower_bound = true,
                        Selectivity::Zero => has_zero = true,
                        Selectivity::All => has_all = true,
                        Selectivity::N(n) => {
                            has_numeric_selectivity = true;
                            acc += (1.0 - acc) * n;
                        }
                    }
                }
                self.selectivity = if has_all {
                    Selectivity::All
                } else if has_zero && !has_numeric_selectivity && !has_unknown && !has_lower_bound {
                    Selectivity::Zero
                } else if (!has_unknown || acc > DEFAULT_SELECTIVITY) && !has_lower_bound
                    || acc > UNKNOWN_COL_STATS_FILTER_SEL_LOWER_BOUND
                {
                    if has_numeric_selectivity {
                        Selectivity::N(acc)
                    } else {
                        Selectivity::Unknown
                    }
                } else if has_lower_bound {
                    Selectivity::LowerBound
                } else {
                    Selectivity::Unknown
                }
            }

            "not" => {
                let mut sub_visitor = self.spawn_child();
                let comparison = as_comparison(&func.args[0]);
                // Negate the comparison as estimated, before the planning-clock
                // cap: `NOT (ts < now() - 1h)` is the selective window
                // `ts >= now() - 1h`, and capping its operand (which matches
                // every row) first would turn it into an unknown filter.
                let uses_planning_clock = match comparison {
                    Some((op, call)) => {
                        let (selectivity, overrides_before_clock) =
                            sub_visitor.compute_uncapped_comparison(op, call)?;
                        sub_visitor.selectivity = selectivity;
                        overrides_before_clock.is_some()
                    }
                    None => {
                        sub_visitor.visit_expr(&func.args[0])?;
                        false
                    }
                };
                let negated = match sub_visitor.selectivity {
                    Selectivity::Zero => Selectivity::All,
                    Selectivity::All => Selectivity::Zero,
                    Selectivity::StatisticsZero(_) => Selectivity::Unknown,
                    // A comparison estimated to match every row negates to an
                    // estimated zero. `NOT (ts < bound)` is `ts >= bound`, so
                    // give it the same statistics-derived zero as the direct
                    // form instead of zero rows with a zero bound, which would
                    // make any input look safe to broadcast. Other operands
                    // (`x IS NULL` is `not(is_not_null(x))`, `NOT LIKE`) keep
                    // their plain complement.
                    Selectivity::N(n) if n >= 1.0 && comparison.is_some() => {
                        Selectivity::StatisticsZero(StaleRangeSelectivity {
                            expected: SMALL_SELECTIVITY,
                            bound: DEFAULT_SELECTIVITY,
                        })
                    }
                    Selectivity::N(n) => Selectivity::N(1.0 - n),
                    selectivity => selectivity,
                };
                self.selectivity = if uses_planning_clock {
                    cap_planning_clock_selectivity(negated)
                } else {
                    negated
                };
            }

            "like" => {
                self.selectivity = self.compute_like(func)?;
            }

            "is_not_null" => {
                self.selectivity = self.compute_is_not_null(&func.args[0])?;
            }

            _ => {
                if let Some(op) = ComparisonOp::try_from_func_name(func_name) {
                    self.selectivity = self.compute_comparison(op, func)?;
                } else {
                    self.selectivity = Selectivity::Unknown;
                }
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::Scalar;
    use databend_common_expression::stat_distribution::StatEstimate;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::NumberScalar;
    use databend_common_expression::types::decimal::DecimalScalar;
    use databend_common_expression::types::decimal::DecimalSize;
    use databend_common_statistics::DEFAULT_HISTOGRAM_BUCKETS;
    use databend_common_statistics::Datum;

    use super::*;
    use crate::ColumnBindingBuilder;
    use crate::Visibility;
    use crate::optimizer::ir::HistogramBuilder;
    use crate::plans::BoundColumnRef;
    use crate::plans::ConstantExpr;
    use crate::plans::FunctionCall;

    #[test]
    fn test_date_comparison_does_not_trust_out_of_range_statistics() -> Result<()> {
        let column_index = Symbol::new(0);
        let mut column_stats = ColumnStatSet::new();
        column_stats.insert(column_index, ColumnStat {
            min: Datum::Int(20),
            max: Datum::Int(30),
            ndv: StatEstimate::exact(11.0),
            null_count: StatCount::Exact(0),
            histogram: None,
        });

        let predicate = ScalarExpr::FunctionCall(FunctionCall {
            span: None,
            func_name: "eq".to_string(),
            params: vec![],
            arguments: vec![
                ScalarExpr::BoundColumnRef(BoundColumnRef {
                    span: None,
                    column: ColumnBindingBuilder::new(
                        "d".to_string(),
                        column_index,
                        Box::new(DataType::Date),
                        Visibility::Visible,
                    )
                    .build(),
                }),
                ScalarExpr::TypedConstantExpr(
                    ConstantExpr {
                        span: None,
                        value: Scalar::Date(10),
                    },
                    DataType::Date,
                ),
            ],
        });

        let mut estimator =
            SelectivityEstimator::new(column_stats, StatCardinality::estimate(100.0));

        assert_eq!(estimator.apply(&[predicate])?, 20.0);
        let column_stats = estimator.into_column_stats();
        let column_stat = &column_stats[&column_index];
        assert_eq!(column_stat.ndv, StatEstimate::exact(1.0));
        assert_eq!(column_stat.null_count, StatCount::Exact(0));
        Ok(())
    }

    #[test]
    fn test_string_comparison_uses_function_statistics() -> Result<()> {
        let column_index = Symbol::new(0);
        let mut column_stats = ColumnStatSet::new();
        column_stats.insert(column_index, ColumnStat {
            min: Datum::Bytes(b"b".to_vec()),
            max: Datum::Bytes(b"d".to_vec()),
            ndv: StatEstimate::exact(3.0),
            null_count: StatCount::Exact(0),
            histogram: None,
        });

        let predicate = string_comparison_predicate(column_index, ComparisonOp::Equal, "a");
        let mut estimator =
            SelectivityEstimator::new(column_stats.clone(), StatCardinality::estimate(30.0));
        assert_eq!(estimator.apply(&[predicate])?, 6.0);
        let derived = estimator.into_column_stats();
        assert_eq!(derived[&column_index].ndv, StatEstimate::exact(1.0));

        let predicate = string_comparison_predicate(column_index, ComparisonOp::Equal, "c");
        let mut estimator =
            SelectivityEstimator::new(column_stats, StatCardinality::estimate(30.0));
        assert_eq!(estimator.apply(&[predicate])?, 10.0);
        Ok(())
    }

    #[test]
    fn test_string_number_equality_does_not_create_column_constraint() -> Result<()> {
        let column_index = Symbol::new(0);
        let mut column_stats = ColumnStatSet::new();
        column_stats.insert(column_index, ColumnStat {
            min: Datum::Int(1),
            max: Datum::Int(10),
            ndv: StatEstimate::exact(3.0),
            null_count: StatCount::Exact(0),
            histogram: None,
        });

        let predicate = ScalarExpr::FunctionCall(FunctionCall {
            span: None,
            func_name: ComparisonOp::Equal.to_func_name().to_string(),
            params: vec![],
            arguments: vec![
                ScalarExpr::BoundColumnRef(BoundColumnRef {
                    span: None,
                    column: ColumnBindingBuilder::new(
                        "number".to_string(),
                        column_index,
                        Box::new(DataType::Number(NumberDataType::Int32)),
                        Visibility::Visible,
                    )
                    .build(),
                }),
                ScalarExpr::TypedConstantExpr(
                    ConstantExpr {
                        span: None,
                        value: Scalar::String("5".to_string()),
                    },
                    DataType::String,
                ),
            ],
        });

        let mut estimator = SelectivityEstimator::new(column_stats, StatCardinality::estimate(6.0));
        estimator.apply(&[predicate])?;
        let column_stats = estimator.into_column_stats();
        assert_eq!(column_stats[&column_index].min, Datum::Int(1));
        assert_eq!(column_stats[&column_index].max, Datum::Int(10));
        Ok(())
    }

    #[test]
    fn test_number_equality_allows_different_number_types() -> Result<()> {
        let column_index = Symbol::new(0);
        let mut column_stats = ColumnStatSet::new();
        column_stats.insert(column_index, ColumnStat {
            min: Datum::Int(1),
            max: Datum::Int(10),
            ndv: StatEstimate::exact(10.0),
            null_count: StatCount::Exact(0),
            histogram: None,
        });

        let predicate = ScalarExpr::FunctionCall(FunctionCall {
            span: None,
            func_name: ComparisonOp::Equal.to_func_name().to_string(),
            params: vec![],
            arguments: vec![
                ScalarExpr::BoundColumnRef(BoundColumnRef {
                    span: None,
                    column: ColumnBindingBuilder::new(
                        "number".to_string(),
                        column_index,
                        Box::new(DataType::Number(NumberDataType::Int32)),
                        Visibility::Visible,
                    )
                    .build(),
                }),
                ScalarExpr::TypedConstantExpr(
                    ConstantExpr {
                        span: None,
                        value: Scalar::Number(NumberScalar::UInt64(5)),
                    },
                    DataType::Number(NumberDataType::UInt64),
                ),
            ],
        });

        let mut estimator =
            SelectivityEstimator::new(column_stats, StatCardinality::estimate(10.0));
        estimator.apply(&[predicate])?;
        let column_stats = estimator.into_column_stats();
        assert_eq!(column_stats[&column_index].min, Datum::Int(5));
        assert_eq!(column_stats[&column_index].max, Datum::Int(5));
        Ok(())
    }

    #[test]
    fn test_decimal_comparison_uses_function_statistics() -> Result<()> {
        let column_index = Symbol::new(0);
        let decimal_size = DecimalSize::new(10, 2).unwrap();
        let mut column_stats = ColumnStatSet::new();
        column_stats.insert(column_index, ColumnStat {
            min: Datum::Float(1.0.into()),
            max: Datum::Float(3.0.into()),
            ndv: StatEstimate::exact(3.0),
            null_count: StatCount::Exact(0),
            histogram: None,
        });

        let predicate =
            decimal_comparison_predicate(column_index, ComparisonOp::Equal, 400, decimal_size);
        let mut estimator =
            SelectivityEstimator::new(column_stats.clone(), StatCardinality::estimate(30.0));
        assert_eq!(estimator.apply(&[predicate])?, 6.0);

        let predicate =
            decimal_comparison_predicate(column_index, ComparisonOp::Equal, 200, decimal_size);
        let mut estimator =
            SelectivityEstimator::new(column_stats, StatCardinality::estimate(30.0));
        assert_eq!(estimator.apply(&[predicate])?, 10.0);
        Ok(())
    }

    #[test]
    fn test_uint_histogram_comparison_keeps_tail_and_unknown_fallback() -> Result<()> {
        let column_index = Symbol::new(0);
        let mut column_stats = ColumnStatSet::new();
        column_stats.insert(column_index, ColumnStat {
            min: Datum::UInt(0),
            max: Datum::UInt(737),
            ndv: StatEstimate::exact(738.0),
            null_count: StatCount::Exact(0),
            histogram: Some(
                HistogramBuilder::from_ndv(
                    738,
                    738,
                    Some((Datum::UInt(0), Datum::UInt(737))),
                    DEFAULT_HISTOGRAM_BUCKETS,
                )
                .unwrap(),
            ),
        });

        let predicate = uint_comparison_predicate(column_index, ComparisonOp::GT, 731);
        let mut estimator =
            SelectivityEstimator::new(column_stats.clone(), StatCardinality::estimate(738.0));

        assert!((estimator.apply(&[predicate])? - 6.0).abs() < 1e-9);

        let predicate = uint_comparison_predicate(column_index, ComparisonOp::GT, 700);
        let mut estimator =
            SelectivityEstimator::new(column_stats.clone(), StatCardinality::estimate(738.0));

        assert!((estimator.apply(&[predicate])? - 37.0).abs() < 1e-9);

        let predicate = uint_comparison_predicate(column_index, ComparisonOp::GT, 737);
        let mut estimator =
            SelectivityEstimator::new(column_stats, StatCardinality::estimate(738.0));

        assert_eq!(estimator.apply(&[predicate])?, 738.0 * SMALL_SELECTIVITY);
        assert!(!estimator.is_proven_empty());
        Ok(())
    }

    #[test]
    fn test_stale_range_statistics_use_small_expected_cardinality() -> Result<()> {
        let column_index = Symbol::new(0);
        let mut column_stats = ColumnStatSet::new();
        column_stats.insert(column_index, ColumnStat {
            min: Datum::UInt(0),
            max: Datum::UInt(5),
            ndv: StatEstimate::exact(6.0),
            null_count: StatCount::Exact(2),
            histogram: Some(
                HistogramBuilder::from_ndv(
                    6,
                    6,
                    Some((Datum::UInt(0), Datum::UInt(5))),
                    DEFAULT_HISTOGRAM_BUCKETS,
                )
                .unwrap(),
            ),
        });

        let predicate = nullable_uint_comparison_predicate(column_index, ComparisonOp::GT, 10);
        let mut estimator =
            SelectivityEstimator::new(column_stats.clone(), StatCardinality::estimate(100.0));

        let expected_cardinality = estimator.apply(&[predicate])?;
        assert_eq!(expected_cardinality, 100.0 * SMALL_SELECTIVITY);
        assert_eq!(
            estimator.max_cardinality(expected_cardinality, 100.0),
            100.0 * DEFAULT_SELECTIVITY
        );
        assert!(!estimator.is_proven_empty());
        let derived = estimator.into_column_stats();
        let expected = &column_stats[&column_index];
        let actual = &derived[&column_index];
        assert_eq!(actual.min, expected.min);
        assert_eq!(actual.max, expected.max);
        assert_eq!(actual.ndv, expected.ndv);
        assert_eq!(actual.null_count, expected.null_count);
        assert!(actual.histogram.is_some());
        Ok(())
    }

    #[test]
    fn test_large_stale_range_keeps_expected_and_risk_cardinality_separate() -> Result<()> {
        let column_index = Symbol::new(0);
        let input_rows = 200_000_000_000.0;
        let column_stats = ColumnStatSet::from_iter([(column_index, ColumnStat {
            min: Datum::UInt(0),
            max: Datum::UInt(5),
            ndv: StatEstimate::exact(6.0),
            null_count: StatCount::Exact(0),
            histogram: None,
        })]);
        let predicate = uint_comparison_predicate(column_index, ComparisonOp::GT, 10);
        let mut estimator =
            SelectivityEstimator::new(column_stats, StatCardinality::estimate(input_rows));

        let expected_cardinality = estimator.apply(&[predicate])?;
        let max_cardinality = estimator.max_cardinality(expected_cardinality, input_rows);

        assert_eq!(expected_cardinality, input_rows * SMALL_SELECTIVITY);
        assert_eq!(max_cardinality, input_rows * DEFAULT_SELECTIVITY);
        assert!((max_cardinality / expected_cardinality - 500.0).abs() < 1e-9);
        assert!(!estimator.is_proven_empty());
        Ok(())
    }

    #[test]
    fn test_selective_equality_survives_stale_range_in_conjunction() -> Result<()> {
        let range_column = Symbol::new(0);
        let equality_column = Symbol::new(1);
        let column_stats = ColumnStatSet::from_iter([
            (range_column, ColumnStat {
                min: Datum::UInt(0),
                max: Datum::UInt(5),
                ndv: StatEstimate::exact(6.0),
                null_count: StatCount::Exact(0),
                histogram: None,
            }),
            (equality_column, ColumnStat {
                min: Datum::UInt(0),
                max: Datum::UInt(99),
                ndv: StatEstimate::exact(100.0),
                null_count: StatCount::Exact(0),
                histogram: None,
            }),
        ]);

        let stale_range = uint_comparison_predicate(range_column, ComparisonOp::GT, 10);
        let selective_equality =
            uint_comparison_predicate(equality_column, ComparisonOp::Equal, 42);
        let mut stale_range_only =
            SelectivityEstimator::new(column_stats.clone(), StatCardinality::estimate(100.0));
        let mut conjunction =
            SelectivityEstimator::new(column_stats, StatCardinality::estimate(100.0));

        let stale_range_rows = stale_range_only.apply(std::slice::from_ref(&stale_range))?;
        let conjunction_rows = conjunction.apply(&[stale_range, selective_equality])?;

        assert_eq!(stale_range_rows, 100.0 * SMALL_SELECTIVITY);
        assert_eq!(conjunction_rows, 100.0 * SMALL_SELECTIVITY);
        // The stale range predicate is treated as an unknown filter for the risk
        // bound, but the selective equality still bounds the conjunction: the
        // bound must not grow when a predicate is added.
        assert_eq!(
            stale_range_only.max_cardinality(stale_range_rows, 100.0),
            100.0 * DEFAULT_SELECTIVITY
        );
        assert_eq!(conjunction.max_cardinality(conjunction_rows, 100.0), 1.0);
        assert!(conjunction_rows <= stale_range_rows);
        assert!(conjunction.uses_stale_range_statistics());
        assert!(!conjunction.is_proven_empty());
        Ok(())
    }

    #[test]
    fn test_stale_range_bound_keeps_unknown_fallback_without_selective_conjuncts() -> Result<()> {
        let range_column = Symbol::new(0);
        let column_stats = ColumnStatSet::from_iter([(range_column, ColumnStat {
            min: Datum::UInt(0),
            max: Datum::UInt(5),
            ndv: StatEstimate::exact(6.0),
            null_count: StatCount::Exact(0),
            histogram: None,
        })]);

        // A stale range predicate next to a comparison on a column without
        // statistics: neither conjunct carries a statistics-based selectivity, so
        // the bound stays at the unknown-filter fallback.
        let stale_range = uint_comparison_predicate(range_column, ComparisonOp::GT, 10);
        let no_statistics = uint_comparison_predicate(Symbol::new(7), ComparisonOp::GT, 1);
        let mut estimator =
            SelectivityEstimator::new(column_stats, StatCardinality::estimate(1_000_000.0));

        let rows = estimator.apply(&[stale_range, no_statistics])?;

        assert_eq!(rows, 1_000_000.0 * SMALL_SELECTIVITY);
        assert_eq!(
            estimator.max_cardinality(rows, 1_000_000.0),
            1_000_000.0 * DEFAULT_SELECTIVITY
        );
        Ok(())
    }

    #[test]
    fn test_bound_cardinality_scales_conservative_input_bound() -> Result<()> {
        let equality_column = Symbol::new(1);
        let column_stats = ColumnStatSet::from_iter([(equality_column, ColumnStat {
            min: Datum::UInt(0),
            max: Datum::UInt(99),
            ndv: StatEstimate::exact(100.0),
            null_count: StatCount::Exact(0),
            histogram: None,
        })]);
        let selective_equality =
            uint_comparison_predicate(equality_column, ComparisonOp::Equal, 42);

        // A filter above a stale range scan: expected rows come from the small
        // expected input, while the bound scales the input's conservative bound.
        let mut estimator =
            SelectivityEstimator::new(column_stats, StatCardinality::estimate(400.0));
        let rows = estimator.apply(&[selective_equality])?;

        assert_eq!(rows, 4.0);
        assert!(!estimator.uses_stale_range_statistics());
        assert_eq!(estimator.max_cardinality(rows, 200_000.0), rows);
        assert_eq!(estimator.bound_cardinality(rows, 200_000.0), 2_000.0);
        Ok(())
    }

    #[test]
    fn test_estimated_zero_selectivity_does_not_clear_column_distribution() -> Result<()> {
        let column_index = Symbol::new(0);
        let mut column_stats = ColumnStatSet::new();
        column_stats.insert(column_index, ColumnStat {
            min: Datum::UInt(0),
            max: Datum::UInt(5),
            ndv: StatEstimate::exact(6.0),
            null_count: StatCount::estimate(8.0, 8.0),
            histogram: Some(
                HistogramBuilder::from_ndv(
                    6,
                    6,
                    Some((Datum::UInt(0), Datum::UInt(5))),
                    DEFAULT_HISTOGRAM_BUCKETS,
                )
                .unwrap(),
            ),
        });

        let predicate = nullable_uint_is_not_null_predicate(column_index);
        let mut estimator = SelectivityEstimator::new(column_stats, StatCardinality::exact(8));

        assert_eq!(estimator.apply(&[predicate])?, 8.0 * DEFAULT_SELECTIVITY);
        assert!(!estimator.is_proven_empty());
        let column_stats = estimator.into_column_stats();
        let column_stat = &column_stats[&column_index];
        assert_ne!(column_stat.ndv, StatEstimate::exact(0.0));
        assert_ne!(column_stat.null_count, StatCount::Exact(0));
        Ok(())
    }

    #[test]
    fn test_estimated_zero_cardinality_does_not_clear_column_distribution() -> Result<()> {
        let column_index = Symbol::new(0);
        let mut column_stats = ColumnStatSet::new();
        column_stats.insert(column_index, ColumnStat {
            min: Datum::UInt(0),
            max: Datum::UInt(5),
            ndv: StatEstimate::exact(6.0),
            null_count: StatCount::Exact(2),
            histogram: Some(
                HistogramBuilder::from_ndv(
                    6,
                    6,
                    Some((Datum::UInt(0), Datum::UInt(5))),
                    DEFAULT_HISTOGRAM_BUCKETS,
                )
                .unwrap(),
            ),
        });

        let predicate = nullable_uint_is_not_null_predicate(column_index);
        let mut estimator = SelectivityEstimator::new(column_stats, StatCardinality::estimate(0.0));

        assert_eq!(estimator.apply(&[predicate])?, 0.0);
        assert!(!estimator.is_proven_empty());
        let column_stats = estimator.into_column_stats();
        let column_stat = &column_stats[&column_index];
        assert_ne!(column_stat.ndv, StatEstimate::exact(0.0));
        assert_ne!(column_stat.null_count, StatCount::Exact(0));
        Ok(())
    }

    #[test]
    fn test_modulo_equality_only_proves_empty_for_impossible_remainders() -> Result<()> {
        let column_index = Symbol::new(0);
        let modulo_predicate = |modulus: i64, remainder: i64| {
            let column = ScalarExpr::BoundColumnRef(BoundColumnRef {
                span: None,
                column: ColumnBindingBuilder::new(
                    "n".to_string(),
                    column_index,
                    Box::new(DataType::Number(NumberDataType::Int64)),
                    Visibility::Visible,
                )
                .build(),
            });
            let constant = |value: i64| {
                ScalarExpr::ConstantExpr(ConstantExpr {
                    span: None,
                    value: Scalar::Number(NumberScalar::Int64(value)),
                })
            };
            ScalarExpr::FunctionCall(FunctionCall {
                span: None,
                func_name: ComparisonOp::Equal.to_func_name().to_string(),
                params: vec![],
                arguments: vec![
                    ScalarExpr::FunctionCall(FunctionCall {
                        span: None,
                        func_name: "modulo".to_string(),
                        params: vec![],
                        arguments: vec![column, constant(modulus)],
                    }),
                    constant(remainder),
                ],
            })
        };

        // (modulus, remainder, expected rows, proven empty)
        for (modulus, remainder, expected_rows, proven_empty) in [
            // `x % 10 = 11` can never hold.
            (10, 11, 0.0, true),
            // `x % 10 = 5` holds for one value in ten.
            (10, 5, 100.0, false),
            // `x % -10 = 5` is satisfiable (15 % -10 = 5): must not be proven empty.
            (-10, 5, 100.0, false),
            // `x % 10 = -5` is satisfiable (-15 % 10 = -5).
            (10, -5, 100.0, false),
            // `x % -10 = -11` can never hold.
            (-10, -11, 0.0, true),
        ] {
            let mut estimator =
                SelectivityEstimator::new(ColumnStatSet::new(), StatCardinality::exact(1000));
            assert_eq!(
                estimator.apply(&[modulo_predicate(modulus, remainder)])?,
                expected_rows,
                "x % {modulus} = {remainder}"
            );
            assert_eq!(
                estimator.is_proven_empty(),
                proven_empty,
                "x % {modulus} = {remainder}"
            );
        }

        Ok(())
    }

    #[test]
    fn test_constant_filter_truthiness_accepts_numeric_constants() -> Result<()> {
        for (scalar, expected_rows, proven_empty) in [
            (Scalar::Number(NumberScalar::UInt8(1)), 10.0, false),
            (Scalar::Number(NumberScalar::Int8(-1)), 10.0, false),
            (Scalar::Number(NumberScalar::UInt8(0)), 0.0, true),
            (Scalar::Boolean(true), 10.0, false),
            (Scalar::Boolean(false), 0.0, true),
            (Scalar::Null, 0.0, true),
        ] {
            let mut estimator =
                SelectivityEstimator::new(ColumnStatSet::new(), StatCardinality::estimate(10.0));
            let predicate = ScalarExpr::ConstantExpr(ConstantExpr {
                span: None,
                value: scalar,
            });

            assert_eq!(estimator.apply(&[predicate])?, expected_rows);
            assert_eq!(estimator.is_proven_empty(), proven_empty);
        }

        Ok(())
    }

    // Statistics are derived without the query context. A range predicate
    // against `now()` is estimated with the planning-time clock: it must not
    // fold to the Unix epoch, a selective window must not collapse to the 20%
    // unknown-filter default, and it must never prove the filter empty.
    #[test]
    fn test_query_time_function_comparison_uses_planning_clock() -> Result<()> {
        let column_index = Symbol::new(0);
        let mut column_stats = ColumnStatSet::new();
        // Timestamps in 2025: after the epoch and before any time this test runs.
        column_stats.insert(column_index, ColumnStat {
            min: Datum::Int(1_735_689_600_000_000),
            max: Datum::Int(1_767_225_600_000_000),
            ndv: StatEstimate::exact(100.0),
            null_count: StatCount::Exact(0),
            histogram: None,
        });
        let now = || {
            ScalarExpr::FunctionCall(FunctionCall {
                span: None,
                func_name: "now".to_string(),
                params: vec![],
                arguments: vec![],
            })
        };

        // Every row is older than the current time. The clock may only lower
        // an estimate, so a window matching every row stays an unknown filter.
        let before_now = timestamp_comparison_predicate(column_index, ComparisonOp::LT, now());
        let mut estimator =
            SelectivityEstimator::new(column_stats.clone(), StatCardinality::estimate(100.0));
        assert_eq!(
            estimator.apply(std::slice::from_ref(&before_now))?,
            100.0 * DEFAULT_SELECTIVITY
        );
        assert!(!estimator.is_proven_empty());
        assert!(!estimator.uses_stale_range_statistics());

        // `ts >= <in-range constant> AND ts < now()` used to fold to a
        // contradiction (`ts < 1970-01-01`) and prove the filter empty.
        let after_start = timestamp_comparison_predicate(
            column_index,
            ComparisonOp::GTE,
            ScalarExpr::TypedConstantExpr(
                ConstantExpr {
                    span: None,
                    value: Scalar::Timestamp(1_735_689_600_000_000),
                },
                DataType::Timestamp,
            ),
        );
        let mut estimator =
            SelectivityEstimator::new(column_stats.clone(), StatCardinality::exact(100));
        assert_eq!(
            estimator.apply(&[after_start, before_now])?,
            100.0 * DEFAULT_SELECTIVITY
        );
        assert!(!estimator.is_proven_empty());

        // A window that starts after the newest row the statistics know about
        // is a stale-range estimate: small, never zero, never proven empty, and
        // still bounded conservatively for the broadcast guard.
        let recent_window_start = ScalarExpr::FunctionCall(FunctionCall {
            span: None,
            func_name: "subtract_minutes".to_string(),
            params: vec![],
            arguments: vec![
                now(),
                ScalarExpr::ConstantExpr(ConstantExpr {
                    span: None,
                    value: Scalar::Number(NumberScalar::Int64(30)),
                }),
            ],
        });
        for bound in [now(), recent_window_start] {
            let after_bound =
                timestamp_comparison_predicate(column_index, ComparisonOp::GTE, bound);
            let mut estimator = SelectivityEstimator::new(
                column_stats.clone(),
                StatCardinality::estimate(1_000_000.0),
            );
            let rows = estimator.apply(&[after_bound])?;
            assert_eq!(rows, 1_000_000.0 * SMALL_SELECTIVITY);
            assert!(!estimator.is_proven_empty());
            assert!(estimator.uses_stale_range_statistics());
            assert_eq!(
                estimator.max_cardinality(rows, 1_000_000.0),
                1_000_000.0 * DEFAULT_SELECTIVITY
            );
        }
        Ok(())
    }

    // The planning clock may lower an estimate below the unknown-filter default
    // but never raise it above. Otherwise a query-time window matching most rows
    // disappears from a conjunction, the filtered join input is estimated like
    // the unfiltered one, and the hash-join build side can flip onto the larger
    // input.
    #[test]
    fn test_planning_clock_never_raises_estimate_above_unknown_filter() -> Result<()> {
        let ts_index = Symbol::new(0);
        let key_index = Symbol::new(1);
        let now = || {
            ScalarExpr::FunctionCall(FunctionCall {
                span: None,
                func_name: "now".to_string(),
                params: vec![],
                arguments: vec![],
            })
        };
        let not = |argument: ScalarExpr| {
            ScalarExpr::FunctionCall(FunctionCall {
                span: None,
                func_name: "not".to_string(),
                params: vec![],
                arguments: vec![argument],
            })
        };
        let key_stat = ColumnStat {
            min: Datum::UInt(1),
            max: Datum::UInt(3),
            ndv: StatEstimate::exact(3.0),
            null_count: StatCount::Exact(0),
            histogram: None,
        };
        let rows = 3_000_000.0;

        // Timestamps in 2025: `ts < now()` matches every row.
        let mut column_stats = ColumnStatSet::new();
        column_stats.insert(ts_index, ColumnStat {
            min: Datum::Int(1_735_689_600_000_000),
            max: Datum::Int(1_767_225_600_000_000),
            ndv: StatEstimate::exact(100.0),
            null_count: StatCount::Exact(0),
            histogram: None,
        });
        column_stats.insert(key_index, key_stat.clone());

        // An equality on one of three values alone keeps a third of the rows.
        let key_filter = uint_comparison_predicate(key_index, ComparisonOp::Equal, 1);
        let mut estimator =
            SelectivityEstimator::new(column_stats.clone(), StatCardinality::estimate(rows));
        let key_only = estimator.apply(std::slice::from_ref(&key_filter))?;
        assert_eq!(key_only, rows / 3.0);

        // Adding the window must not leave the estimate at that third.
        let before_now = timestamp_comparison_predicate(ts_index, ComparisonOp::LT, now());
        let mut estimator =
            SelectivityEstimator::new(column_stats, StatCardinality::estimate(rows));
        let with_window = estimator.apply(&[key_filter, before_now])?;
        assert_eq!(with_window, rows * DEFAULT_SELECTIVITY);
        assert!(with_window < key_only);
        assert!(!estimator.is_proven_empty());
        assert!(!estimator.uses_stale_range_statistics());
        // The window is an unknown filter for its column as well: the range is
        // not narrowed to the clock value, and the distinct values shrink with
        // the rows.
        let ts_stat = estimator.into_column_stats().remove(&ts_index).unwrap();
        assert_eq!(ts_stat.max, Datum::Int(1_767_225_600_000_000));
        assert!(ts_stat.ndv.expected < 100.0);

        // Timestamps spread evenly over the thousand years after 1970, so the
        // current time splits the range into a small part below it and a large
        // part above it, whenever this test runs.
        let mut column_stats = ColumnStatSet::new();
        column_stats.insert(ts_index, ColumnStat {
            min: Datum::Int(0),
            max: Datum::Int(31_556_952_000_000_000),
            ndv: StatEstimate::exact(1_000_000.0),
            null_count: StatCount::Exact(0),
            histogram: None,
        });
        let estimate = |predicate: ScalarExpr| -> Result<f64> {
            let mut estimator =
                SelectivityEstimator::new(column_stats.clone(), StatCardinality::estimate(rows));
            let estimated = estimator.apply(&[predicate])?;
            assert!(!estimator.is_proven_empty());
            Ok(estimated)
        };
        let before = || timestamp_comparison_predicate(ts_index, ComparisonOp::LT, now());
        let after = || timestamp_comparison_predicate(ts_index, ComparisonOp::GTE, now());

        // The selective side keeps its statistics-based estimate, written
        // directly or as a negation.
        for selective in [before(), not(after())] {
            let estimated = estimate(selective)?;
            assert!(estimated > 0.0);
            assert!(estimated < rows * DEFAULT_SELECTIVITY);
        }
        // The non-selective side stays an unknown filter in both forms.
        for wide in [after(), not(before())] {
            assert_eq!(estimate(wide)?, rows * DEFAULT_SELECTIVITY);
        }
        Ok(())
    }

    // `NOT (ts < bound)` with every row below the bound negates an estimated
    // "all rows" into an estimated zero. That is not a proof, and zero rows with
    // a zero bound would pass the broadcast guard for any table size, so it must
    // get the same statistics-derived zero as the direct form `ts >= bound`,
    // for literal and query-time bounds alike.
    #[test]
    fn test_negated_comparison_matches_direct_form() -> Result<()> {
        let column_index = Symbol::new(0);
        let mut column_stats = ColumnStatSet::new();
        // Timestamps in 2025.
        column_stats.insert(column_index, ColumnStat {
            min: Datum::Int(1_735_689_600_000_000),
            max: Datum::Int(1_767_225_600_000_000),
            ndv: StatEstimate::exact(100.0),
            null_count: StatCount::Exact(0),
            histogram: None,
        });
        let timestamp = |micros: i64| {
            ScalarExpr::TypedConstantExpr(
                ConstantExpr {
                    span: None,
                    value: Scalar::Timestamp(micros),
                },
                DataType::Timestamp,
            )
        };
        let not = |argument: ScalarExpr| {
            ScalarExpr::FunctionCall(FunctionCall {
                span: None,
                func_name: "not".to_string(),
                params: vec![],
                arguments: vec![argument],
            })
        };
        let now = ScalarExpr::FunctionCall(FunctionCall {
            span: None,
            func_name: "now".to_string(),
            params: vec![],
            arguments: vec![],
        });

        // 2030-01-01 and now() are both after every row the statistics know.
        for bound in [timestamp(1_893_456_000_000_000), now] {
            let negated = not(timestamp_comparison_predicate(
                column_index,
                ComparisonOp::LT,
                bound.clone(),
            ));
            let direct = timestamp_comparison_predicate(column_index, ComparisonOp::GTE, bound);
            for predicate in [negated, direct] {
                let mut estimator = SelectivityEstimator::new(
                    column_stats.clone(),
                    StatCardinality::estimate(1_000_000.0),
                );
                let rows = estimator.apply(&[predicate])?;
                assert_eq!(rows, 1_000_000.0 * SMALL_SELECTIVITY);
                assert_eq!(
                    estimator.max_cardinality(rows, 1_000_000.0),
                    1_000_000.0 * DEFAULT_SELECTIVITY
                );
                assert!(estimator.uses_stale_range_statistics());
                assert!(!estimator.is_proven_empty());
            }
        }

        // A bound inside the range still negates to the complement.
        let inside = not(timestamp_comparison_predicate(
            column_index,
            ComparisonOp::LT,
            timestamp(1_751_457_600_000_000),
        ));
        let mut estimator =
            SelectivityEstimator::new(column_stats, StatCardinality::estimate(1_000_000.0));
        let rows = estimator.apply(&[inside])?;
        assert!(rows > 1_000_000.0 * SMALL_SELECTIVITY && rows < 1_000_000.0);
        assert!(!estimator.uses_stale_range_statistics());
        Ok(())
    }

    // `x IS NULL` is `not(is_not_null(x))` and `NOT LIKE` is `not(like(..))`.
    // Only negated comparisons get the statistics-derived zero; these keep their
    // plain complement, so a never-null column still estimates no NULL rows and
    // the estimate has no jump between zero and a few NULLs.
    #[test]
    fn test_negated_non_comparison_keeps_complement() -> Result<()> {
        let nullable_index = Symbol::new(0);
        let string_index = Symbol::new(1);
        let column = |name: &str, index: Symbol, data_type: DataType| {
            ScalarExpr::BoundColumnRef(BoundColumnRef {
                span: None,
                column: ColumnBindingBuilder::new(
                    name.to_string(),
                    index,
                    Box::new(data_type),
                    Visibility::Visible,
                )
                .build(),
            })
        };
        let function = |name: &str, arguments: Vec<ScalarExpr>| {
            ScalarExpr::FunctionCall(FunctionCall {
                span: None,
                func_name: name.to_string(),
                params: vec![],
                arguments,
            })
        };
        let is_null = || {
            let nullable = DataType::Number(NumberDataType::Int64).wrap_nullable();
            function("not", vec![function("is_not_null", vec![column(
                "x",
                nullable_index,
                nullable,
            )])])
        };
        let stats_with_nulls = |null_count: u64| {
            ColumnStatSet::from_iter([(nullable_index, ColumnStat {
                min: Datum::Int(0),
                max: Datum::Int(99),
                ndv: StatEstimate::exact(100.0),
                null_count: StatCount::Exact(null_count),
                histogram: None,
            })])
        };

        for (null_count, expected_rows) in [(0, 0.0), (100, 100.0)] {
            let mut estimator = SelectivityEstimator::new(
                stats_with_nulls(null_count),
                StatCardinality::estimate(1_000_000.0),
            );
            // The complement goes through `1.0 - n`, so compare with a tolerance.
            assert!((estimator.apply(&[is_null()])? - expected_rows).abs() < 1e-6);
            assert!(!estimator.uses_stale_range_statistics());
            assert!(!estimator.is_proven_empty());
        }

        // `%a%` has an estimated LIKE selectivity of 1.
        let not_like = function("not", vec![function("like", vec![
            column("s", string_index, DataType::String),
            ScalarExpr::ConstantExpr(ConstantExpr {
                span: None,
                value: Scalar::String("%a%".to_string()),
            }),
        ])]);
        let mut estimator =
            SelectivityEstimator::new(ColumnStatSet::new(), StatCardinality::estimate(1_000_000.0));
        assert_eq!(estimator.apply(&[not_like])?, 0.0);
        assert!(!estimator.uses_stale_range_statistics());
        assert!(!estimator.is_proven_empty());

        // An OR with a never-null `IS NULL` branch keeps the other branch's
        // estimate instead of collapsing to the unknown filter.
        let equals_five = function("eq", vec![
            column("v", Symbol::new(2), DataType::Number(NumberDataType::Int64)),
            ScalarExpr::ConstantExpr(ConstantExpr {
                span: None,
                value: Scalar::Number(NumberScalar::Int64(5)),
            }),
        ]);
        let mut column_stats = stats_with_nulls(0);
        column_stats.insert(Symbol::new(2), ColumnStat {
            min: Datum::Int(0),
            max: Datum::Int(999),
            ndv: StatEstimate::exact(1000.0),
            null_count: StatCount::Exact(0),
            histogram: None,
        });
        let either = function("or_filters", vec![is_null(), equals_five]);
        let mut estimator =
            SelectivityEstimator::new(column_stats, StatCardinality::estimate(1_000_000.0));
        assert!((estimator.apply(&[either])? - 1_000.0).abs() < 1e-6);
        Ok(())
    }

    // The planning-time clock only refines an estimate. A check that rejects the
    // substituted constant must not fail planning, and must not prove anything.
    #[test]
    fn test_query_time_function_comparison_never_fails_planning() -> Result<()> {
        let column_index = Symbol::new(0);
        let column_stats = ColumnStatSet::from_iter([(column_index, ColumnStat {
            min: Datum::Int(0),
            max: Datum::Int(99),
            ndv: StatEstimate::exact(100.0),
            null_count: StatCount::Exact(0),
            histogram: None,
        })]);
        let function = |name: &str, arguments: Vec<ScalarExpr>| {
            ScalarExpr::FunctionCall(FunctionCall {
                span: None,
                func_name: name.to_string(),
                params: vec![],
                arguments,
            })
        };
        let int64 = |value: i64| {
            ScalarExpr::ConstantExpr(ConstantExpr {
                span: None,
                value: Scalar::Number(NumberScalar::Int64(value)),
            })
        };
        let modulo_by_zero = || {
            let column = ScalarExpr::BoundColumnRef(BoundColumnRef {
                span: None,
                column: ColumnBindingBuilder::new(
                    "v".to_string(),
                    column_index,
                    Box::new(DataType::Number(NumberDataType::Int64)),
                    Visibility::Visible,
                )
                .build(),
            });
            function("modulo", vec![column, int64(0)])
        };

        // The deterministic form is rejected by the modulo rule.
        let deterministic = function("eq", vec![modulo_by_zero(), int64(5)]);
        let mut estimator =
            SelectivityEstimator::new(column_stats.clone(), StatCardinality::estimate(100.0));
        assert!(estimator.apply(&[deterministic]).is_err());

        // The same shape against a query-time value stays an unknown filter.
        let query_time = function("eq", vec![
            modulo_by_zero(),
            function("to_unix_timestamp", vec![function("now", vec![])]),
        ]);
        let mut estimator =
            SelectivityEstimator::new(column_stats, StatCardinality::estimate(100.0));
        assert_eq!(estimator.apply(&[query_time])?, 100.0 * DEFAULT_SELECTIVITY);
        assert!(!estimator.is_proven_empty());
        Ok(())
    }

    fn timestamp_comparison_predicate(
        column_index: Symbol,
        op: ComparisonOp,
        bound: ScalarExpr,
    ) -> ScalarExpr {
        ScalarExpr::FunctionCall(FunctionCall {
            span: None,
            func_name: op.to_func_name().to_string(),
            params: vec![],
            arguments: vec![
                ScalarExpr::BoundColumnRef(BoundColumnRef {
                    span: None,
                    column: ColumnBindingBuilder::new(
                        "ts".to_string(),
                        column_index,
                        Box::new(DataType::Timestamp),
                        Visibility::Visible,
                    )
                    .build(),
                }),
                bound,
            ],
        })
    }

    fn uint_comparison_predicate(column_index: Symbol, op: ComparisonOp, value: u64) -> ScalarExpr {
        ScalarExpr::FunctionCall(FunctionCall {
            span: None,
            func_name: op.to_func_name().to_string(),
            params: vec![],
            arguments: vec![
                ScalarExpr::BoundColumnRef(BoundColumnRef {
                    span: None,
                    column: ColumnBindingBuilder::new(
                        "number".to_string(),
                        column_index,
                        Box::new(DataType::Number(NumberDataType::UInt64)),
                        Visibility::Visible,
                    )
                    .build(),
                }),
                ScalarExpr::TypedConstantExpr(
                    ConstantExpr {
                        span: None,
                        value: Scalar::Number(NumberScalar::UInt64(value)),
                    },
                    DataType::Number(NumberDataType::UInt64),
                ),
            ],
        })
    }

    fn nullable_uint_comparison_predicate(
        column_index: Symbol,
        op: ComparisonOp,
        value: u64,
    ) -> ScalarExpr {
        ScalarExpr::FunctionCall(FunctionCall {
            span: None,
            func_name: op.to_func_name().to_string(),
            params: vec![],
            arguments: vec![
                ScalarExpr::BoundColumnRef(BoundColumnRef {
                    span: None,
                    column: ColumnBindingBuilder::new(
                        "number".to_string(),
                        column_index,
                        Box::new(DataType::Nullable(Box::new(DataType::Number(
                            NumberDataType::UInt64,
                        )))),
                        Visibility::Visible,
                    )
                    .build(),
                }),
                ScalarExpr::TypedConstantExpr(
                    ConstantExpr {
                        span: None,
                        value: Scalar::Number(NumberScalar::UInt64(value)),
                    },
                    DataType::Number(NumberDataType::UInt64),
                ),
            ],
        })
    }

    fn nullable_uint_is_not_null_predicate(column_index: Symbol) -> ScalarExpr {
        ScalarExpr::FunctionCall(FunctionCall {
            span: None,
            func_name: "is_not_null".to_string(),
            params: vec![],
            arguments: vec![ScalarExpr::BoundColumnRef(BoundColumnRef {
                span: None,
                column: ColumnBindingBuilder::new(
                    "number".to_string(),
                    column_index,
                    Box::new(DataType::Nullable(Box::new(DataType::Number(
                        NumberDataType::UInt64,
                    )))),
                    Visibility::Visible,
                )
                .build(),
            })],
        })
    }

    fn string_comparison_predicate(
        column_index: Symbol,
        op: ComparisonOp,
        value: &str,
    ) -> ScalarExpr {
        ScalarExpr::FunctionCall(FunctionCall {
            span: None,
            func_name: op.to_func_name().to_string(),
            params: vec![],
            arguments: vec![
                ScalarExpr::BoundColumnRef(BoundColumnRef {
                    span: None,
                    column: ColumnBindingBuilder::new(
                        "s".to_string(),
                        column_index,
                        Box::new(DataType::String),
                        Visibility::Visible,
                    )
                    .build(),
                }),
                ScalarExpr::TypedConstantExpr(
                    ConstantExpr {
                        span: None,
                        value: Scalar::String(value.to_string()),
                    },
                    DataType::String,
                ),
            ],
        })
    }

    fn decimal_comparison_predicate(
        column_index: Symbol,
        op: ComparisonOp,
        value: i128,
        decimal_size: DecimalSize,
    ) -> ScalarExpr {
        ScalarExpr::FunctionCall(FunctionCall {
            span: None,
            func_name: op.to_func_name().to_string(),
            params: vec![],
            arguments: vec![
                ScalarExpr::BoundColumnRef(BoundColumnRef {
                    span: None,
                    column: ColumnBindingBuilder::new(
                        "dec".to_string(),
                        column_index,
                        Box::new(DataType::Decimal(decimal_size)),
                        Visibility::Visible,
                    )
                    .build(),
                }),
                ScalarExpr::TypedConstantExpr(
                    ConstantExpr {
                        span: None,
                        value: Scalar::Decimal(DecimalScalar::Decimal128(value, decimal_size)),
                    },
                    DataType::Decimal(decimal_size),
                ),
            ],
        })
    }
}
