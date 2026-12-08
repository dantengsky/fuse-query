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

use std::any::Any;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::sync::Arc;

use databend_common_catalog::plan::DataSourceInfo;
use databend_common_catalog::plan::DataSourcePlan;
use databend_common_catalog::plan::NUM_ROW_ID_PREFIX_BITS;
use databend_common_catalog::plan::Partitions;
use databend_common_catalog::plan::split_row_id;
use databend_common_catalog::runtime_filter_info::ReplayDecision;
use databend_common_catalog::runtime_filter_info::RuntimeLimitFilter;
use databend_common_catalog::table_context::TableContextRuntimeFilter;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::Column;
use databend_common_expression::ColumnRef;
use databend_common_expression::Constant;
use databend_common_expression::DataBlock;
use databend_common_expression::DataField;
use databend_common_expression::Expr;
use databend_common_expression::ROW_ID_COL_NAME;
use databend_common_expression::Scalar;
use databend_common_expression::type_check::check_function;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberColumn;
use databend_common_expression::types::NumberDataType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_pipeline::core::ExecutionInfo;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_pipeline_transforms::TransformPipelineHelper;
use databend_common_pipeline_transforms::filters::TransformLimit;
use databend_common_pipeline_transforms::processors::Transform;
use databend_common_sql::ColumnEntry;
use databend_common_sql::ColumnSet;
use databend_common_sql::IndexType;
use databend_common_sql::Symbol;
use databend_common_sql::executor::physical_plans::FragmentKind;
use databend_common_sql::executor::physical_plans::SortDesc;
use databend_common_sql::optimizer::ir::SExpr;
use databend_common_storages_fuse::operations::WinningBlockKey;
use parking_lot::Mutex;

use crate::physical_plans::Exchange;
use crate::physical_plans::PhysicalPlanBuilder;
use crate::physical_plans::Sort;
use crate::physical_plans::TableScan;
use crate::physical_plans::explain::PlanStatsInfo;
use crate::physical_plans::format::LimitFormatter;
use crate::physical_plans::format::PhysicalFormat;
use crate::physical_plans::physical_plan::IPhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlanCast;
use crate::physical_plans::physical_plan::PhysicalPlanMeta;
use crate::physical_plans::physical_plan::runtime_scan_data_source;
use crate::physical_plans::physical_row_fetch::RowFetch;
use crate::physical_plans::physical_sort::SortStep;
use crate::pipelines::PipelineBuilder;

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct Limit {
    meta: PhysicalPlanMeta,
    pub input: PhysicalPlan,
    pub limit: Option<usize>,
    pub offset: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) winning_parts: Option<Partitions>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) capture_winners: Option<WinningBlockKey>,

    // Only used for explain
    pub stat_info: Option<PlanStatsInfo>,
}

#[typetag::serde]
impl IPhysicalPlan for Limit {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn get_meta(&self) -> &PhysicalPlanMeta {
        &self.meta
    }

    fn get_meta_mut(&mut self) -> &mut PhysicalPlanMeta {
        &mut self.meta
    }

    fn children<'a>(&'a self) -> Box<dyn Iterator<Item = &'a PhysicalPlan> + 'a> {
        Box::new(std::iter::once(&self.input))
    }

    fn children_mut<'a>(&'a mut self) -> Box<dyn Iterator<Item = &'a mut PhysicalPlan> + 'a> {
        Box::new(std::iter::once(&mut self.input))
    }

    fn formatter(&self) -> Result<Box<dyn PhysicalFormat + '_>> {
        Ok(LimitFormatter::create(self))
    }

    #[recursive::recursive]
    fn try_find_single_data_source(&self) -> Option<&DataSourcePlan> {
        self.input.try_find_single_data_source()
    }

    fn get_desc(&self) -> Result<String> {
        Ok(match self.limit {
            Some(limit) => format!("LIMIT {} OFFSET {}", limit, self.offset),
            None => format!("OFFSET {}", self.offset),
        })
    }

    fn get_labels(&self) -> Result<HashMap<String, Vec<String>>> {
        let mut labels = HashMap::with_capacity(2);
        labels.insert(String::from("Offset"), vec![self.offset.to_string()]);

        if let Some(limit) = self.limit {
            labels.insert(String::from("Number of rows"), vec![limit.to_string()]);
        }

        Ok(labels)
    }

    fn derive(&self, mut children: Vec<PhysicalPlan>) -> PhysicalPlan {
        assert_eq!(children.len(), 1);
        let input = children.pop().unwrap();
        PhysicalPlan::new(Limit {
            meta: self.meta.clone(),
            input,
            limit: self.limit,
            offset: self.offset,
            winning_parts: self.winning_parts.clone(),
            capture_winners: self.capture_winners.clone(),
            stat_info: self.stat_info.clone(),
        })
    }

    fn build_pipeline2(&self, builder: &mut PipelineBuilder) -> Result<()> {
        let runtime_limit_filter = match &self.limit {
            None => None,
            Some(_) => match runtime_scan_data_source(&self.input) {
                None => None,
                Some(source) => match &source.source_info {
                    DataSourceInfo::TableSource(table_info) if table_info.engine() == "FUSE" => {
                        let ctx = &builder.ctx;
                        let scan_id = source.scan_id;
                        let filtered = source
                            .push_downs
                            .as_ref()
                            .is_some_and(|p| p.filters.is_some());
                        let limit_filter = Arc::new(if self.offset == 0 && filtered {
                            RuntimeLimitFilter::with_preferred_partitions(
                                self.winning_parts.clone(),
                            )
                        } else {
                            RuntimeLimitFilter::new()
                        });
                        ctx.register_runtime_scan_filter(scan_id, limit_filter.clone());
                        Some(limit_filter)
                    }
                    _ => None,
                },
            },
        };

        self.input.build_pipeline(builder)?;
        if let Some(filter) = &runtime_limit_filter
            && let Some(parts) = filter.take_replay_partitions()
        {
            let fallback = builder.main_pipeline.take_sinks();
            // Rebuild exactly the same scan/filter/projection over a finite input.
            // Its EOF (unlike an empty partition channel) means all replayed rows
            // have undergone the real predicates, including secure filters.
            replay_scan(&self.input, parts)?.build_pipeline(builder)?;
            builder.main_pipeline.try_resize(1)?;
            builder
                .main_pipeline
                .add_transformer(|| LimitReplayProgress {
                    remaining: self.limit.unwrap(),
                    filter: filter.clone(),
                });
            builder.main_pipeline.extend_sinks(fallback);
        }

        if self.limit.is_some() || self.offset != 0 {
            builder.main_pipeline.try_resize(1)?;
            builder.main_pipeline.add_transform(|input, output| {
                Ok(ProcessorPtr::create(TransformLimit::try_create(
                    self.limit,
                    self.offset,
                    input,
                    output,
                    runtime_limit_filter.clone(),
                )?))
            })?;
        }
        if let Some(key) = &self.capture_winners {
            let state = Arc::new(Mutex::new(Some(ScanWinnerRows::default())));
            builder.main_pipeline.add_transformer(|| RecordScanWinners {
                state: state.clone(),
                max_blocks: key.max_blocks,
            });
            let key = key.clone();
            builder
                .main_pipeline
                .set_on_finished(move |info: &ExecutionInfo| {
                    if info.res.is_ok()
                        && let Some(rows) = state.lock().take()
                    {
                        key.record_scan_winners(rows.count, rows.prefixes);
                    }
                    Ok(())
                });
        }
        Ok(())
    }
}

#[derive(Default)]
struct ScanWinnerRows {
    count: usize,
    prefixes: BTreeSet<u64>,
}

struct RecordScanWinners {
    // None if evidence is incomplete or exceeds the block budget.
    state: Arc<Mutex<Option<ScanWinnerRows>>>,
    max_blocks: usize,
}

impl Transform for RecordScanWinners {
    const NAME: &'static str = "RecordScanWinners";
    fn transform(&mut self, block: DataBlock) -> Result<DataBlock> {
        if block.is_empty() {
            return Ok(block);
        }
        let mut state = self.state.lock();
        let Some(rows) = state.as_mut() else {
            return Ok(block);
        };
        let Some(Column::Number(NumberColumn::UInt64(ids))) =
            block.columns().last().map(|entry| entry.to_column())
        else {
            *state = None;
            log::warn!("Skipping global LIMIT source block recording: missing UInt64 row id");
            return Ok(block);
        };
        rows.count += block.num_rows();
        for prefix in ids.iter().map(|id| split_row_id(*id).0) {
            if rows.prefixes.len() == self.max_blocks && !rows.prefixes.contains(&prefix) {
                *state = None;
                break;
            }
            rows.prefixes.insert(prefix);
        }
        Ok(block)
    }
}

/// Only used on the unary path accepted by `runtime_scan_data_source`.
#[recursive::recursive]
fn replay_scan(plan: &PhysicalPlan, parts: Partitions) -> Result<PhysicalPlan> {
    if let Some(scan) = TableScan::from_physical_plan(plan) {
        let mut scan = scan.clone();
        scan.source.parts = parts;
        return Ok(PhysicalPlan::new(scan));
    }
    let child = plan
        .children()
        .next()
        .ok_or_else(|| ErrorCode::Internal("Missing LIMIT replay scan"))?;
    Ok(plan.derive(vec![replay_scan(child, parts)?]))
}

struct LimitReplayProgress {
    remaining: usize,
    filter: Arc<RuntimeLimitFilter>,
}

impl Transform for LimitReplayProgress {
    const NAME: &'static str = "LimitReplayProgress";

    fn transform(&mut self, block: DataBlock) -> Result<DataBlock> {
        if self.remaining != 0 {
            self.remaining = self.remaining.saturating_sub(block.num_rows());
            if self.remaining == 0 {
                log::info!("LIMIT partition replay satisfied; skipping segment pruning");
                self.filter
                    .resolve_partition_replay(ReplayDecision::Satisfied);
            }
        }
        Ok(block)
    }

    fn on_finish(&mut self) -> Result<()> {
        if self.remaining != 0 {
            self.filter
                .resolve_partition_replay(ReplayDecision::NeedRemaining);
        }
        Ok(())
    }
}

impl PhysicalPlanBuilder {
    fn contains_merge_exchange(plan: &PhysicalPlan) -> bool {
        if let Some(exchange) = Exchange::from_physical_plan(plan)
            && exchange.kind == FragmentKind::Merge
        {
            return true;
        }

        plan.children().any(Self::contains_merge_exchange)
    }

    fn build_row_fetch_shuffle_key(
        input_schema: &databend_common_expression::DataSchema,
        row_id_col_offset: usize,
    ) -> Result<databend_common_expression::RemoteExpr> {
        let row_id_field = input_schema.field(row_id_col_offset);
        let row_id_expr = Expr::ColumnRef(ColumnRef {
            span: None,
            id: row_id_col_offset,
            data_type: row_id_field.data_type().clone(),
            display_name: row_id_field.name().to_string(),
        });
        let block_prefix = check_function(
            None,
            "bit_shift_right",
            &[],
            &[
                row_id_expr,
                Expr::Constant(Constant {
                    span: None,
                    scalar: Scalar::Number(((64 - NUM_ROW_ID_PREFIX_BITS) as u64).into()),
                    data_type: DataType::Number(NumberDataType::UInt64),
                }),
            ],
            &BUILTIN_FUNCTIONS,
        )?;
        Ok(block_prefix.as_remote_expr())
    }

    pub async fn build_limit(
        &mut self,
        s_expr: &SExpr,
        limit: &databend_common_sql::plans::Limit,
        mut required: ColumnSet,
        stat_info: PlanStatsInfo,
    ) -> Result<PhysicalPlan> {
        // 1. Prune unused Columns.
        // Apply lazy.
        let metadata = self.metadata.read().clone();

        let support_lazy_materialize = s_expr.child(0)?.support_lazy_materialize();
        if !limit.lazy_columns.is_empty() && support_lazy_materialize {
            required = required
                .difference(&limit.lazy_columns)
                .cloned()
                .collect::<ColumnSet>();

            required.extend(metadata.row_id_indexes());
        }

        // 2. Build physical plan.
        let input_plan = self.build(s_expr.child(0)?, required).await?;
        // A distributed `RowFetch` reshuffles by row id, so the input ordering has to be
        // captured before `input_plan` is moved in order to restore it afterwards.
        let order_by = Sort::from_physical_plan(&input_plan).map(|sort| sort.order_by.clone());
        let plan = PhysicalPlan::new(Limit {
            input: input_plan,
            limit: limit.limit,
            offset: limit.offset,
            winning_parts: None,
            capture_winners: None,
            stat_info: Some(stat_info.clone()),
            meta: PhysicalPlanMeta::new("Limit"),
        });
        if limit.before_exchange || limit.lazy_columns.is_empty() || !support_lazy_materialize {
            return Ok(plan);
        }

        self.build_row_fetch_for_lazy_columns(
            plan,
            &limit.lazy_columns,
            limit.limit,
            order_by,
            stat_info,
        )
    }

    /// Build the `RowFetch` chain shared by row-limiting operators after lazy
    /// columns have been excluded from their input plans.
    pub(crate) fn build_row_fetch_for_lazy_columns(
        &self,
        mut plan: PhysicalPlan,
        lazy_columns: &ColumnSet,
        row_limit: Option<usize>,
        order_by: Option<Vec<SortDesc>>,
        stat_info: PlanStatsInfo,
    ) -> Result<PhysicalPlan> {
        let input_schema = plan.output_schema()?;

        // Lazy materialization is enabled.
        let metadata = self.metadata.read();

        // There may be more than one `LIMIT` plan, we don't need to fetch the same columns multiple times.
        // See the case in tests/sqllogictests/suites/crdb/limit:
        // SELECT * FROM (SELECT * FROM t_47283 ORDER BY k LIMIT 4) WHERE a > 5 LIMIT 1
        let mut lazy_columns_by_table: HashMap<IndexType, Vec<Symbol>> = HashMap::new();
        for index in lazy_columns.iter() {
            if input_schema.has_field(&index.to_string()) {
                continue;
            }
            let table_index = match metadata.column(*index) {
                ColumnEntry::BaseTableColumn(c) => c.table_index,
                _ => continue,
            };
            lazy_columns_by_table
                .entry(table_index)
                .or_default()
                .push(*index);
        }

        if lazy_columns_by_table.is_empty() {
            // If there is no lazy column, we don't need to build a `RowFetch` plan.
            return Ok(plan);
        }

        fn collect_table_sources(
            plan: &PhysicalPlan,
            sources: &mut HashMap<IndexType, DataSourcePlan>,
        ) {
            if let Some(scan) = crate::physical_plans::TableScan::from_physical_plan(plan) {
                if let Some(table_index) = scan.table_index {
                    sources
                        .entry(table_index)
                        .or_insert_with(|| (*scan.source).clone());
                }
            }
            for child in plan.children() {
                collect_table_sources(child, sources);
            }
        }

        let mut table_sources = HashMap::new();
        collect_table_sources(&plan, &mut table_sources);

        let mut table_indexes: Vec<IndexType> = lazy_columns_by_table.keys().copied().collect();
        table_indexes.sort_unstable();
        let max_threads = self.ctx.get_settings().get_max_threads()? as usize;
        // A local RowFetch already reads up to `max_threads` blocks concurrently. Avoid a
        // cluster round trip for small limits, where all possible blocks fit in only a few
        // local I/O waves. The runtime metrics below let us tune this conservative guard.
        let distribute_row_fetch = table_indexes.len() == 1
            && row_limit.is_some_and(|rows| rows > max_threads.saturating_mul(4))
            && !self.ctx.get_cluster().is_empty()
            && Self::contains_merge_exchange(&plan);

        let mut row_id_col_offsets = HashMap::new();
        for table_index in table_indexes.iter() {
            let row_id_col_index = match metadata.row_id_index_by_table_index(*table_index) {
                Some(index) => index,
                None => return Ok(plan),
            };
            if !input_schema.has_field(&row_id_col_index.to_string()) {
                return Ok(plan);
            }
            let row_id_col_offset = input_schema.index_of(&row_id_col_index.to_string())?;
            row_id_col_offsets.insert(*table_index, row_id_col_offset);
        }

        for table_index in table_indexes {
            let lazy_columns: &[Symbol] = match lazy_columns_by_table.get(&table_index) {
                Some(columns) => columns,
                None => continue,
            };
            if lazy_columns.is_empty() {
                continue;
            }

            let mut has_inner_column = false;
            let fetched_fields = lazy_columns
                .iter()
                .map(|index| {
                    let col = metadata.column(*index);
                    if let ColumnEntry::BaseTableColumn(c) = col {
                        if c.path_indices.is_some() {
                            has_inner_column = true;
                        }
                    }
                    DataField::new(&index.to_string(), col.data_type())
                })
                .collect();

            let source_info = table_sources
                .get(&table_index)
                .cloned()
                .or_else(|| metadata.get_table_source(&table_index).cloned())
                .ok_or_else(|| {
                    ErrorCode::Internal(format!(
                        "Table source not found for table index {}",
                        table_index
                    ))
                })?;
            let table_schema = source_info.source_info.schema();
            let cols_to_fetch = Self::build_projection(
                &metadata,
                &table_schema,
                lazy_columns.iter(),
                has_inner_column,
                true,
                true,
            );

            let row_id_col_offset =
                row_id_col_offsets
                    .get(&table_index)
                    .copied()
                    .ok_or_else(|| {
                        ErrorCode::Internal(format!(
                            "Internal column {} is not found for table index {}",
                            ROW_ID_COL_NAME, table_index
                        ))
                    })?;

            if distribute_row_fetch {
                let shuffle_key =
                    Self::build_row_fetch_shuffle_key(input_schema.as_ref(), row_id_col_offset)?;
                plan = PhysicalPlan::new(Exchange {
                    input: plan,
                    kind: FragmentKind::RowFetch {
                        row_id_col_offset,
                        local_block_threshold: max_threads.saturating_mul(8).max(128),
                    },
                    keys: vec![shuffle_key],
                    ignore_exchange: false,
                    allow_adjust_parallelism: true,
                    meta: PhysicalPlanMeta::new("Exchange"),
                });
            }

            plan = PhysicalPlan::new(RowFetch {
                meta: PhysicalPlanMeta::new("RowFetch"),
                input: plan,
                source: Box::new(source_info),
                row_id_col_offset,
                winning_key: None,
                cols_to_fetch,
                fetched_fields,
                need_wrap_nullable: false,
                enable_block_id_repartition: false,
                stat_info: Some(stat_info.clone()),
            });

            if distribute_row_fetch {
                plan = PhysicalPlan::new(Exchange {
                    input: plan,
                    kind: FragmentKind::Merge,
                    keys: vec![],
                    ignore_exchange: false,
                    allow_adjust_parallelism: true,
                    meta: PhysicalPlanMeta::new("Exchange"),
                });

                if let Some(order_by) = order_by.clone()
                    && !order_by.is_empty()
                {
                    plan = PhysicalPlan::new(Sort {
                        input: plan,
                        order_by,
                        limit: None,
                        step: SortStep::Single,
                        pre_projection: None,
                        broadcast_id: None,
                        enable_fixed_rows: false,
                        stat_info: Some(stat_info.clone()),
                        meta: PhysicalPlanMeta::new("Sort"),
                    });
                }
            }
        }

        Ok(plan)
    }
}

#[cfg(test)]
mod tests {
    use databend_common_catalog::plan::compute_row_id;
    use databend_common_expression::FromData;
    use databend_common_expression::types::UInt32Type;
    use databend_common_expression::types::UInt64Type;

    use super::*;

    fn recorder() -> RecordScanWinners {
        RecordScanWinners {
            state: Arc::new(Mutex::new(Some(ScanWinnerRows::default()))),
            max_blocks: 2,
        }
    }

    fn row(prefix: u64) -> DataBlock {
        DataBlock::new_from_columns(vec![UInt64Type::from_data(vec![compute_row_id(prefix, 0)])])
    }

    #[test]
    fn test_scan_winners_passes_empty_meta_block() -> Result<()> {
        let mut rec = recorder();
        rec.transform(row(1))?;
        let block = rec.transform(DataBlock::empty_with_meta(Box::new(())))?;
        assert!(block.is_empty() && block.num_columns() == 0 && block.get_meta().is_some());
        rec.transform(row(2))?;
        let rows = rec.state.lock().take().unwrap();
        assert_eq!(rows.count, 2);
        assert_eq!(rows.prefixes, BTreeSet::from([1, 2]));
        Ok(())
    }

    #[test]
    fn test_scan_winners_discards_incomplete_evidence() -> Result<()> {
        let mut rec = recorder();
        rec.transform(row(1))?;
        let input = DataBlock::new_from_columns(vec![UInt32Type::from_data(vec![42])]);
        let output = rec.transform(input.clone())?;
        assert_eq!(output.columns(), input.columns());
        assert_eq!(output.num_rows(), 1);
        rec.transform(row(2))?;
        assert!(rec.state.lock().is_none());
        Ok(())
    }
}
