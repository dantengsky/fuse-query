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
use std::sync::Arc;

use databend_common_ast::Span;
use databend_common_catalog::runtime_filter_info::RuntimeFilterBloom;
use databend_common_catalog::runtime_filter_info::RuntimeFilterEntry;
use databend_common_catalog::runtime_filter_info::RuntimeFilterInfo;
use databend_common_catalog::runtime_filter_info::RuntimeFilterSpatial;
use databend_common_catalog::runtime_filter_info::RuntimeFilterStats;
use databend_common_catalog::sbbf::Sbbf;
use databend_common_catalog::sbbf::SbbfAtomic;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::Cast;
use databend_common_expression::Column;
use databend_common_expression::ColumnRef;
use databend_common_expression::Constant;
use databend_common_expression::Domain;
use databend_common_expression::Expr;
use databend_common_expression::FunctionCall;
use databend_common_expression::Scalar;
use databend_common_expression::cast_scalar;
use databend_common_expression::type_check;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDomain;
use databend_common_expression::types::NumberScalar;
use databend_common_functions::BUILTIN_FUNCTIONS;

use super::builder::should_enable_runtime_filter;
use super::packet::JoinRuntimeFilterPacket;
use super::packet::SerializableDomain;
use super::spatial::rtree_bounds_from_bytes;
use crate::pipelines::processors::transforms::hash_join::desc::RuntimeFilterDesc;
use crate::pipelines::processors::transforms::hash_join::util::min_max_filter;

/// # Note
///
/// The key in the resulting [`HashMap`] is the scan_id, which identifies the scan operator
/// where the runtime filter will be applied. This is different from the runtime filter's own id,
///
/// Each runtime filter (identified by packet.id) is built once and then applied to multiple scans.
/// The probe_targets in RuntimeFilterDesc specify all (probe_key, scan_id) pairs where this filter should be applied.
pub async fn build_runtime_filter_infos(
    packet: JoinRuntimeFilterPacket,
    runtime_filter_descs: HashMap<usize, &RuntimeFilterDesc>,
    selectivity_threshold: u64,
    max_threads: usize,
) -> Result<HashMap<usize, RuntimeFilterInfo>> {
    let total_build_rows = packet.build_rows;
    let Some(packets) = packet.packets else {
        return Ok(HashMap::new());
    };
    let mut filters: HashMap<usize, RuntimeFilterInfo> = HashMap::new();

    // Iterate over all runtime filter packets
    for packet in packets.into_values() {
        let desc = runtime_filter_descs.get(&packet.id).unwrap();
        let bloom_decision =
            should_enable_runtime_filter(desc, total_build_rows, selectivity_threshold);

        // Apply this single runtime filter to all probe targets (scan_id, probe_key pairs)
        // This implements the design goal: "one runtime filter built once, pushed down to multiple scans"
        for (probe_key, scan_id) in &desc.probe_targets {
            let entry = filters.entry(*scan_id).or_default();

            let spatial = if let Some(ref spatial_packet) = packet.spatial {
                let spatial_valid = spatial_packet.valid;
                let spatial_srid = spatial_packet.srid;
                let spatial_rtrees = &spatial_packet.rtrees;
                if spatial_valid && !spatial_rtrees.is_empty() && spatial_srid.is_some() {
                    let rtree_bounds = rtree_bounds_from_bytes(spatial_rtrees)?;
                    let probe_column = resolve_probe_column_ref(probe_key);
                    let column_name = probe_column.id.to_string();
                    let spatial = RuntimeFilterSpatial {
                        column_name,
                        srid: spatial_srid.unwrap(),
                        rtrees: Arc::new(spatial_rtrees.clone()),
                        rtree_bounds,
                    };
                    Some(spatial)
                } else {
                    None
                }
            } else {
                None
            };

            let (inlist, inlist_value_count) = if let Some(ref inlist) = packet.inlist {
                let (expr, value_count) = build_inlist_filter(inlist.clone(), probe_key)?;
                (Some(expr), value_count)
            } else {
                (None, 0)
            };
            let bloom = if bloom_decision.enabled {
                if let Some(ref bloom) = packet.bloom {
                    Some(build_bloom_filter(bloom.clone(), probe_key, max_threads, desc.id).await?)
                } else {
                    None
                }
            } else {
                None
            };

            let min_max = if let Some(ref min_max) = packet.min_max {
                Some(build_min_max_filter(
                    min_max.clone(),
                    probe_key,
                    &desc.build_key,
                )?)
            } else {
                None
            };
            let enabled =
                bloom.is_some() || inlist.is_some() || min_max.is_some() || spatial.is_some();
            let adaptive_bloom = bloom.is_some() && bloom_decision.adaptive;

            let runtime_entry = RuntimeFilterEntry {
                id: desc.id,
                probe_expr: probe_key.clone(),
                bloom,
                spatial,
                inlist,
                inlist_value_count,
                min_max,
                stats: Arc::new(RuntimeFilterStats::new()),
                build_rows: total_build_rows,
                build_table_rows: desc.build_table_rows,
                adaptive_bloom,
                enabled,
            };

            entry.filters.push(runtime_entry);
        }
    }
    Ok(filters)
}

fn build_inlist_filter(inlist: Column, probe_key: &Expr<String>) -> Result<(Expr<String>, usize)> {
    let inlist_value_count = inlist.len();
    if inlist.len() == 0 {
        return Ok((
            Expr::Constant(Constant {
                span: None,
                scalar: Scalar::Boolean(false),
                data_type: DataType::Boolean,
            }),
            0,
        ));
    }
    let probe_key = resolve_probe_column_ref(probe_key);

    // Builds the same expression as type checking
    // `or_filters(eq(probe_key, v1), ..., eq(probe_key, vn))` as a whole, without resolving the
    // `eq` overload once per value: `type_check::check` checks every argument, narrows integer
    // constants of `eq` and then resolves the function from the argument types only, so values
    // whose arguments end up with the same types share one resolution.
    let probe_data_type = probe_key.data_type.clone();
    let probe_column = Expr::ColumnRef(ColumnRef {
        span: probe_key.span,
        id: probe_key.id.to_string(),
        data_type: probe_key.data_type.clone(),
        display_name: probe_key.display_name.clone(),
    });

    let mut resolved: Vec<ResolvedEq> = Vec::new();
    let mut eq_exprs = Vec::with_capacity(inlist_value_count);
    for scalar_ref in inlist.iter() {
        let mut args = vec![
            probe_column.clone(),
            Expr::Constant(Constant {
                span: None,
                scalar: scalar_ref.to_owned(),
                data_type: probe_data_type.clone(),
            }),
        ];
        narrow_eq_integer_constant(&mut args);
        eq_exprs.push(check_inlist_eq(&mut resolved, &args)?);
    }

    let expr = if eq_exprs.len() == 1 {
        eq_exprs.pop().unwrap()
    } else {
        type_check::check_function(None, "or_filters", &[], &eq_exprs, &BUILTIN_FUNCTIONS)?
    };
    Ok((expr, inlist_value_count))
}

/// Private copy of the integer narrowing that `type_check::check` applies to the arguments of
/// a two-argument `eq` before resolving it (the issue 11541 block in `type_check.rs`):
/// c:int16 = 12456 will be resolved as `to_int32(c) == to_int32(12456)`, which hurts the bloom
/// filter, so the literal is cast to the data type of the column when it fits.
///
/// It must stay identical to that block. It is copied instead of shared because moving the
/// block out of `type_check::check` changes the code generation of the expression crate's type
/// checking hot path, which measured 8-10% slower for expressions with integer constants. The
/// differential tests below compare against the real `type_check::check` of the whole raw
/// expression, so the mixed integer type and randomized tests fail if the two diverge.
fn narrow_eq_integer_constant(args: &mut [Expr<String>]) {
    if args.len() != 2 {
        return;
    }

    match args {
        [
            e,
            Expr::Constant(Constant {
                span,
                scalar,
                data_type,
            }),
        ]
        | [
            Expr::Constant(Constant {
                span,
                scalar,
                data_type,
            }),
            e,
        ] => {
            let src_ty = data_type.remove_nullable();
            let dest_ty = e.data_type().remove_nullable();

            if dest_ty.is_integer() && src_ty.is_integer() {
                if let Ok(casted_scalar) =
                    cast_scalar(*span, scalar.clone(), &dest_ty, &BUILTIN_FUNCTIONS)
                {
                    *scalar = casted_scalar;
                    *data_type = scalar.as_ref().infer_data_type();
                }
            }
        }
        _ => {}
    }
}

/// `type_check::check_function("eq", args)`, reusing the resolution of earlier arguments of the
/// same types when it can be replayed.
fn check_inlist_eq(resolved: &mut Vec<ResolvedEq>, args: &[Expr<String>]) -> Result<Expr<String>> {
    let arg_types = args
        .iter()
        .map(|arg| arg.data_type().clone())
        .collect::<Vec<_>>();
    let known = resolved.iter().find(|r| r.arg_types == arg_types);
    if let Some(expr) = known.and_then(|r| r.rebuild(args)) {
        return Ok(expr);
    }

    // First arguments of these types, or a resolution that cannot be replayed.
    let expr = type_check::check_function(None, "eq", &[], args, &BUILTIN_FUNCTIONS)?;
    if known.is_none() {
        resolved.push(ResolvedEq::new(arg_types, args, &expr));
    }
    Ok(expr)
}

/// How `type_check::check_function` rewrote one argument of a call.
enum ArgRewrite {
    Keep,
    Cast {
        span: Span,
        is_try: bool,
        dest_type: DataType,
    },
}

/// The resolution of `eq(probe_key, constant)` for one list of argument types.
///
/// `check_function` picks the overload, return type and generics from the argument types and
/// returns every argument either unchanged or wrapped in one `Cast` (see `check_cast`), so the
/// call for other arguments of the same types only differs in the arguments.
struct ResolvedEq {
    arg_types: Vec<DataType>,
    expr: Expr<String>,
    /// `None` when `expr` is not a call whose arguments have one of the shapes above; every
    /// value with these argument types is then checked in full.
    rewrites: Option<Vec<ArgRewrite>>,
}

impl ResolvedEq {
    fn new(arg_types: Vec<DataType>, args: &[Expr<String>], expr: &Expr<String>) -> Self {
        let rewrites = match expr {
            Expr::FunctionCall(call) if call.args.len() == args.len() => call
                .args
                .iter()
                .zip(args)
                .map(|(checked, original)| match checked {
                    _ if checked == original => Some(ArgRewrite::Keep),
                    Expr::Cast(cast) if cast.expr.as_ref() == original => Some(ArgRewrite::Cast {
                        span: cast.span,
                        is_try: cast.is_try,
                        dest_type: cast.dest_type.clone(),
                    }),
                    _ => None,
                })
                .collect::<Option<Vec<_>>>(),
            _ => None,
        };

        ResolvedEq {
            arg_types,
            expr: expr.clone(),
            rewrites,
        }
    }

    /// The call `check_function` returns for `args`, which have the types of `self.arg_types`.
    fn rebuild(&self, args: &[Expr<String>]) -> Option<Expr<String>> {
        let (Expr::FunctionCall(call), Some(rewrites)) = (&self.expr, &self.rewrites) else {
            return None;
        };

        let args = args
            .iter()
            .zip(rewrites)
            .map(|(arg, rewrite)| match rewrite {
                ArgRewrite::Keep => arg.clone(),
                ArgRewrite::Cast {
                    span,
                    is_try,
                    dest_type,
                } => Expr::Cast(Cast {
                    span: *span,
                    is_try: *is_try,
                    expr: Box::new(arg.clone()),
                    dest_type: dest_type.clone(),
                }),
            })
            .collect();

        Some(Expr::FunctionCall(FunctionCall {
            span: call.span,
            id: call.id.clone(),
            function: call.function.clone(),
            generics: call.generics.clone(),
            args,
            return_type: call.return_type.clone(),
        }))
    }
}

fn build_min_max_filter(
    min_max: SerializableDomain,
    probe_key: &Expr<String>,
    build_key: &Expr,
) -> Result<Expr<String>> {
    let min_max = Domain::from_min_max(
        min_max.min,
        min_max.max,
        &build_key.data_type().remove_nullable(),
    );
    let min_max_filter = match min_max {
        Domain::Number(domain) => match domain {
            NumberDomain::UInt8(simple_domain) => {
                let min = Scalar::Number(NumberScalar::from(simple_domain.min));
                let max = Scalar::Number(NumberScalar::from(simple_domain.max));
                min_max_filter(min, max, probe_key)?
            }
            NumberDomain::UInt16(simple_domain) => {
                let min = Scalar::Number(NumberScalar::from(simple_domain.min));
                let max = Scalar::Number(NumberScalar::from(simple_domain.max));
                min_max_filter(min, max, probe_key)?
            }
            NumberDomain::UInt32(simple_domain) => {
                let min = Scalar::Number(NumberScalar::from(simple_domain.min));
                let max = Scalar::Number(NumberScalar::from(simple_domain.max));
                min_max_filter(min, max, probe_key)?
            }
            NumberDomain::UInt64(simple_domain) => {
                let min = Scalar::Number(NumberScalar::from(simple_domain.min));
                let max = Scalar::Number(NumberScalar::from(simple_domain.max));
                min_max_filter(min, max, probe_key)?
            }
            NumberDomain::Int8(simple_domain) => {
                let min = Scalar::Number(NumberScalar::from(simple_domain.min));
                let max = Scalar::Number(NumberScalar::from(simple_domain.max));
                min_max_filter(min, max, probe_key)?
            }
            NumberDomain::Int16(simple_domain) => {
                let min = Scalar::Number(NumberScalar::from(simple_domain.min));
                let max = Scalar::Number(NumberScalar::from(simple_domain.max));
                min_max_filter(min, max, probe_key)?
            }
            NumberDomain::Int32(simple_domain) => {
                let min = Scalar::Number(NumberScalar::from(simple_domain.min));
                let max = Scalar::Number(NumberScalar::from(simple_domain.max));
                min_max_filter(min, max, probe_key)?
            }
            NumberDomain::Int64(simple_domain) => {
                let min = Scalar::Number(NumberScalar::from(simple_domain.min));
                let max = Scalar::Number(NumberScalar::from(simple_domain.max));
                min_max_filter(min, max, probe_key)?
            }
            NumberDomain::Float32(simple_domain) => {
                let min = Scalar::Number(NumberScalar::from(simple_domain.min));
                let max = Scalar::Number(NumberScalar::from(simple_domain.max));
                min_max_filter(min, max, probe_key)?
            }
            NumberDomain::Float64(simple_domain) => {
                let min = Scalar::Number(NumberScalar::from(simple_domain.min));
                let max = Scalar::Number(NumberScalar::from(simple_domain.max));
                min_max_filter(min, max, probe_key)?
            }
        },
        Domain::String(domain) => {
            let min = Scalar::String(domain.min);
            let max = Scalar::String(domain.max.unwrap());
            min_max_filter(min, max, probe_key)?
        }
        Domain::Date(date_domain) => {
            let min = Scalar::Date(date_domain.min);
            let max = Scalar::Date(date_domain.max);
            min_max_filter(min, max, probe_key)?
        }
        _ => {
            return Err(ErrorCode::UnsupportedDataType(format!(
                "Unsupported domain {:?} for runtime filter",
                min_max,
            )));
        }
    };
    Ok(min_max_filter)
}

async fn build_bloom_filter(
    bloom: Vec<u64>,
    probe_key: &Expr<String>,
    max_threads: usize,
    filter_id: usize,
) -> Result<RuntimeFilterBloom> {
    let probe_column = resolve_probe_column_ref(probe_key);
    let column_name = probe_column.id.to_string();
    let total_items = bloom.len();

    if total_items < 3_000_000 {
        let mut filter = Sbbf::new_with_ndv_fpp(total_items as u64, 0.01)
            .map_err(|e| ErrorCode::Internal(e.to_string()))?;
        filter.insert_hash_batch(&bloom);
        return Ok(RuntimeFilterBloom {
            column_name,
            filter: Arc::new(filter),
        });
    }

    let start = std::time::Instant::now();
    let builder = SbbfAtomic::new_with_ndv_fpp(total_items as u64, 0.01)
        .map_err(|e| ErrorCode::Internal(e.to_string()))?
        .insert_hash_batch_parallel(bloom, max_threads);
    let filter = builder.finish();
    log::info!(
        "filter_id: {}, build_time: {:?}",
        filter_id,
        start.elapsed()
    );

    Ok(RuntimeFilterBloom {
        column_name,
        filter: Arc::new(filter),
    })
}

fn resolve_probe_column_ref(probe_key: &Expr<String>) -> &ColumnRef<String> {
    match probe_key {
        Expr::ColumnRef(col) => col,
        // Support simple cast that only changes nullability, e.g. CAST(col AS Nullable(T))
        Expr::Cast(cast) => match cast.expr.as_ref() {
            Expr::ColumnRef(col) => col,
            _ => unreachable!(),
        },
        _ => unreachable!(),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use databend_common_exception::Result;
    use databend_common_expression::Column;
    use databend_common_expression::ColumnBuilder;
    use databend_common_expression::ColumnRef;
    use databend_common_expression::Constant;
    use databend_common_expression::ConstantFolder;
    use databend_common_expression::Domain;
    use databend_common_expression::Expr;
    use databend_common_expression::FunctionContext;
    use databend_common_expression::RawExpr;
    use databend_common_expression::Scalar;
    use databend_common_expression::type_check;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::DecimalScalar;
    use databend_common_expression::types::DecimalSize;
    use databend_common_expression::types::F32;
    use databend_common_expression::types::F64;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::NumberScalar;
    use databend_common_expression::types::i256;
    use databend_common_functions::BUILTIN_FUNCTIONS;
    use geo_index::rtree::RTreeBuilder;
    use geo_index::rtree::sort::HilbertSort;

    use super::ResolvedEq;
    use super::build_inlist_filter;
    use super::build_runtime_filter_infos;
    use super::check_inlist_eq;
    use super::resolve_probe_column_ref;
    use crate::physical_plans::SpatialRuntimeFilterMode;
    use crate::pipelines::processors::transforms::hash_join::desc::RuntimeFilterDesc;
    use crate::pipelines::processors::transforms::hash_join::runtime_filter::packet::JoinRuntimeFilterPacket;
    use crate::pipelines::processors::transforms::hash_join::runtime_filter::packet::RuntimeFilterPacket;
    use crate::pipelines::processors::transforms::hash_join::runtime_filter::packet::SerializableDomain;
    use crate::pipelines::processors::transforms::hash_join::runtime_filter::packet::SpatialPacket;

    #[tokio::test(flavor = "current_thread")]
    async fn test_build_runtime_filter_infos_selectivity_threshold_only_disables_bloom() {
        let data_type = DataType::Number(NumberDataType::Int32);
        let mut builder = ColumnBuilder::with_capacity(&data_type, 2);
        builder.push(Scalar::Number(1i32.into()).as_ref());
        builder.push(Scalar::Number(10i32.into()).as_ref());
        let inlist = builder.build();

        let build_key = Expr::ColumnRef(ColumnRef {
            span: None,
            id: 0,
            data_type: data_type.clone(),
            display_name: "build_key".to_string(),
        });
        let probe_key = Expr::ColumnRef(ColumnRef {
            span: None,
            id: "probe_key".to_string(),
            data_type: data_type.clone(),
            display_name: "probe_key".to_string(),
        });
        let desc = RuntimeFilterDesc {
            id: 0,
            build_key,
            probe_targets: vec![(probe_key, 7)],
            build_table_rows: Some(10),
            probe_table_rows: None,
            enable_bloom_runtime_filter: true,
            enable_inlist_runtime_filter: true,
            enable_min_max_runtime_filter: true,
            spatial_mode: None,
            build_rows_limit: None,
        };

        let mut packets = HashMap::new();
        packets.insert(0, RuntimeFilterPacket {
            id: 0,
            inlist: Some(inlist),
            min_max: Some(SerializableDomain {
                min: Scalar::Number(1i32.into()),
                max: Scalar::Number(10i32.into()),
            }),
            bloom: Some(vec![11, 22]),
            spatial: None,
        });

        let runtime_filter_infos = build_runtime_filter_infos(
            JoinRuntimeFilterPacket::complete(packets, 2),
            HashMap::from([(0, &desc)]),
            1,
            1,
        )
        .await
        .unwrap();

        let entry = &runtime_filter_infos.get(&7).unwrap().filters[0];
        assert!(entry.bloom.is_none());
        assert!(entry.inlist.is_some());
        assert_eq!(entry.inlist_value_count, 2);
        assert!(entry.min_max.is_some());
        assert!(entry.enabled);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn test_build_runtime_filter_infos_spatial() {
        let data_type = DataType::Number(NumberDataType::Int32);
        let build_key = Expr::ColumnRef(ColumnRef {
            span: None,
            id: 0,
            data_type: data_type.clone(),
            display_name: "build_key".to_string(),
        });
        let probe_key = Expr::ColumnRef(ColumnRef {
            span: None,
            id: "probe_key".to_string(),
            data_type: data_type.clone(),
            display_name: "probe_key".to_string(),
        });
        let desc = RuntimeFilterDesc {
            id: 0,
            build_key,
            probe_targets: vec![(probe_key, 42)],
            build_table_rows: Some(10),
            probe_table_rows: None,
            enable_bloom_runtime_filter: true,
            enable_inlist_runtime_filter: true,
            enable_min_max_runtime_filter: true,
            spatial_mode: Some(SpatialRuntimeFilterMode::Intersects),
            build_rows_limit: None,
        };

        let mut builder = RTreeBuilder::<f64>::new(1);
        builder.add(0.0, 0.0, 1.0, 1.0);
        let rtrees = builder.finish::<HilbertSort>().into_inner();

        let mut packets = HashMap::new();
        packets.insert(0, RuntimeFilterPacket {
            id: 0,
            inlist: None,
            min_max: None,
            bloom: None,
            spatial: Some(SpatialPacket {
                valid: true,
                srid: Some(4326),
                mode: SpatialRuntimeFilterMode::Intersects,
                rtrees,
            }),
        });

        let runtime_filter_infos = build_runtime_filter_infos(
            JoinRuntimeFilterPacket::complete(packets, 1),
            HashMap::from([(0, &desc)]),
            1,
            1,
        )
        .await
        .unwrap();

        let entry = &runtime_filter_infos.get(&42).unwrap().filters[0];
        assert!(entry.bloom.is_none());
        assert!(entry.inlist.is_none());
        assert!(entry.min_max.is_none());
        assert!(entry.enabled);

        let spatial = entry.spatial.as_ref().unwrap();
        assert_eq!(spatial.column_name, "probe_key");
        assert_eq!(spatial.srid, 4326);
        assert_eq!(spatial.rtree_bounds, Some([0.0, 0.0, 1.0, 1.0]));
        assert!(!spatial.rtrees.is_empty());
    }

    #[test]
    fn test_build_inlist_filter() {
        let func_ctx = FunctionContext::default();

        // Create test column with values {1, 10}
        let data_type = DataType::Number(NumberDataType::Int32);
        let mut builder = ColumnBuilder::with_capacity(&data_type, 2);
        builder.push(Scalar::Number(1i32.into()).as_ref());
        builder.push(Scalar::Number(10i32.into()).as_ref());
        let inlist = builder.build();

        // Create probe key expression: column_a
        let probe_key = Expr::ColumnRef(ColumnRef {
            span: None,
            id: "column_a".to_string(),
            data_type: data_type.clone(),
            display_name: "column_a".to_string(),
        });

        // Build the filter expression
        let (filter_expr, inlist_value_count) = build_inlist_filter(inlist, &probe_key).unwrap();
        assert_eq!(inlist_value_count, 2);

        // Test with ConstantFolder - case where column_a in [2,10] (can be folded to constant)
        let mut input_domains = HashMap::new();
        let domain_value_2_10 = Domain::from_min_max(
            Scalar::Number(2i32.into()),
            Scalar::Number(10i32.into()),
            &data_type,
        );
        input_domains.insert("column_a".to_string(), domain_value_2_10);

        let (folded_expr, _) = ConstantFolder::fold_with_domain(
            &filter_expr,
            &input_domains,
            &func_ctx,
            &BUILTIN_FUNCTIONS,
        );

        // Verify it's not folded to constant
        assert!(folded_expr.as_constant().is_none());

        // Test with ConstantFolder - case where column_a in [2,9] (should evaluate to false)
        let mut input_domains_false = HashMap::new();
        let domain_value_2_9 = Domain::from_min_max(
            Scalar::Number(2i32.into()),
            Scalar::Number(9i32.into()),
            &data_type,
        );
        input_domains_false.insert("column_a".to_string(), domain_value_2_9);

        let (folded_expr_false, _) = ConstantFolder::fold_with_domain(
            &filter_expr,
            &input_domains_false,
            &func_ctx,
            &BUILTIN_FUNCTIONS,
        );

        // Range [2,9] does not intersect with {1, 10}, so it should fold to constant false
        match folded_expr_false {
            Expr::Constant(Constant {
                scalar: Scalar::Boolean(false),
                ..
            }) => {
                println!("✓ Test passed: column_a in [2,9] correctly evaluated to false");
            }
            _ => {
                panic!("Expected constant false, got: {:?}", folded_expr_false);
            }
        }
    }

    fn collect_string_constant_types(expr: &Expr<String>, constant_types: &mut Vec<DataType>) {
        match expr {
            Expr::Constant(Constant {
                scalar: Scalar::String(_),
                data_type,
                ..
            }) => constant_types.push(data_type.clone()),
            Expr::Cast(cast) => collect_string_constant_types(&cast.expr, constant_types),
            Expr::FunctionCall(call) => {
                for arg in &call.args {
                    collect_string_constant_types(arg, constant_types);
                }
            }
            Expr::LambdaFunctionCall(call) => {
                for arg in &call.args {
                    collect_string_constant_types(arg, constant_types);
                }
            }
            Expr::Constant(_) | Expr::ColumnRef(_) => {}
        }
    }

    #[test]
    fn test_build_inlist_filter_nullable_string_preserves_constant_type() {
        let data_type = DataType::String;
        let probe_data_type = DataType::Nullable(Box::new(DataType::String));
        let mut builder = ColumnBuilder::with_capacity(&data_type, 2);
        builder.push(Scalar::String("a".to_string()).as_ref());
        builder.push(Scalar::String("b".to_string()).as_ref());
        let inlist = builder.build();

        let probe_key = Expr::ColumnRef(ColumnRef {
            span: None,
            id: "column_s".to_string(),
            data_type: probe_data_type.clone(),
            display_name: "column_s".to_string(),
        });

        let (filter_expr, inlist_value_count) = build_inlist_filter(inlist, &probe_key).unwrap();
        assert_eq!(inlist_value_count, 2);

        let mut constant_types = Vec::new();
        collect_string_constant_types(&filter_expr, &mut constant_types);
        assert_eq!(constant_types, vec![
            probe_data_type.clone(),
            probe_data_type
        ]);
    }

    #[test]
    fn test_build_inlist_filter_large() {
        let func_ctx = FunctionContext::default();

        // Create test column with 1024 elements: {0, 1, 2, ..., 1023}
        let data_type = DataType::Number(NumberDataType::Int32);
        let mut builder = ColumnBuilder::with_capacity(&data_type, 1024);
        for i in 0..1024 {
            builder.push(Scalar::Number((i).into()).as_ref());
        }
        let inlist = builder.build();

        // Create probe key expression: column_b
        let probe_key = Expr::ColumnRef(ColumnRef {
            span: None,
            id: "column_b".to_string(),
            data_type: data_type.clone(),
            display_name: "column_b".to_string(),
        });

        // Build the filter expression - this should create a balanced binary tree
        let (filter_expr, inlist_value_count) = build_inlist_filter(inlist, &probe_key).unwrap();
        assert_eq!(inlist_value_count, 1024);

        // Verify the expression was built successfully
        assert!(
            filter_expr.as_constant().is_none(),
            "Filter expression should not be a constant"
        );

        // Test with ConstantFolder - case where column_b in [500, 600]
        // (should intersect with our range [0, 1023])
        let mut input_domains = HashMap::new();
        let domain_value_500_600 = Domain::from_min_max(
            Scalar::Number(500i32.into()),
            Scalar::Number(600i32.into()),
            &data_type,
        );
        input_domains.insert("column_b".to_string(), domain_value_500_600);

        let (folded_expr, _) = ConstantFolder::fold_with_domain(
            &filter_expr,
            &input_domains,
            &func_ctx,
            &BUILTIN_FUNCTIONS,
        );

        // Should not fold to constant since there's intersection
        assert!(
            folded_expr.as_constant().is_none(),
            "Expression should not fold to constant when there's intersection"
        );

        // Test with ConstantFolder - case where column_b in [2000, 3000]
        // (should NOT intersect with our range [0, 1023])
        let mut input_domains_no_intersect = HashMap::new();
        let domain_value_2000_3000 = Domain::from_min_max(
            Scalar::Number(2000i32.into()),
            Scalar::Number(3000i32.into()),
            &data_type,
        );
        input_domains_no_intersect.insert("column_b".to_string(), domain_value_2000_3000);

        let (folded_expr_false, _) = ConstantFolder::fold_with_domain(
            &filter_expr,
            &input_domains_no_intersect,
            &func_ctx,
            &BUILTIN_FUNCTIONS,
        );

        // Range [2000, 3000] does not intersect with {0, 1, 2, ..., 1023},
        // so it should fold to constant false
        match folded_expr_false {
            Expr::Constant(Constant {
                scalar: Scalar::Boolean(false),
                ..
            }) => {
                println!(
                    "✓ Test passed: column_b in [2000,3000] correctly evaluated to false for 1024 elements"
                );
            }
            _ => {
                panic!(
                    "Expected constant false for non-intersecting range, got: {:?}",
                    folded_expr_false
                );
            }
        }

        println!(
            "✓ Large inlist filter test (1024 elements) passed - balanced binary tree working correctly"
        );
    }

    /// The construction `build_inlist_filter` used before reusing `eq` resolutions: type check
    /// `or_filters(eq(probe_key, v1), ..., eq(probe_key, vn))` as one raw expression.
    fn build_inlist_filter_reference(
        inlist: Column,
        probe_key: &Expr<String>,
    ) -> Result<(Expr<String>, usize)> {
        let inlist_value_count = inlist.len();
        if inlist.len() == 0 {
            return Ok((
                Expr::Constant(Constant {
                    span: None,
                    scalar: Scalar::Boolean(false),
                    data_type: DataType::Boolean,
                }),
                0,
            ));
        }
        let probe_key = resolve_probe_column_ref(probe_key);
        let probe_data_type = probe_key.data_type.clone();
        let raw_probe_key = RawExpr::ColumnRef {
            span: probe_key.span,
            id: probe_key.id.to_string(),
            data_type: probe_key.data_type.clone(),
            display_name: probe_key.display_name.clone(),
        };

        let eq_exprs: Vec<RawExpr<String>> = inlist
            .iter()
            .map(|scalar_ref| RawExpr::FunctionCall {
                span: None,
                name: "eq".to_string(),
                params: vec![],
                args: vec![raw_probe_key.clone(), RawExpr::Constant {
                    span: None,
                    scalar: scalar_ref.to_owned(),
                    data_type: Some(probe_data_type.clone()),
                }],
            })
            .collect();

        let or_filters_expr = if eq_exprs.len() == 1 {
            eq_exprs[0].clone()
        } else {
            RawExpr::FunctionCall {
                span: None,
                name: "or_filters".to_string(),
                params: vec![],
                args: eq_exprs,
            }
        };

        let expr = type_check::check(&or_filters_expr, &BUILTIN_FUNCTIONS)?;
        Ok((expr, inlist_value_count))
    }

    fn probe_column(data_type: DataType) -> Expr<String> {
        Expr::ColumnRef(ColumnRef {
            span: None,
            id: "probe".to_string(),
            data_type,
            display_name: "probe".to_string(),
        })
    }

    fn column_of(data_type: &DataType, values: &[Scalar]) -> Column {
        let mut builder = ColumnBuilder::with_capacity(data_type, values.len());
        for value in values {
            builder.push(value.as_ref());
        }
        builder.build()
    }

    fn assert_matches_reference(inlist: Column, probe_type: DataType) {
        let probe_key = probe_column(probe_type.clone());
        let context = format!(
            "build {} ({} values), probe {probe_type}",
            inlist.data_type(),
            inlist.len()
        );
        let expected = build_inlist_filter_reference(inlist.clone(), &probe_key);
        let actual = build_inlist_filter(inlist, &probe_key);
        match (expected, actual) {
            (Ok((expected, expected_count)), Ok((actual, actual_count))) => {
                assert_eq!(expected_count, actual_count, "{context}");
                assert_eq!(expected, actual, "{context}");
                assert_eq!(expected.sql_display(), actual.sql_display(), "{context}");
                assert_eq!(format!("{expected:?}"), format!("{actual:?}"), "{context}");
            }
            (Err(expected), Err(actual)) => {
                assert_eq!(expected.code(), actual.code(), "{context}");
                assert_eq!(expected.message(), actual.message(), "{context}");
            }
            (expected, actual) => panic!(
                "{context}: reference {:?}, actual {:?}",
                expected.map(|(e, _)| e.sql_display()),
                actual.map(|(e, _)| e.sql_display())
            ),
        }
    }

    /// Fixed-seed linear congruential generator, so failures are reproducible.
    struct Lcg(u64);

    impl Lcg {
        fn next(&mut self) -> u64 {
            self.0 = self
                .0
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            self.0 >> 11
        }

        fn below(&mut self, n: u64) -> u64 {
            self.next() % n
        }
    }

    const INTEGER_TYPES: [NumberDataType; 8] = [
        NumberDataType::Int8,
        NumberDataType::Int16,
        NumberDataType::Int32,
        NumberDataType::Int64,
        NumberDataType::UInt8,
        NumberDataType::UInt16,
        NumberDataType::UInt32,
        NumberDataType::UInt64,
    ];

    const DECIMAL_SIZES: [(u8, u8); 8] = [
        (5, 2),
        (18, 0),
        (18, 6),
        (20, 8),
        (38, 0),
        (38, 18),
        (39, 4),
        (76, 38),
    ];

    fn scalar_types() -> Vec<DataType> {
        let mut types: Vec<DataType> = INTEGER_TYPES
            .iter()
            .map(|ty| DataType::Number(*ty))
            .collect();
        types.push(DataType::Number(NumberDataType::Float32));
        types.push(DataType::Number(NumberDataType::Float64));
        types.push(DataType::String);
        for (precision, scale) in DECIMAL_SIZES {
            types.push(DataType::Decimal(DecimalSize::new_unchecked(
                precision, scale,
            )));
        }
        types.push(DataType::Date);
        types.push(DataType::Timestamp);
        types.push(DataType::Boolean);
        types
    }

    /// Boundary values of every integer type, so build values hit the edges of narrower probe
    /// types and the values just outside them.
    fn integer_edges() -> Vec<i128> {
        let mut edges = vec![0, 1, -1, 2, -2, 100, -100];
        for (min, max) in [
            (i8::MIN as i128, i8::MAX as i128),
            (i16::MIN as i128, i16::MAX as i128),
            (i32::MIN as i128, i32::MAX as i128),
            (i64::MIN as i128, i64::MAX as i128),
            (0, u8::MAX as i128),
            (0, u16::MAX as i128),
            (0, u32::MAX as i128),
            (0, u64::MAX as i128),
        ] {
            edges.extend([min, min - 1, min + 1, max, max - 1, max + 1]);
        }
        edges
    }

    fn integer_scalar(ty: NumberDataType, value: i128) -> Option<Scalar> {
        let number = match ty {
            NumberDataType::Int8 => NumberScalar::Int8(i8::try_from(value).ok()?),
            NumberDataType::Int16 => NumberScalar::Int16(i16::try_from(value).ok()?),
            NumberDataType::Int32 => NumberScalar::Int32(i32::try_from(value).ok()?),
            NumberDataType::Int64 => NumberScalar::Int64(i64::try_from(value).ok()?),
            NumberDataType::UInt8 => NumberScalar::UInt8(u8::try_from(value).ok()?),
            NumberDataType::UInt16 => NumberScalar::UInt16(u16::try_from(value).ok()?),
            NumberDataType::UInt32 => NumberScalar::UInt32(u32::try_from(value).ok()?),
            NumberDataType::UInt64 => NumberScalar::UInt64(u64::try_from(value).ok()?),
            _ => return None,
        };
        Some(Scalar::Number(number))
    }

    fn random_scalar(ty: &DataType, rng: &mut Lcg) -> Scalar {
        match ty {
            DataType::Number(NumberDataType::Float32) => {
                let values = [0.0f32, -0.0, 1.5, -2.25, f32::MAX, f32::MIN, f32::NAN];
                let value = match rng.below(3) {
                    0 => values[rng.below(values.len() as u64) as usize],
                    _ => (rng.next() as i64 % 1_000_000) as f32 / 7.0,
                };
                Scalar::Number(NumberScalar::Float32(F32::from(value)))
            }
            DataType::Number(NumberDataType::Float64) => {
                let values = [0.0f64, -0.0, 1.5, -2.25, f64::MAX, f64::MIN, f64::NAN];
                let value = match rng.below(3) {
                    0 => values[rng.below(values.len() as u64) as usize],
                    _ => (rng.next() as i64 % 1_000_000_000) as f64 / 7.0,
                };
                Scalar::Number(NumberScalar::Float64(F64::from(value)))
            }
            DataType::Number(number) => loop {
                let value = match rng.below(3) {
                    0 => {
                        let edges = integer_edges();
                        edges[rng.below(edges.len() as u64) as usize]
                    }
                    1 => rng.below(1000) as i128 - 500,
                    _ => (rng.next() as i64) as i128 * if rng.below(2) == 0 { 1 } else { -1 },
                };
                if let Some(scalar) = integer_scalar(*number, value) {
                    break scalar;
                }
            },
            DataType::String => {
                let len = rng.below(24) as usize;
                Scalar::String(
                    (0..len)
                        .map(|_| (b'a' + rng.below(26) as u8) as char)
                        .collect(),
                )
            }
            DataType::Decimal(size) => {
                let bound = 10i128.pow(size.precision().min(38) as u32);
                let value = (rng.next() as i128 * rng.next() as i128) % bound
                    * if rng.below(2) == 0 { 1 } else { -1 };
                let decimal = if size.precision() <= 18 {
                    DecimalScalar::Decimal64(
                        value as i64 % 10i64.pow(size.precision() as u32),
                        *size,
                    )
                } else if size.precision() <= 38 {
                    DecimalScalar::Decimal128(value, *size)
                } else {
                    DecimalScalar::Decimal256(i256::from(value), *size)
                };
                Scalar::Decimal(decimal)
            }
            DataType::Date => Scalar::Date(rng.below(200_000) as i32 - 100_000),
            DataType::Timestamp => {
                Scalar::Timestamp((rng.below(2_000_000_000_000_000) as i64) - 1_000_000_000_000_000)
            }
            DataType::Boolean => Scalar::Boolean(rng.below(2) == 0),
            _ => unreachable!("unsupported test type {ty}"),
        }
    }

    fn random_values(ty: &DataType, len: usize, rng: &mut Lcg) -> Vec<Scalar> {
        (0..len).map(|_| random_scalar(ty, rng)).collect()
    }

    #[test]
    fn test_build_inlist_filter_matches_reference_for_each_type() {
        let mut rng = Lcg(0x5eed_0001);
        for ty in scalar_types() {
            let lens: &[usize] = match ty {
                DataType::Number(NumberDataType::Int32 | NumberDataType::Int64)
                | DataType::String => &[1, 2, 300, 1023, 1024],
                _ => &[1, 2, 37],
            };
            for &len in lens {
                let values = random_values(&ty, len, &mut rng);
                for probe_type in [ty.clone(), ty.wrap_nullable()] {
                    assert_matches_reference(column_of(&ty, &values), probe_type);
                }
            }
        }
    }

    #[test]
    fn test_build_inlist_filter_matches_reference_for_mixed_integer_types() {
        // Build and probe keys of different integer widths and signedness, with values outside
        // the probe type so that narrowing the constant both succeeds and fails in one list.
        let mut rng = Lcg(0x5eed_0002);
        let edges = integer_edges();
        for build in INTEGER_TYPES {
            let build_type = DataType::Number(build);
            let mut values: Vec<Scalar> = edges
                .iter()
                .filter_map(|value| integer_scalar(build, *value))
                .collect();
            values.extend(random_values(&build_type, 20, &mut rng));
            for probe in INTEGER_TYPES {
                let probe_type = DataType::Number(probe);
                assert_matches_reference(column_of(&build_type, &values), probe_type.clone());
                assert_matches_reference(
                    column_of(&build_type, &values),
                    probe_type.wrap_nullable(),
                );
            }
        }
    }

    #[test]
    fn test_build_inlist_filter_matches_reference_randomized() {
        let mut rng = Lcg(0x5eed_0003);
        let types = scalar_types();
        for _ in 0..300 {
            let build_type = types[rng.below(types.len() as u64) as usize].clone();
            let probe_type = match &build_type {
                DataType::Number(number) if INTEGER_TYPES.contains(number) => {
                    DataType::Number(INTEGER_TYPES[rng.below(8) as usize])
                }
                DataType::Decimal(_) => {
                    let (precision, scale) = DECIMAL_SIZES[rng.below(8) as usize];
                    DataType::Decimal(DecimalSize::new_unchecked(precision, scale))
                }
                _ => build_type.clone(),
            };
            let probe_type = if rng.below(2) == 0 {
                probe_type.wrap_nullable()
            } else {
                probe_type
            };
            let len = 1 + rng.below(64) as usize;
            let values = random_values(&build_type, len, &mut rng);
            assert_matches_reference(column_of(&build_type, &values), probe_type);
        }
    }

    #[test]
    fn test_build_inlist_filter_matches_reference_with_nulls() {
        // The inlist column is built from non-nullable build keys, but check that NULL values
        // would still produce the same expression.
        let mut rng = Lcg(0x5eed_0004);
        for ty in [
            DataType::Number(NumberDataType::Int32),
            DataType::Number(NumberDataType::UInt8),
            DataType::String,
            DataType::Decimal(DecimalSize::new_unchecked(38, 18)),
        ] {
            let nullable = ty.wrap_nullable();
            let mut values = random_values(&ty, 10, &mut rng);
            values.insert(3, Scalar::Null);
            values.push(Scalar::Null);
            assert_matches_reference(column_of(&nullable, &values), nullable.clone());
            if matches!(ty, DataType::Number(_)) {
                assert_matches_reference(
                    column_of(&nullable, &values),
                    DataType::Number(NumberDataType::Int16).wrap_nullable(),
                );
            }
        }
    }

    #[test]
    fn test_check_inlist_eq_falls_back_when_resolution_cannot_be_replayed() {
        let probe = probe_column(DataType::Number(NumberDataType::Int16));
        let args_of = |value: i64| {
            vec![
                probe.clone(),
                Expr::Constant(Constant {
                    span: None,
                    scalar: Scalar::Number(NumberScalar::Int64(value)),
                    data_type: DataType::Number(NumberDataType::Int64),
                }),
            ]
        };
        let full_check = |args: &[Expr<String>]| {
            type_check::check_function(None, "eq", &[], args, &BUILTIN_FUNCTIONS).unwrap()
        };

        // eq(Int16, Int64) casts the probe column, which is replayed with a new constant.
        let first = args_of(1);
        let mut resolved = vec![ResolvedEq::new(
            first.iter().map(|arg| arg.data_type().clone()).collect(),
            &first,
            &full_check(&first),
        )];
        assert!(resolved[0].rewrites.is_some());
        let second = args_of(70000);
        assert_eq!(
            check_inlist_eq(&mut resolved, &second).unwrap(),
            full_check(&second)
        );
        assert_eq!(resolved.len(), 1);

        // A resolution whose shape is not a plain rewrite of its arguments is never replayed;
        // every value with these argument types is then checked in full.
        let unexpected = Expr::Constant(Constant {
            span: None,
            scalar: Scalar::Boolean(true),
            data_type: DataType::Boolean,
        });
        let mut resolved = vec![ResolvedEq::new(
            first.iter().map(|arg| arg.data_type().clone()).collect(),
            &first,
            &unexpected,
        )];
        assert!(resolved[0].rewrites.is_none());
        assert!(resolved[0].rebuild(&second).is_none());
        assert_eq!(
            check_inlist_eq(&mut resolved, &second).unwrap(),
            full_check(&second)
        );
        assert_eq!(resolved.len(), 1);
    }
}
