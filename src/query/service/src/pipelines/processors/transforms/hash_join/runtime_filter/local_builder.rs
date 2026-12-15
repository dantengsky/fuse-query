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

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::ColumnBuilder;
use databend_common_expression::DataBlock;
use databend_common_expression::Domain;
use databend_common_expression::Evaluator;
use databend_common_expression::FunctionContext;
use databend_common_expression::HashMethodKind;
use databend_common_expression::RawExpr;
use databend_common_expression::Scalar;
use databend_common_expression::types::DataType;
use databend_common_expression::types::geometry::extract_geo_and_srid;
use databend_common_functions::BUILTIN_FUNCTIONS;
use geo::algorithm::bounding_rect::BoundingRect;

use crate::physical_plans::SpatialRuntimeFilterMode;
use crate::pipelines::processors::transforms::hash_join::desc::RuntimeFilterDesc;
use crate::pipelines::processors::transforms::hash_join::runtime_filter::packet::JoinRuntimeFilterPacket;
use crate::pipelines::processors::transforms::hash_join::runtime_filter::packet::RuntimeFilterPacket;
use crate::pipelines::processors::transforms::hash_join::runtime_filter::packet::SerializableDomain;
use crate::pipelines::processors::transforms::hash_join::runtime_filter::packet::SpatialPacket;
use crate::pipelines::processors::transforms::hash_join::runtime_filter::spatial::build_rtree_from_rects_with_threshold;
use crate::pipelines::processors::transforms::hash_join::util::hash_by_method_for_bloom;

struct SingleFilterBuilder {
    id: usize,
    inlist_data_type: DataType,
    hash_method: Option<HashMethodKind>,

    min_max_domain: Option<Domain>,
    min_max_threshold: usize,

    inlist_builder: Option<ColumnBuilder>,
    inlist_threshold: usize,

    bloom_hashes: Option<Vec<u64>>,
    bloom_threshold: usize,

    spatial_mode: Option<SpatialRuntimeFilterMode>,
    spatial_rects: Vec<(f64, f64, f64, f64)>,
    spatial_srid: Option<i32>,
    spatial_srid_mixed: bool,
    spatial_threshold: usize,

    /// Build rows after which the filter is abandoned, see `RuntimeFilterDesc::build_rows_limit`.
    build_rows_limit: Option<usize>,
    /// Set once the build side exceeded `build_rows_limit`. An abandoned builder holds no
    /// partial state and never collects again, so its packet carries no filter at all and the
    /// merged filter of the join is dropped rather than built from a subset of the build rows.
    abandoned: bool,
}

impl SingleFilterBuilder {
    fn new(
        desc: &RuntimeFilterDesc,
        inlist_threshold: usize,
        bloom_threshold: usize,
        min_max_threshold: usize,
        spatial_threshold: usize,
        selectivity_threshold: u64,
    ) -> Result<Self> {
        let data_type = desc.build_key.data_type().clone();
        let bloom_data_type = data_type.remove_nullable();
        let hash_method = if desc.spatial_mode.is_some() {
            None
        } else {
            Some(DataBlock::choose_hash_method_with_types(&[
                bloom_data_type.clone(),
            ])?)
        };

        Ok(Self {
            id: desc.id,
            inlist_data_type: bloom_data_type,
            hash_method,
            min_max_domain: None,
            min_max_threshold: if desc.enable_min_max_runtime_filter {
                min_max_threshold
            } else {
                0
            },
            inlist_builder: None,
            inlist_threshold: if desc.enable_inlist_runtime_filter {
                inlist_threshold
            } else {
                0
            },
            bloom_hashes: None,
            bloom_threshold: if desc.enable_bloom_runtime_filter {
                bloom_threshold.min(bloom_selectivity_row_limit(desc, selectivity_threshold))
            } else {
                0
            },
            spatial_mode: desc.spatial_mode.clone(),
            spatial_rects: Vec::new(),
            spatial_srid: None,
            spatial_srid_mixed: false,
            spatial_threshold,
            // Only the value filters honour the limit; a spatial filter has no such state.
            build_rows_limit: desc
                .build_rows_limit
                .filter(|_| desc.spatial_mode.is_none())
                .map(|limit| limit.min(usize::MAX as u64) as usize),
            abandoned: false,
        })
    }

    /// Whether the filter is still being built after `total_rows` build rows were observed.
    ///
    /// Abandons the filter when the build side grew past the limit, dropping everything
    /// collected so far.
    fn is_collecting(&mut self, total_rows: usize) -> bool {
        if self.abandoned {
            return false;
        }
        if self
            .build_rows_limit
            .is_some_and(|limit| total_rows > limit)
        {
            self.abandoned = true;
            self.min_max_domain = None;
            self.inlist_builder = None;
            self.bloom_hashes = None;
            return false;
        }
        true
    }

    fn add_column(&mut self, column: &Column, total_rows: usize) -> Result<()> {
        let new_total = total_rows + column.len();
        if self.spatial_mode.is_some() {
            self.add_spatial_bbox(column)?;
            return Ok(());
        }
        self.add_min_max(column, new_total);
        self.add_inlist(column, new_total);
        self.add_bloom(column, new_total)?;
        Ok(())
    }

    fn add_min_max(&mut self, column: &Column, new_total: usize) {
        if new_total > self.min_max_threshold {
            self.min_max_domain = None;
            return;
        }
        let col_domain = column.remove_nullable().domain();
        self.min_max_domain = Some(match self.min_max_domain.take() {
            Some(d) => d.merge(&col_domain),
            None => col_domain,
        });
    }

    fn add_inlist(&mut self, column: &Column, new_total: usize) {
        if new_total > self.inlist_threshold {
            self.inlist_builder = None;
            return;
        }
        let column = column.remove_nullable();
        let mut builder = match self.inlist_builder.take() {
            Some(b) => b,
            None => ColumnBuilder::with_capacity(&self.inlist_data_type, column.len()),
        };
        builder.append_column(&column);
        self.inlist_builder = Some(builder);
    }

    fn add_bloom(&mut self, column: &Column, new_total: usize) -> Result<()> {
        if new_total > self.bloom_threshold {
            self.bloom_hashes = None;
            return Ok(());
        }
        let mut hashes = match self.bloom_hashes.take() {
            Some(h) => h,
            None => Vec::with_capacity(column.len()),
        };
        hashes.reserve(column.len());
        let entry = BlockEntry::from(column.remove_nullable());
        let hash_method = self
            .hash_method
            .as_ref()
            .expect("hash_method must exist for non-spatial filters");
        hash_by_method_for_bloom(hash_method, (&[entry]).into(), column.len(), &mut hashes)?;
        self.bloom_hashes = Some(hashes);
        Ok(())
    }

    fn add_spatial_bbox(&mut self, column: &Column) -> Result<()> {
        if self.spatial_srid_mixed {
            return Ok(());
        }

        for value in column.iter() {
            let Some((geo, srid)) = extract_geo_and_srid(value)? else {
                continue;
            };

            if let Some(prev) = self.spatial_srid {
                if prev != srid {
                    self.spatial_srid_mixed = true;
                    self.spatial_rects.clear();
                    return Ok(());
                }
            } else {
                self.spatial_srid = Some(srid);
            }

            if let Some(rect) = geo.bounding_rect() {
                let min = rect.min();
                let max = rect.max();
                self.spatial_rects.push((min.x, min.y, max.x, max.y));
            }
        }

        Ok(())
    }

    fn finish(mut self, func_ctx: &FunctionContext) -> Result<RuntimeFilterPacket> {
        if self.spatial_mode.is_some() {
            let id = self.id;
            let spatial_packet = self.finish_spatial_packet()?;
            Ok(RuntimeFilterPacket {
                id,
                min_max: None,
                inlist: None,
                bloom: None,
                spatial: Some(spatial_packet),
            })
        } else {
            let min_max = self.min_max_domain.take().map(|domain| {
                let (min, max) = domain.to_minmax();
                SerializableDomain { min, max }
            });

            let inlist = if let Some(builder) = self.inlist_builder.take() {
                let column = builder.build();
                if column.len() == 0 {
                    None
                } else {
                    Some(dedup_column(column, func_ctx, &self.inlist_data_type)?)
                }
            } else {
                None
            };

            let bloom = self.bloom_hashes.take();

            Ok(RuntimeFilterPacket {
                id: self.id,
                min_max,
                inlist,
                bloom,
                spatial: None,
            })
        }
    }

    fn finish_spatial_packet(self) -> Result<SpatialPacket> {
        let SingleFilterBuilder {
            spatial_rects,
            spatial_srid,
            spatial_srid_mixed,
            spatial_threshold,
            spatial_mode,
            ..
        } = self;

        let spatial_mode = spatial_mode.unwrap();
        if spatial_srid_mixed {
            return Ok(SpatialPacket {
                valid: false,
                srid: None,
                mode: spatial_mode,
                rtrees: Vec::new(),
            });
        }

        let rect_count = spatial_rects.len();
        let packet_mode = spatial_mode.clone();
        let rect_mode = spatial_mode.clone();
        let rects = spatial_rects
            .into_iter()
            .map(move |(min_x, min_y, max_x, max_y)| match rect_mode {
                SpatialRuntimeFilterMode::DistanceWithin(distance) => (
                    min_x - distance,
                    min_y - distance,
                    max_x + distance,
                    max_y + distance,
                ),
                _ => (min_x, min_y, max_x, max_y),
            });
        let rtrees = build_rtree_from_rects_with_threshold(rects, rect_count, spatial_threshold)?;

        Ok(SpatialPacket {
            valid: true,
            srid: spatial_srid,
            mode: packet_mode,
            rtrees,
        })
    }
}

pub struct RuntimeFilterLocalBuilder {
    func_ctx: FunctionContext,
    builders: Vec<SingleFilterBuilder>,
    local_rows: usize,
    observed_build_rows: Arc<AtomicUsize>,
    runtime_filters: Vec<RuntimeFilterDesc>,
}

impl RuntimeFilterLocalBuilder {
    pub fn try_create(
        func_ctx: &FunctionContext,
        descs: Vec<RuntimeFilterDesc>,
        inlist_threshold: usize,
        bloom_threshold: usize,
        min_max_threshold: usize,
        spatial_threshold: usize,
        selectivity_threshold: u64,
        observed_build_rows: Arc<AtomicUsize>,
    ) -> Result<Option<Self>> {
        if descs.is_empty() {
            return Ok(None);
        }

        let mut builders = Vec::with_capacity(descs.len());
        for desc in descs.iter() {
            builders.push(SingleFilterBuilder::new(
                desc,
                inlist_threshold,
                bloom_threshold,
                min_max_threshold,
                spatial_threshold,
                selectivity_threshold,
            )?);
        }

        Ok(Some(Self {
            func_ctx: func_ctx.clone(),
            builders,
            local_rows: 0,
            observed_build_rows,
            runtime_filters: descs,
        }))
    }

    pub fn add_block(&mut self, block: &DataBlock) -> Result<()> {
        if block.is_empty() {
            return Ok(());
        }

        let evaluator = Evaluator::new(block, &self.func_ctx, &BUILTIN_FUNCTIONS);
        let previous_build_rows = self
            .observed_build_rows
            .fetch_add(block.num_rows(), Ordering::Relaxed);

        for (builder, desc) in self.builders.iter_mut().zip(self.runtime_filters.iter()) {
            // Skip the key evaluation as well: it is the expensive part of a limited filter.
            if !builder.is_collecting(previous_build_rows + block.num_rows()) {
                continue;
            }
            let column = evaluator
                .run(&desc.build_key)?
                .convert_to_full_column(desc.build_key.data_type(), block.num_rows());
            builder.add_column(&column, previous_build_rows)?;
        }

        self.local_rows += block.num_rows();
        Ok(())
    }

    pub fn finish(self, spill_happened: bool) -> Result<JoinRuntimeFilterPacket> {
        let total_rows = self.local_rows;

        if spill_happened {
            return Ok(JoinRuntimeFilterPacket::disable_all(total_rows));
        }

        if total_rows == 0 {
            return Ok(JoinRuntimeFilterPacket::complete_without_filters(0));
        }

        let packets: Vec<_> = self
            .builders
            .into_iter()
            .map(|b| {
                let id = b.id;
                b.finish(&self.func_ctx).map(|p| (id, p))
            })
            .collect::<Result<_>>()?;

        Ok(JoinRuntimeFilterPacket::complete(
            packets.into_iter().collect(),
            total_rows,
        ))
    }
}

fn bloom_selectivity_row_limit(desc: &RuntimeFilterDesc, threshold_percent: u64) -> usize {
    [desc.build_table_rows, desc.probe_table_rows]
        .into_iter()
        .flatten()
        .filter(|rows| *rows != 0)
        .map(|rows| {
            let upper_bound = u128::from(rows) * u128::from(threshold_percent);
            let max_enabled_rows = upper_bound.saturating_sub(1) / 100;
            max_enabled_rows.min(usize::MAX as u128) as usize
        })
        .max()
        .unwrap_or(0)
}

fn dedup_column(
    column: Column,
    func_ctx: &FunctionContext,
    data_type: &DataType,
) -> Result<Column> {
    let array_expr = RawExpr::Constant {
        span: None,
        scalar: Scalar::Array(column),
        data_type: Some(DataType::Array(Box::new(data_type.clone()))),
    };
    let distinct_expr = RawExpr::FunctionCall {
        span: None,
        name: "array_distinct".to_string(),
        params: vec![],
        args: vec![array_expr],
    };

    let expr = databend_common_expression::type_check::check(&distinct_expr, &BUILTIN_FUNCTIONS)?;
    let block = DataBlock::empty();
    let evaluator = Evaluator::new(&block, func_ctx, &BUILTIN_FUNCTIONS);
    let value = evaluator.run(&expr)?;

    Ok(value.into_scalar().unwrap().into_array().unwrap())
}

#[cfg(test)]
mod tests {
    use databend_common_expression::ColumnRef;
    use databend_common_expression::Expr;
    use databend_common_expression::FromData;
    use databend_common_expression::types::StringType;

    use super::*;

    #[test]
    fn test_inlist_runtime_filter_removes_nullable_build_key() -> Result<()> {
        let desc = RuntimeFilterDesc {
            id: 0,
            build_key: Expr::ColumnRef(ColumnRef {
                span: None,
                id: 0,
                data_type: DataType::Nullable(Box::new(DataType::String)),
                display_name: "build_key".to_string(),
            }),
            probe_targets: vec![],
            build_table_rows: Some(2),
            probe_table_rows: None,
            enable_bloom_runtime_filter: false,
            enable_inlist_runtime_filter: true,
            enable_min_max_runtime_filter: false,
            spatial_mode: None,
            build_rows_limit: None,
        };

        let mut builder = SingleFilterBuilder::new(&desc, 10, 0, 0, 0, 10)?;
        let column = StringType::from_opt_data(vec![Some("a"), Some("b")]);
        builder.add_column(&column, 0)?;

        let packet = builder.finish(&FunctionContext::default())?;
        let inlist = packet.inlist.unwrap();
        assert_eq!(inlist.data_type(), DataType::String);
        assert_eq!(inlist.len(), 2);
        Ok(())
    }

    #[test]
    fn test_bloom_selectivity_row_limit_matches_runtime_decision() {
        let desc = RuntimeFilterDesc {
            id: 0,
            build_key: Expr::ColumnRef(ColumnRef {
                span: None,
                id: 0,
                data_type: DataType::String,
                display_name: "build_key".to_string(),
            }),
            probe_targets: vec![],
            build_table_rows: Some(1_000),
            probe_table_rows: Some(20_000),
            enable_bloom_runtime_filter: true,
            enable_inlist_runtime_filter: false,
            enable_min_max_runtime_filter: false,
            spatial_mode: None,
            build_rows_limit: None,
        };

        // The runtime decision uses a strict comparison: build_rows * 100 < table_rows * 10.
        assert_eq!(bloom_selectivity_row_limit(&desc, 10), 1_999);

        let no_statistics = RuntimeFilterDesc {
            build_table_rows: None,
            probe_table_rows: None,
            ..desc
        };
        assert_eq!(bloom_selectivity_row_limit(&no_statistics, 10), 0);
    }

    #[test]
    fn test_bloom_row_threshold_is_inclusive() -> Result<()> {
        let desc = RuntimeFilterDesc {
            id: 0,
            build_key: Expr::ColumnRef(ColumnRef {
                span: None,
                id: 0,
                data_type: DataType::String,
                display_name: "build_key".to_string(),
            }),
            probe_targets: vec![],
            build_table_rows: Some(1_000),
            probe_table_rows: None,
            enable_bloom_runtime_filter: true,
            enable_inlist_runtime_filter: false,
            enable_min_max_runtime_filter: false,
            spatial_mode: None,
            build_rows_limit: None,
        };
        let mut builder = SingleFilterBuilder::new(&desc, 0, 5, 0, 0, 10)?;
        let column = StringType::from_data(vec!["a", "b", "c", "d", "e"]);

        builder.add_column(&column, 0)?;

        assert!(builder.finish(&FunctionContext::default())?.bloom.is_some());
        Ok(())
    }

    #[test]
    fn test_shared_build_rows_stop_unusable_bloom_collection() -> Result<()> {
        let desc = RuntimeFilterDesc {
            id: 0,
            build_key: Expr::ColumnRef(ColumnRef {
                span: None,
                id: 0,
                data_type: DataType::String,
                display_name: "build_key".to_string(),
            }),
            probe_targets: vec![],
            build_table_rows: Some(100),
            probe_table_rows: None,
            enable_bloom_runtime_filter: true,
            enable_inlist_runtime_filter: false,
            enable_min_max_runtime_filter: false,
            spatial_mode: None,
            build_rows_limit: None,
        };
        let observed_build_rows = Arc::new(AtomicUsize::new(0));
        let mut first = RuntimeFilterLocalBuilder::try_create(
            &FunctionContext::default(),
            vec![desc.clone()],
            0,
            100,
            0,
            0,
            10,
            observed_build_rows.clone(),
        )?
        .unwrap();
        let mut second = RuntimeFilterLocalBuilder::try_create(
            &FunctionContext::default(),
            vec![desc],
            0,
            100,
            0,
            0,
            10,
            observed_build_rows,
        )?
        .unwrap();
        let block =
            DataBlock::new_from_columns(vec![StringType::from_data(vec!["a", "b", "c", "d", "e"])]);

        first.add_block(&block)?;
        second.add_block(&block)?;

        let first_packet = first.finish(false)?.packets.unwrap().remove(&0).unwrap();
        let second_packet = second.finish(false)?.packets.unwrap().remove(&0).unwrap();
        assert!(first_packet.bloom.is_some());
        assert!(second_packet.bloom.is_none());
        Ok(())
    }

    /// A filter with a build-row limit whose key is `CAST(String AS Int64)`: evaluating it on
    /// a non-numeric string fails, which lets the tests observe whether the key was evaluated.
    fn limited_desc(limit: u64) -> RuntimeFilterDesc {
        let column = Expr::ColumnRef(ColumnRef {
            span: None,
            id: 0,
            data_type: DataType::String,
            display_name: "build_key".to_string(),
        });
        let int64 = DataType::Number(databend_common_expression::types::NumberDataType::Int64);
        let build_key = databend_common_expression::type_check::check_cast(
            None,
            false,
            column,
            &int64,
            &BUILTIN_FUNCTIONS,
        )
        .unwrap();
        RuntimeFilterDesc {
            id: 0,
            build_key,
            probe_targets: vec![],
            build_table_rows: Some(1_000_000),
            probe_table_rows: None,
            enable_bloom_runtime_filter: true,
            enable_inlist_runtime_filter: true,
            enable_min_max_runtime_filter: true,
            spatial_mode: None,
            build_rows_limit: Some(limit),
        }
    }

    fn limited_builder(
        desc: RuntimeFilterDesc,
        observed_build_rows: Arc<AtomicUsize>,
    ) -> Result<RuntimeFilterLocalBuilder> {
        Ok(RuntimeFilterLocalBuilder::try_create(
            &FunctionContext::default(),
            vec![desc],
            100,
            100,
            100,
            0,
            10,
            observed_build_rows,
        )?
        .unwrap())
    }

    fn string_block(values: Vec<&str>) -> DataBlock {
        DataBlock::new_from_columns(vec![StringType::from_data(values)])
    }

    #[test]
    fn test_limited_filter_collects_up_to_the_limit() -> Result<()> {
        let mut builder = limited_builder(limited_desc(4), Arc::new(AtomicUsize::new(0)))?;
        builder.add_block(&string_block(vec!["1", "2"]))?;
        builder.add_block(&string_block(vec!["3", "4"]))?;

        let packet = builder.finish(false)?.packets.unwrap().remove(&0).unwrap();
        assert!(packet.min_max.is_some());
        assert_eq!(packet.inlist.unwrap().len(), 4);
        assert_eq!(packet.bloom.unwrap().len(), 4);
        Ok(())
    }

    #[test]
    fn test_limited_filter_is_abandoned_past_the_limit() -> Result<()> {
        let mut builder = limited_builder(limited_desc(3), Arc::new(AtomicUsize::new(0)))?;
        builder.add_block(&string_block(vec!["1", "2"]))?;
        // This block crosses the limit. Its key must not be evaluated any more: evaluating it
        // would fail on the non-numeric value.
        builder.add_block(&string_block(vec!["3", "not a number"]))?;
        // The builder stays abandoned and must not start collecting again from an empty state.
        builder.add_block(&string_block(vec!["5"]))?;

        let packet = builder.finish(false)?;
        assert_eq!(packet.build_rows, 5);
        let packet = packet.packets.unwrap().remove(&0).unwrap();
        assert!(packet.min_max.is_none());
        assert!(packet.inlist.is_none());
        assert!(packet.bloom.is_none());
        Ok(())
    }

    /// The limit counts the build rows of all threads. A thread that stopped early must make
    /// the merged filter disappear; merging only the threads that kept collecting would build a
    /// filter from a subset of the build rows and drop matching probe rows.
    #[test]
    fn test_abandoned_thread_drops_the_merged_filter() -> Result<()> {
        let observed_build_rows = Arc::new(AtomicUsize::new(0));
        let mut first = limited_builder(limited_desc(3), observed_build_rows.clone())?;
        let mut second = limited_builder(limited_desc(3), observed_build_rows)?;

        first.add_block(&string_block(vec!["1", "2"]))?;
        second.add_block(&string_block(vec!["100", "200"]))?;

        let first_packet = first.finish(false)?;
        let second_packet = second.finish(false)?;
        assert!(first_packet.packets.as_ref().unwrap()[&0].min_max.is_some());
        assert!(
            second_packet.packets.as_ref().unwrap()[&0]
                .min_max
                .is_none()
        );

        for packets in [vec![first_packet.clone(), second_packet.clone()], vec![
            second_packet,
            first_packet,
        ]] {
            let merged =
                super::super::merge::merge_join_runtime_filter_packets(packets, 100, 100, 100, 0)?;
            assert_eq!(merged.build_rows, 4);
            let merged = merged.packets.unwrap().remove(&0).unwrap();
            assert!(merged.min_max.is_none());
            assert!(merged.inlist.is_none());
            assert!(merged.bloom.is_none());
        }
        Ok(())
    }

    #[test]
    fn test_filter_without_limit_keeps_collecting() -> Result<()> {
        let desc = RuntimeFilterDesc {
            build_rows_limit: None,
            ..limited_desc(0)
        };
        let mut builder = limited_builder(desc, Arc::new(AtomicUsize::new(0)))?;
        builder.add_block(&string_block(vec!["1", "2"]))?;
        builder.add_block(&string_block(vec!["3", "4"]))?;

        let packet = builder.finish(false)?.packets.unwrap().remove(&0).unwrap();
        assert!(packet.min_max.is_some());
        Ok(())
    }
}
