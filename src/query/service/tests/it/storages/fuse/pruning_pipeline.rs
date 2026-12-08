//  Copyright 2021 Datafuse Labs.
//
//  Licensed under the Apache License, Version 2.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.

use std::collections::HashSet;
use std::sync::Arc;

use databend_common_ast::ast::Engine;
use databend_common_base::runtime::GlobalIORuntime;
use databend_common_base::runtime::Runtime;
use databend_common_catalog::plan::DataSourcePlan;
use databend_common_catalog::plan::PartInfoPtr;
use databend_common_catalog::plan::PartInfoType;
use databend_common_catalog::plan::PartStatistics;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::runtime_filter_info::ReplayDecision;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContextRuntimeFilter;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::FromData;
use databend_common_expression::RemoteExpr;
use databend_common_expression::ScalarRef;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::TableSchemaRefExt;
use databend_common_expression::types::ArgType;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::NumberScalar;
use databend_common_expression::types::number::Int64Type;
use databend_common_expression::types::number::UInt64Type;
use databend_common_meta_app::schema::CreateOption;
use databend_common_pipeline::core::Pipeline;
use databend_common_sql::BloomIndexColumns;
use databend_common_sql::executor::table_read_plan::ToReadDataSourcePlan;
use databend_common_sql::parse_to_filters;
use databend_common_sql::plans::CreateTablePlan;
use databend_common_storages_fuse::FuseBlockPartInfo;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::pruning::FusePruner;
use databend_common_storages_fuse::pruning::create_segment_location_vector;
use databend_query::interpreters::CreateTableInterpreter;
use databend_query::interpreters::Interpreter;
use databend_query::pipelines::executor::ExecutorSettings;
use databend_query::pipelines::executor::QueryPipelineExecutor;
use databend_query::sessions::QueryContext;
use databend_query::sessions::TableContext;
use databend_query::sessions::TableContextPartitionStats;
use databend_query::sessions::TableContextSettings;
use databend_query::sessions::TableContextTableAccess;
use databend_query::storages::fuse::FUSE_OPT_KEY_BLOCK_PER_SEGMENT;
use databend_query::storages::fuse::FUSE_OPT_KEY_ROW_PER_BLOCK;
use databend_query::storages::fuse::io::MetaReaders;
use databend_query::test_kits::*;
use databend_storages_common_cache::LoadParams;
use databend_storages_common_table_meta::meta::TableSnapshot;
use databend_storages_common_table_meta::meta::Versioned;
use databend_storages_common_table_meta::table::OPT_KEY_DATABASE_ID;
use databend_storages_common_table_meta::table::OPT_KEY_SNAPSHOT_LOCATION;
use futures::TryStreamExt;
use opendal::Operator;

async fn apply_snapshot_pruning(
    table_snapshot: Arc<TableSnapshot>,
    schema: TableSchemaRef,
    push_down: &Option<PushDownInfo>,
    ctx: Arc<QueryContext>,
    op: Operator,
    bloom_index_cols: BloomIndexColumns,
    fuse_table: &FuseTable,
    cache_key: Option<String>,
) -> Result<Vec<PartInfoPtr>> {
    let ctx: Arc<dyn TableContext> = ctx;
    let segment_locs = table_snapshot.segments.clone();
    let segment_locs = create_segment_location_vector(segment_locs, None);
    let fuse_pruner = Arc::new(FusePruner::create(
        &ctx,
        op,
        schema,
        push_down,
        bloom_index_cols,
        vec![],
        HashSet::new(),
        None,
    )?);

    let mut prune_pipeline = Pipeline::create();
    let (segment_tx, segment_rx) = async_channel::bounded(8);
    let (res_tx, res_rx) = async_channel::unbounded();
    fuse_table.prune_segments_with_pipeline(
        fuse_pruner.clone(),
        &mut prune_pipeline,
        ctx.clone(),
        0,
        segment_rx,
        res_tx,
        cache_key,
        segment_locs.len(),
        0,
    )?;
    prune_pipeline.set_max_threads(1);
    prune_pipeline.set_on_init(move || {
        // We cannot use the runtime associated with the query to avoid increasing its lifetime.
        GlobalIORuntime::instance().spawn(async move {
            // avoid block global io runtime
            let runtime = Runtime::with_worker_threads(2, None)?;
            let join_handler = runtime.spawn(async move {
                for segment in segment_locs {
                    let _ = segment_tx.send(segment).await;
                }
                Ok::<_, ErrorCode>(())
            });
            join_handler
                .await
                .unwrap()
                .expect("Join error while in prune pipeline");
            Ok::<_, ErrorCode>(())
        });
        Ok(())
    });

    let settings = ExecutorSettings {
        query_id: Arc::new("".to_string()),
        max_execute_time_in_seconds: Default::default(),
        enable_queries_executor: false,
        max_threads: 8,
        executor_node_id: "".to_string(),
        perf_event_groups: vec![],
    };
    let executor = QueryPipelineExecutor::create(prune_pipeline, settings)?;

    executor.execute()?;
    let mut got = Vec::new();

    while let Ok(Ok(segment)) = res_rx.recv().await {
        got.push(segment);
    }

    Ok(got)
}

/// Creates `test_tbl_name` with columns `a`, `b` and appends `num_blocks`
/// blocks of `row_per_block` rows, one block per segment. Column `a` is
/// always 1; column `b` equals the block index.
async fn create_test_table(
    fixture: &TestFixture,
    ctx: Arc<QueryContext>,
    test_tbl_name: &str,
    num_blocks: usize,
    row_per_block: usize,
) -> Result<Arc<dyn Table>> {
    let test_schema = TableSchemaRefExt::create(vec![
        TableField::new("a", TableDataType::Number(NumberDataType::UInt64)),
        TableField::new("b", TableDataType::Number(NumberDataType::UInt64)),
    ]);

    let num_blocks_opt = row_per_block.to_string();

    // create test table
    let create_table_plan = CreateTablePlan {
        catalog: "default".to_owned(),
        create_option: CreateOption::Create,
        tenant: fixture.default_tenant(),
        database: fixture.default_db_name(),
        table: test_tbl_name.to_string(),
        schema: test_schema.clone(),
        engine: Engine::Fuse,
        engine_options: Default::default(),
        storage_params: None,
        options: [
            (FUSE_OPT_KEY_ROW_PER_BLOCK.to_owned(), num_blocks_opt),
            (FUSE_OPT_KEY_BLOCK_PER_SEGMENT.to_owned(), "1".to_owned()),
            (OPT_KEY_DATABASE_ID.to_owned(), "1".to_owned()),
        ]
        .into(),
        field_comments: vec![],
        field_stats_truncate_len: vec![],
        as_select: None,
        cluster_key: None,
        table_indexes: None,
        table_constraints: None,
        attached_columns: None,
        table_partition: None,
        table_properties: None,
    };

    let interpreter = CreateTableInterpreter::try_create(ctx.clone(), create_table_plan)?;
    let _ = interpreter.execute(ctx.clone()).await?;

    // get table
    let catalog = ctx.get_catalog("default").await?;
    let table = catalog
        .get_table(
            &fixture.default_tenant(),
            fixture.default_db_name().as_str(),
            test_tbl_name,
        )
        .await?;

    let gen_col =
        |value, rows| UInt64Type::from_data(std::iter::repeat_n(value, rows).collect::<Vec<u64>>());

    // prepare test blocks
    // - there will be `num_blocks` blocks, for each block, it comprises of `row_per_block` rows,
    //    in our case, there will be 10 blocks, and 10 rows for each block
    let blocks = (0..num_blocks)
        .map(|idx| {
            DataBlock::new_from_columns(vec![
                // value of column a always equals  1
                gen_col(1, row_per_block),
                // for column b
                // - for all block `B` in blocks, whose index is `i`
                // - for all row in `B`, value of column b  equals `i`
                gen_col(idx as u64, row_per_block),
            ])
        })
        .collect::<Vec<_>>();

    fixture
        .append_commit_blocks(table.clone(), blocks, false, true)
        .await?;

    // get the latest tbl
    catalog
        .get_table(
            &fixture.default_tenant(),
            fixture.default_db_name().as_str(),
            test_tbl_name,
        )
        .await
}

#[tokio::test(flavor = "multi_thread")]
async fn test_snapshot_pruner() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;

    fixture.create_default_database().await?;

    let num_blocks = 10;
    let row_per_block = 10;
    let table = create_test_table(
        &fixture,
        ctx.clone(),
        "test_index_helper",
        num_blocks,
        row_per_block,
    )
    .await?;

    let fuse_table = FuseTable::try_from_table(table.as_ref())?;

    let snapshot_loc = table
        .get_table_info()
        .options()
        .get(OPT_KEY_SNAPSHOT_LOCATION)
        .unwrap();

    let reader = MetaReaders::table_snapshot_reader(fuse_table.get_operator());

    let load_params = LoadParams {
        location: snapshot_loc.clone(),
        len_hint: None,
        ver: TableSnapshot::VERSION,
        put_cache: false,
    };

    let snapshot = reader.read(&load_params).await?;

    // nothing is pruned
    let e1 = PushDownInfo {
        filters: Some(parse_to_filters(ctx.clone(), table.clone(), "a > 3")?),
        ..Default::default()
    };

    // some blocks pruned
    let mut e2 = PushDownInfo::default();
    let max_val_of_b = 6u64;

    e2.filters = Some(parse_to_filters(
        ctx.clone(),
        table.clone(),
        "a > 0 and b > 6",
    )?);
    let b2 = num_blocks - max_val_of_b as usize - 1;

    // Sort asc Limit: TopN-pruner.
    let e3 = PushDownInfo {
        order_by: vec![(
            RemoteExpr::ColumnRef {
                span: None,
                id: "b".to_string(),
                data_type: Int64Type::data_type(),
                display_name: "b".to_string(),
            },
            true,
            false,
        )],
        limit: Some(3),
        ..Default::default()
    };

    // Sort desc Limit: TopN-pruner.
    let e4 = PushDownInfo {
        order_by: vec![(
            RemoteExpr::ColumnRef {
                span: None,
                id: "b".to_string(),
                data_type: Int64Type::data_type(),
                display_name: "b".to_string(),
            },
            false,
            false,
        )],
        limit: Some(4),
        ..Default::default()
    };

    // Limit push-down, Limit-pruner.
    let e5 = PushDownInfo {
        order_by: vec![],
        limit: Some(11),
        ..Default::default()
    };

    let extras = vec![
        (None, num_blocks, num_blocks * row_per_block),
        (Some(e1), 0, 0),
        (Some(e2), b2, b2 * row_per_block),
        // TopN asc limit stops after the first block satisfies the limit.
        (Some(e3), 1, row_per_block),
        // Desc variant follows the same rule.
        (Some(e4), 1, row_per_block),
        (Some(e5), 2, 2 * row_per_block),
    ];

    let stats_res = vec![
        (10, 10, 10, 10),
        (10, 0, 0, 0),
        (10, 3, 3, 3),
        // TopN pruning stops after block one, but the range-pruning counters stay at 10
        // because TopN applies after the range statistics reducer.
        (10, 10, 10, 10),
        (10, 10, 10, 10),
        (10, 10, 10, 2),
    ];

    for (id, (extra, expected_blocks, expected_rows)) in extras.into_iter().enumerate() {
        let cache_key = Some(format!("test_block_pruner_{}", id));
        let parts = apply_snapshot_pruning(
            snapshot.clone(),
            table.get_table_info().schema(),
            &extra,
            ctx.clone(),
            fuse_table.get_operator(),
            fuse_table.bloom_index_cols(),
            fuse_table,
            cache_key.clone(),
        )
        .await?;
        let rows = parts
            .iter()
            .map(|b| {
                b.as_any()
                    .downcast_ref::<FuseBlockPartInfo>()
                    .unwrap()
                    .nums_rows
            })
            .sum::<usize>();

        assert_eq!(expected_rows, rows);
        assert_eq!(expected_blocks, parts.len());

        let (stats, partitions) = FuseTable::check_prune_cache(&cache_key).unwrap();
        check_stats(stats, &stats_res, id)?;
        assert_eq!(expected_blocks, partitions.partitions.len());
    }

    Ok(())
}

/// Lazy (distributed) pruning runs the prune pipeline inside the query
/// executor. It must produce the same partitions as plan-time pruning, and its
/// parallelism is bounded by the number of segments to prune, not by
/// `max_threads` / `max_storage_io_requests`.
#[tokio::test(flavor = "multi_thread")]
async fn test_lazy_prune_pipeline_over_segments() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;
    fixture.create_default_database().await?;

    let settings = ctx.get_settings();
    settings.set_max_threads(8)?;
    settings.set_max_storage_io_requests(8)?;
    // Both plans below prune the same segments with the same filter; disable
    // the prune cache so the second one does not just replay the first.
    settings.set_setting("enable_prune_cache".to_string(), "0".to_string())?;

    // 3 segments with a single block each: strictly fewer than `max_threads`.
    let num_blocks = 3;
    let row_per_block = 10;
    let table = create_test_table(
        &fixture,
        ctx.clone(),
        "test_lazy_prune_pipeline",
        num_blocks,
        row_per_block,
    )
    .await?;
    let fuse_table = FuseTable::try_from_table(table.as_ref())?;

    // prunes the block whose `b` is 0
    let push_downs = Some(PushDownInfo {
        filters: Some(parse_to_filters(ctx.clone(), table.clone(), "b > 0")?),
        ..Default::default()
    });

    // Lazy plan: the partitions are the segments, pruned at execution time.
    settings.set_setting("enable_distributed_pruning".to_string(), "1".to_string())?;
    let lazy_plan = table
        .read_plan(ctx.clone(), push_downs.clone(), None, false, false)
        .await?;
    assert!(matches!(
        lazy_plan.parts.partitions_type(),
        PartInfoType::LazyLevel
    ));
    assert_eq!(lazy_plan.parts.len(), num_blocks);

    let mut source_pipeline = Pipeline::create();
    let prune_pipeline = table
        .build_prune_pipeline(ctx.clone(), &lazy_plan, &mut source_pipeline, 0)?
        .expect("lazy partitions must build a prune pipeline");
    assert!(
        prune_pipeline.get_max_threads() <= num_blocks,
        "prune pipeline width {} must not exceed the {} segments to prune",
        prune_pipeline.get_max_threads(),
        num_blocks
    );

    let rx = fuse_table.pruned_result_receiver.lock().clone().unwrap();
    let executor =
        QueryPipelineExecutor::create(prune_pipeline, ExecutorSettings::try_create(ctx.clone())?)?;
    executor.execute()?;
    let mut lazy_parts = Vec::new();
    while let Ok(Ok(part)) = rx.recv().await {
        lazy_parts.push(part);
    }

    // Plan-time pruning of the same table with the same filter.
    settings.set_setting("enable_distributed_pruning".to_string(), "0".to_string())?;
    let eager_plan = table
        .read_plan(ctx.clone(), push_downs, None, false, false)
        .await?;
    assert!(matches!(
        eager_plan.parts.partitions_type(),
        PartInfoType::BlockLevel
    ));

    let block_locations = |parts: &[PartInfoPtr]| {
        let mut locations = parts
            .iter()
            .map(|part| FuseBlockPartInfo::from_part(part).unwrap().location.clone())
            .collect::<Vec<_>>();
        locations.sort();
        locations
    };
    assert_eq!(lazy_parts.len(), num_blocks - 1);
    assert_eq!(
        block_locations(&lazy_parts),
        block_locations(&eager_plan.parts.partitions)
    );

    Ok(())
}

fn check_stats(
    stats: PartStatistics,
    stats_res: &[(usize, usize, usize, usize)],
    id: usize,
) -> Result<()> {
    let (segments_before, segment_after, block_before, block_after) = stats_res[id];
    let prune_stats = stats.pruning_stats;
    assert_eq!(prune_stats.segments_range_pruning_before, segments_before);
    assert_eq!(prune_stats.segments_range_pruning_after, segment_after);
    assert_eq!(prune_stats.blocks_range_pruning_before, block_before);
    assert_eq!(prune_stats.blocks_range_pruning_after, block_after);
    Ok(())
}

/// Runs the lazy prune pipeline of `plan` for `scan_id` and returns the parts
/// it produced, in order.
async fn run_lazy_prune_pipeline(
    ctx: Arc<QueryContext>,
    table: &Arc<dyn Table>,
    plan: &databend_common_catalog::plan::DataSourcePlan,
) -> Result<Vec<PartInfoPtr>> {
    let fuse_table = FuseTable::try_from_table(table.as_ref())?;
    let mut source_pipeline = Pipeline::create();
    let prune_pipeline = table
        .build_prune_pipeline(ctx.clone(), plan, &mut source_pipeline, 0)?
        .expect("lazy partitions must build a prune pipeline");
    let rx = fuse_table.pruned_result_receiver.lock().clone().unwrap();
    let executor =
        QueryPipelineExecutor::create(prune_pipeline, ExecutorSettings::try_create(ctx.clone())?)?;
    executor.execute()?;
    let mut parts = Vec::new();
    while let Ok(Ok(part)) = rx.recv().await {
        parts.push(part);
    }
    Ok(parts)
}

fn lazy_prune_cache_key(plan: &databend_common_catalog::plan::DataSourcePlan) -> Option<String> {
    use databend_common_storages_fuse::FuseLazyPartInfo;
    use databend_common_storages_fuse::SegmentLocation;
    use sha2::Digest;
    use sha2::Sha256;

    let snapshot = plan.statistics.snapshot.clone();
    let segments = plan
        .parts
        .partitions
        .iter()
        .map(|part| {
            let lazy = part.as_any().downcast_ref::<FuseLazyPartInfo>().unwrap();
            SegmentLocation {
                segment_idx: lazy.segment_index,
                location: lazy.segment_location.clone(),
                snapshot_loc: snapshot.clone(),
            }
        })
        .collect::<Vec<_>>();
    plan.push_downs
        .as_ref()
        .filter(|p| p.is_deterministic)
        .map(|push_downs| {
            format!(
                "{:x}",
                Sha256::digest(format!("{:?}_{:?}", segments, push_downs))
            )
        })
}

/// A runtime `LIMIT` scan filter that never fires must not disable the prune
/// result cache: `SELECT ... WHERE <selective> LIMIT n` should replay the
/// cached pruning result on re-execution exactly like the query without
/// `LIMIT`. When the limit does fire and cuts pruning short, the partial
/// result must not be cached.
#[tokio::test(flavor = "multi_thread")]
async fn test_lazy_prune_cache_with_runtime_limit_filter() -> anyhow::Result<()> {
    use databend_common_catalog::runtime_filter_info::RuntimeLimitFilter;

    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;
    fixture.create_default_database().await?;

    let settings = ctx.get_settings();
    settings.set_max_threads(8)?;
    settings.set_max_storage_io_requests(8)?;
    settings.set_setting("enable_prune_cache".to_string(), "1".to_string())?;
    settings.set_setting("enable_distributed_pruning".to_string(), "1".to_string())?;

    let num_blocks = 4;
    let row_per_block = 10;
    let table = create_test_table(
        &fixture,
        ctx.clone(),
        "test_lazy_prune_cache_runtime_limit",
        num_blocks,
        row_per_block,
    )
    .await?;

    // `b = 2` keeps exactly one block; `is_deterministic` makes the result cacheable.
    let push_downs = Some(PushDownInfo {
        filters: Some(parse_to_filters(ctx.clone(), table.clone(), "b = 2")?),
        limit: Some(100),
        is_deterministic: true,
        ..Default::default()
    });
    let plan = table
        .read_plan(ctx.clone(), push_downs, None, false, false)
        .await?;
    assert!(matches!(
        plan.parts.partitions_type(),
        PartInfoType::LazyLevel
    ));
    let cache_key = lazy_prune_cache_key(&plan).expect("deterministic push downs");
    assert!(FuseTable::check_prune_cache(&Some(cache_key.clone())).is_none());

    // Case 1: a registered, never-fired LIMIT filter (the limit is far above
    // the rows that survive pruning). The result is complete and must be cached.
    let limit_filter = Arc::new(RuntimeLimitFilter::new());
    ctx.register_runtime_scan_filter(plan.scan_id, limit_filter);
    let parts = run_lazy_prune_pipeline(ctx.clone(), &table, &plan).await?;
    assert_eq!(parts.len(), 1);
    let (stats, cached) = FuseTable::check_prune_cache(&Some(cache_key.clone()))
        .expect("complete pruning result under an idle LIMIT filter must be cached");
    assert_eq!(cached.partitions.len(), 1);
    assert_eq!(stats.partitions_scanned, 1);
    assert_eq!(
        FuseBlockPartInfo::from_part(&cached.partitions[0])?.location,
        FuseBlockPartInfo::from_part(&parts[0])?.location
    );

    // Case 2: a LIMIT filter that has already fired: pruning stops early, the
    // result is partial and must not overwrite the cache.
    let ctx2 = fixture.new_query_ctx().await?;
    ctx2.get_settings()
        .set_setting("enable_prune_cache".to_string(), "1".to_string())?;
    let push_downs = Some(PushDownInfo {
        filters: Some(parse_to_filters(ctx2.clone(), table.clone(), "b >= 0")?),
        limit: Some(1),
        is_deterministic: true,
        ..Default::default()
    });
    let plan2 = table
        .read_plan(ctx2.clone(), push_downs, None, false, false)
        .await?;
    let cache_key2 = lazy_prune_cache_key(&plan2).expect("deterministic push downs");
    assert!(FuseTable::check_prune_cache(&Some(cache_key2.clone())).is_none());
    let fired = Arc::new(RuntimeLimitFilter::new());
    fired.finish();
    ctx2.register_runtime_scan_filter(plan2.scan_id, fired);
    let parts = run_lazy_prune_pipeline(ctx2.clone(), &table, &plan2).await?;
    assert!(parts.is_empty(), "a fired LIMIT filter drops every block");
    assert!(
        FuseTable::check_prune_cache(&Some(cache_key2.clone())).is_none(),
        "a pruning result cut short by a runtime LIMIT filter must not be cached"
    );

    // Case 3: stop after consuming a real candidate, not before the first one.
    // A single channel slot guarantees pruning cannot finish all four parts first.
    let cold = fixture.new_query_ctx().await?;
    let settings = cold.get_session_settings();
    settings.set_max_threads(1)?;
    settings.set_max_storage_io_requests(1)?;
    let first = stop_after_first_partition(cold, &table, &plan2).await?;
    let fuse = FuseTable::try_from_table(table.as_ref())?;
    let make_pipeline = |ctx: Arc<QueryContext>| -> Result<_> {
        let pipeline = table
            .build_prune_pipeline(ctx.clone(), &plan2, &mut Pipeline::create(), 0)?
            .expect("an incomplete result must not bypass pruning");
        let rx = fuse.pruned_result_receiver.lock().take().unwrap();
        let executor = QueryPipelineExecutor::create(pipeline, ExecutorSettings::try_create(ctx)?)?;
        Ok((rx, executor))
    };
    assert!(FuseTable::check_prune_cache(&Some(cache_key2.clone())).is_none());

    // The replay can satisfy LIMIT without a single fresh partition. This is
    // still incomplete, even if no sink ever observes another candidate.
    let replay = fixture.new_query_ctx().await?;
    let limit = Arc::new(RuntimeLimitFilter::with_partition_replay());
    replay.register_runtime_scan_filter(plan2.scan_id, limit.clone());
    let (rx, executor) = make_pipeline(replay.clone())?;
    let head = limit
        .take_replay_partitions()
        .expect("cold incomplete result");
    assert!(head.partitions.contains(&first));
    limit.resolve_partition_replay(ReplayDecision::Satisfied);
    executor.execute()?;
    assert!(rx.recv().await.is_err());
    assert_eq!(
        replay.get_pruned_partitions_stats()[&0]
            .pruning_stats
            .segments_range_pruning_before,
        0
    );
    assert!(FuseTable::check_prune_cache(&Some(cache_key2.clone())).is_none());

    // Fallback was released but its consumer stopped before any fresh segment
    // could run. NeedRemaining is sticky, so the sources must also consult the
    // live LIMIT, without publishing an empty complete result for this key.
    let stopped = fixture.new_query_ctx().await?;
    let limit = Arc::new(RuntimeLimitFilter::with_partition_replay());
    stopped.register_runtime_scan_filter(plan2.scan_id, limit.clone());
    let (rx, executor) = make_pipeline(stopped.clone())?;
    assert!(limit.take_replay_partitions().is_some());
    limit.resolve_partition_replay(ReplayDecision::NeedRemaining);
    limit.finish();
    executor.execute()?;
    assert!(rx.recv().await.is_err());
    assert_eq!(
        stopped.get_pruned_partitions_stats()[&0]
            .pruning_stats
            .segments_range_pruning_before,
        0
    );
    assert!(FuseTable::check_prune_cache(&Some(cache_key2.clone())).is_none());

    // Now leave the new runtime filter open: all candidates must eventually
    // arrive exactly once, even when the replayed head alone is insufficient.
    let warm = fixture.new_query_ctx().await?;
    settings.set_max_storage_io_requests(num_blocks as u64)?;
    let limit = Arc::new(RuntimeLimitFilter::with_partition_replay());
    warm.register_runtime_scan_filter(plan2.scan_id, limit.clone());
    let (rx, executor) = make_pipeline(warm)?;
    let replayed = limit.take_replay_partitions().unwrap();
    let mut locations = HashSet::new();
    for part in replayed.partitions {
        assert!(locations.insert(FuseBlockPartInfo::from_part(&part)?.location.clone()));
    }
    limit.resolve_partition_replay(ReplayDecision::NeedRemaining);
    executor.execute()?;
    while let Ok(part) = rx.recv().await {
        assert!(locations.insert(FuseBlockPartInfo::from_part(&part?)?.location.clone()));
    }
    assert_eq!(locations.len(), num_blocks);
    let (_, complete) =
        FuseTable::check_prune_cache(&Some(cache_key2)).expect("completed fallback is cacheable");
    assert_eq!(complete.len(), num_blocks);

    Ok(())
}

async fn stop_after_first_partition(
    ctx: Arc<QueryContext>,
    table: &Arc<dyn Table>,
    plan: &DataSourcePlan,
) -> anyhow::Result<PartInfoPtr> {
    use databend_common_catalog::runtime_filter_info::RuntimeLimitFilter;

    let limit = Arc::new(RuntimeLimitFilter::with_partition_replay());
    ctx.register_runtime_scan_filter(plan.scan_id, limit.clone());
    let pipeline = table
        .build_prune_pipeline(ctx.clone(), plan, &mut Pipeline::create(), 0)?
        .unwrap();
    let rx = FuseTable::try_from_table(table.as_ref())?
        .pruned_result_receiver
        .lock()
        .take()
        .unwrap();
    assert_eq!(rx.capacity(), Some(1));
    let consumer = tokio::spawn(async move {
        let first = rx.recv().await;
        limit.finish();
        rx.close();
        first
    });
    QueryPipelineExecutor::create(pipeline, ExecutorSettings::try_create(ctx)?)?.execute()?;
    Ok(consumer.await???)
}

async fn run_limit_query(ctx: Arc<QueryContext>, sql: &str) -> anyhow::Result<Vec<DataBlock>> {
    Ok(
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            execute_query(ctx, sql).await?.try_collect().await
        })
        .await??,
    )
}

async fn sql_scan(ctx: Arc<QueryContext>, sql: &str) -> anyhow::Result<DataSourcePlan> {
    use databend_common_sql::Planner;
    use databend_common_sql::plans::Plan;
    use databend_query::physical_plans::PhysicalPlanBuilder;

    let (
        Plan::Query {
            metadata,
            bind_context,
            s_expr,
            ..
        },
        _,
    ) = Planner::new(ctx.clone()).plan_sql(sql).await?
    else {
        panic!("expected SELECT")
    };
    let plan = PhysicalPlanBuilder::new(metadata, ctx, false)
        .build(&s_expr, bind_context.column_set())
        .await?;
    let mut scans = Vec::new();
    plan.get_all_data_source(&mut scans);
    assert_eq!(scans.len(), 1);
    Ok(*scans.pop().unwrap().1)
}

#[tokio::test(flavor = "multi_thread")]
async fn test_limit_replay_excludes_offset_and_unfiltered_scan() -> anyhow::Result<()> {
    use databend_storages_common_cache::CacheAccessor;
    use databend_storages_common_cache::CacheManager;

    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    let ctx = fixture.new_query_ctx().await?;
    let settings = ctx.get_session_settings();
    settings.set_max_threads(1)?;
    settings.set_max_storage_io_requests(1)?;
    settings.set_setting("enable_query_result_cache".into(), "0".into())?;
    create_test_table(&fixture, ctx, "excluded_replay", 64, 10).await?;
    let table = format!("{}.excluded_replay", fixture.default_db_name());
    let cache = CacheManager::instance()
        .get_prune_partitions_cache()
        .unwrap();
    for suffix in ["where b % 2 = 0 limit 7 offset 1", "limit 7"] {
        let sql = format!("select * from {table} {suffix}");
        let scan = sql_scan(fixture.new_query_ctx().await?, &sql).await?;
        let key = lazy_prune_cache_key(&scan).unwrap();
        let hint_key = format!("limit-head:{key}");
        let ctx = fixture.new_query_ctx().await?;
        let blocks = run_limit_query(ctx.clone(), &sql).await?;
        assert_eq!(blocks.iter().map(DataBlock::num_rows).sum::<usize>(), 7);
        assert!(ctx.get_runtime_scan_filters(0).partition_replay().is_none());
        assert!(
            !cache.contains_key(&hint_key),
            "ineligible scan published hint"
        );
        if suffix.contains("offset") {
            // Seed with an actual hint from the same filtered scan, then verify
            // OFFSET neither consumes it nor replaces it on early completion.
            run_limit_query(
                fixture.new_query_ctx().await?,
                &sql.replace("limit 7 offset 1", "limit 8"),
            )
            .await?;
            let before = cache
                .get(&hint_key)
                .expect("compatible scan published hint");
            let ctx = fixture.new_query_ctx().await?;
            assert_eq!(
                run_limit_query(ctx.clone(), &sql)
                    .await?
                    .iter()
                    .map(DataBlock::num_rows)
                    .sum::<usize>(),
                7
            );
            assert!(ctx.get_runtime_scan_filters(0).partition_replay().is_none());
            assert!(Arc::ptr_eq(&before, &cache.get(&hint_key).unwrap()));
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_final_row_blocks_replay() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    let ctx = fixture.new_query_ctx().await?;
    let settings = ctx.get_session_settings();
    settings.set_max_threads(1)?;
    settings.set_max_storage_io_requests(1)?;
    settings.set_setting("enable_query_result_cache".into(), "0".into())?;
    settings.set_setting("lazy_read_threshold".into(), "400".into())?;
    create_test_table(&fixture, ctx, "winner_replay", 64, 10).await?;
    let table = format!("{}.winner_replay", fixture.default_db_name());
    // All 320 matches come from exactly 32 blocks, above the former 128-row gate.
    let sql = format!("select * from {table} where b % 2 = 0 limit 320");
    // No remote servers listen on these addresses: the distributed plan must
    // use the coordinator-local scan on a hit, not open an exchange.
    let cluster = ClusterDescriptor::new()
        .with_node_info("local", "127.0.0.1:1", "cluster", "warehouse")
        .with_node_info("remote", "127.0.0.1:2", "cluster", "warehouse")
        .with_local_id("local");
    for (budget, warm, distributed) in [
        (31, false, false),
        (32, false, false), // the over-budget execution did not publish
        (32, true, false),
        (31, false, false), // do not replay the old 32-block descriptor list
        (0, false, false),
        (32, true, true),
    ] {
        settings.set_setting(
            "filtered_limit_replay_max_blocks".into(),
            budget.to_string(),
        )?;
        let ctx = if distributed {
            fixture.new_query_ctx_with_cluster(cluster.clone()).await?
        } else {
            fixture.new_query_ctx().await?
        };
        if distributed {
            // Test a coordinator RowFetch, not the separate repartitioned RowFetch plan
            // that the planner selects when LIMIT exceeds four local I/O waves.
            settings.set_max_threads(80)?;
        }
        let result = DataBlock::concat(&run_limit_query(ctx.clone(), &sql).await?)?;
        assert_eq!(result.num_rows(), 320);
        for row in 0..result.num_rows() {
            assert!(
                matches!(result.columns()[1].index(row), Some(ScalarRef::Number(NumberScalar::UInt64(v))) if v % 2 == 0)
            );
        }
        let filters = ctx.get_runtime_scan_filters(0);
        let replay = filters.partition_replay().expect("filtered LIMIT");
        assert_eq!(replay.preferred_parts.is_some(), warm);
        if warm {
            assert_eq!(replay.candidate_count(), 32);
            assert_eq!(replay.decision(), ReplayDecision::Satisfied);
            assert_eq!(
                ctx.get_pruned_partitions_stats()
                    .values()
                    .next()
                    .unwrap()
                    .pruning_stats
                    .segments_range_pruning_before,
                0
            );
        }
    }
    fixture
        .execute_command(&format!("insert into {table} values (1, 64)"))
        .await?;
    let ctx = fixture.new_query_ctx().await?;
    run_limit_query(ctx.clone(), &sql).await?;
    assert!(
        ctx.get_runtime_scan_filters(0)
            .partition_replay()
            .unwrap()
            .preferred_parts
            .is_none(),
        "snapshot changes must miss"
    );
    Ok(())
}

/// Non-lazy SELECT: the projected column is also the filter column. The
/// original plan never had a RowFetch to tell the coordinator which rows won.
#[tokio::test(flavor = "multi_thread")]
async fn test_plain_scan_final_blocks_replay() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    let ctx = fixture.new_query_ctx().await?;
    let settings = ctx.get_session_settings();
    settings.set_max_threads(2)?;
    settings.set_setting("enable_query_result_cache".into(), "0".into())?;
    settings.set_setting("lazy_read_threshold".into(), "0".into())?;
    create_test_table(&fixture, ctx, "plain_winners", 48, 10).await?;
    let table = format!("{}.plain_winners", fixture.default_db_name());
    // Exactly 24 matching blocks. LIMIT 240 should replay despite the old 200-row gate.
    let sql = format!("select b from {table} where a = 1 and b % 2 = 0 limit 240");
    let cluster = ClusterDescriptor::new()
        .with_node_info("local", "127.0.0.1:1", "cluster", "warehouse")
        .with_node_info("remote", "127.0.0.1:2", "cluster", "warehouse")
        .with_local_id("local");
    for (query, budget, warm, distributed) in [
        (sql.clone(), 0, false, false),
        (sql.clone(), 23, false, false),
        (sql.clone(), 24, false, false), // neither previous run published
        (sql.clone(), 23, false, false), // reject cached prefixes before resolution
        (sql.clone(), 24, true, true),
        (sql.clone(), 23, false, false), // reject the resolved descriptor list too
        (sql.clone(), 0, false, false),
        (sql.clone(), 24, true, false),
        (sql.replace("b % 2 = 0", "b = 0"), 24, false, false),
        (sql.replace("b % 2 = 0", "b = 0"), 24, false, false),
    ] {
        settings.set_setting(
            "filtered_limit_replay_max_blocks".into(),
            budget.to_string(),
        )?;
        let ctx = if distributed {
            fixture.new_query_ctx_with_cluster(cluster.clone()).await?
        } else {
            fixture.new_query_ctx().await?
        };
        let result = DataBlock::concat(&run_limit_query(ctx.clone(), &query).await?)?;
        assert_eq!(result.num_columns(), 1, "private row id escaped");
        let few = query.contains("and b = 0");
        assert_eq!(result.num_rows(), if few { 10 } else { 240 });
        let mut counts = [0; 48];
        for i in 0..result.num_rows() {
            let Some(ScalarRef::Number(NumberScalar::UInt64(v))) = result.columns()[0].index(i)
            else {
                panic!("expected UInt64")
            };
            assert!(v % 2 == 0 && (!few || v == 0));
            counts[v as usize] += 1;
        }
        assert!(counts.iter().all(|&c| c <= 10));
        let filters = ctx.get_runtime_scan_filters(0);
        let replay = filters.partition_replay().expect("eligible filter");
        assert_eq!(replay.preferred_parts.is_some(), warm, "{query}");
        if warm {
            assert_eq!(replay.decision(), ReplayDecision::Satisfied);
            assert_eq!(replay.candidate_count(), 24);
        }
    }
    fixture
        .execute_command(&format!("insert into {table} values (1, 48)"))
        .await?;
    let ctx = fixture.new_query_ctx().await?;
    run_limit_query(ctx.clone(), &sql).await?;
    assert!(
        ctx.get_runtime_scan_filters(0)
            .partition_replay()
            .unwrap()
            .preferred_parts
            .is_none()
    );
    Ok(())
}

/// Exercise the physical replay scan and its real downstream predicates, not
/// just the prune pipeline's stop/resume signal.
#[tokio::test(flavor = "multi_thread")]
async fn test_limit_replay_skips_segment_pruning() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;
    fixture.create_default_database().await?;
    let settings = ctx.get_session_settings();
    settings.set_max_threads(1)?;
    settings.set_max_storage_io_requests(1)?;
    settings.set_setting("enable_query_result_cache".into(), "0".into())?;
    let table = create_test_table(&fixture, ctx, "limit_replay", 64, 10).await?;
    let sql = format!(
        "select * from {}.limit_replay where b % 2 = 0 limit 7",
        fixture.default_db_name()
    );
    for warm in [false, true] {
        // Seed under backpressure; exercise several waiting segment sources
        // and sinks in both the replay-only and fallback executions.
        if warm {
            settings.set_max_threads(4)?;
            settings.set_max_storage_io_requests(4)?;
        }
        let ctx = fixture.new_query_ctx().await?;
        let blocks = run_limit_query(ctx.clone(), &sql).await?;
        let filters = ctx.get_runtime_scan_filters(0);
        let replay = filters.partition_replay().expect("eligible scan");
        assert_eq!(replay.dispatched() != 0, warm);
        if warm {
            assert_eq!(replay.decision(), ReplayDecision::Satisfied);
            assert!(replay.dispatched() <= replay.candidate_count());
            assert_eq!(
                ctx.get_pruned_partitions_stats()
                    .values()
                    .next()
                    .unwrap()
                    .partitions_scanned,
                replay.dispatched()
            );
        }
        assert_eq!(blocks.iter().map(DataBlock::num_rows).sum::<usize>(), 7);
        let stats = ctx.get_pruned_partitions_stats();
        assert_eq!(stats.len(), 1);
        let segments = stats
            .values()
            .next()
            .unwrap()
            .pruning_stats
            .segments_range_pruning_before;
        assert_eq!(
            segments == 0,
            warm,
            "unexpected segment pruning: {segments}"
        );
    }

    // LIMIT is part of these scan pushdowns; the LIMIT 7 hint is NOT a hit
    // for LIMIT 1000. Cut the latter's own pruning short at a real partition
    // to exercise the SQL fallback, without weakening cache identity.
    let sql = sql.replace("limit 7", "limit 1000");
    let scan = sql_scan(fixture.new_query_ctx().await?, &sql).await?;
    let cache_key = lazy_prune_cache_key(&scan).unwrap();
    settings.set_max_threads(1)?;
    settings.set_max_storage_io_requests(1)?;
    stop_after_first_partition(fixture.new_query_ctx().await?, &table, &scan).await?;
    settings.set_max_threads(4)?;
    settings.set_max_storage_io_requests(4)?;
    let ctx = fixture.new_query_ctx().await?;
    let blocks = run_limit_query(ctx.clone(), &sql).await?;
    let filters = ctx.get_runtime_scan_filters(0);
    let replay = filters.partition_replay().unwrap();
    assert!(replay.dispatched() > 0);
    assert_eq!(replay.dispatched(), replay.candidate_count());
    assert_eq!(replay.decision(), ReplayDecision::NeedRemaining);
    let stats = ctx.get_pruned_partitions_stats();
    let stats = stats.values().next().unwrap();
    assert!(stats.pruning_stats.segments_range_pruning_before > 0);
    // b % 2 can leave false positives at range-prune time, so compare
    // against the independently cached, complete partition set, not row count.
    let (_, complete) = FuseTable::check_prune_cache(&Some(cache_key)).expect("complete fallback");
    assert_eq!(stats.partitions_scanned, complete.len());
    let result = DataBlock::concat(&blocks)?;
    let mut counts = [0; 64];
    for i in 0..result.num_rows() {
        let Some(ScalarRef::Number(NumberScalar::UInt64(value))) = result.columns()[1].index(i)
        else {
            panic!("expected UInt64");
        };
        counts[value as usize] += 1;
    }
    assert!(
        counts
            .iter()
            .enumerate()
            .all(|(i, &n)| n == if i % 2 == 0 { 10 } else { 0 })
    );
    Ok(())
}
