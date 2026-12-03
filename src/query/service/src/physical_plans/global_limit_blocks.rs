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

use databend_common_catalog::plan::DataSourceInfo;
use databend_common_catalog::query_kind::QueryKind;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_sql::executor::physical_plans::FragmentKind;
use databend_common_storages_fuse::FuseLazyPartInfo;
use databend_common_storages_fuse::FuseSegmentFormat;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::operations::WinningBlockKey;
use databend_common_storages_fuse::segment_format_from_location;
use sha2::Digest;
use sha2::Sha256;

use super::Exchange;
use super::Filter;
use super::Limit;
use super::PhysicalPlan;
use super::PhysicalPlanCast;
use super::RowFetch;
use super::TableScan;

/// Run on the coordinator before fragmenting the SELECT. Only the outer
/// RowFetch sees the global winners, and only a plain filtered scan below
/// the LIMIT can be replayed without moving a semantic operator.
pub(crate) fn prepare_global_limit_blocks(
    ctx: &dyn TableContext,
    plan: &mut PhysicalPlan,
) -> Result<()> {
    let Some(fetch) = RowFetch::from_mut_physical_plan(plan) else {
        return Ok(());
    };
    let Some(limit) = Limit::from_mut_physical_plan(&mut fetch.input) else {
        return Ok(());
    };
    let Some(n @ 1..=WinningBlockKey::MAX_ROWS) = limit.limit else {
        return Ok(());
    };
    let settings = ctx.get_settings();
    if limit.offset != 0
        || fetch.need_wrap_nullable
        || fetch.enable_block_id_repartition
        || matches!(ctx.get_query_kind(), QueryKind::Explain)
        || !settings.get_enable_prune_cache()?
        || !settings.get_enable_prune_pipeline()?
    {
        return Ok(());
    }

    // Accept the local shape and its distributed equivalent. Do not bypass
    // sorting, policy filters, joins, arbitrary nested limits or exchanges.
    let input = if let Some(merge) = Exchange::from_physical_plan(&limit.input) {
        if merge.kind != FragmentKind::Merge || merge.ignore_exchange {
            return Ok(());
        }
        if let Some(local) = Limit::from_physical_plan(&merge.input) {
            if local.offset != 0 || local.limit != Some(n) {
                return Ok(());
            }
            &local.input
        } else {
            &merge.input
        }
    } else {
        &limit.input
    };
    let filter = Filter::from_physical_plan(input);
    if filter.is_some_and(|f| {
        f.predicates.iter().any(|p| {
            !p.as_expr(&BUILTIN_FUNCTIONS)
                .is_deterministic(&BUILTIN_FUNCTIONS)
        })
    }) {
        return Ok(());
    }
    let scan_input = filter.map_or(input, |f| &f.input);
    let Some(scan) = TableScan::from_physical_plan(scan_input) else {
        return Ok(());
    };
    let src = &scan.source;
    let DataSourceInfo::TableSource(table_info) = &src.source_info else {
        return Ok(());
    };
    let Some(p) = &src.push_downs else {
        return Ok(());
    };
    let Some(snapshot) = &src.statistics.snapshot else {
        return Ok(());
    };
    if table_info.engine() != "FUSE"
        || fetch.source.scan_id != src.scan_id
        || !p.is_deterministic
        || p.filters.is_none()
        || !p.order_by.is_empty()
        || p.sample.is_some()
        || p.virtual_column.is_some()
        || p.agg_index.is_some()
        || p.inverted_index.is_some()
        || p.vector_index.is_some()
        || p.change_type.is_some()
        || table_info.meta.row_access_policy.is_some()
        || table_info.meta.row_access_policy_columns_ids.is_some()
        || table_info.meta.column_mask_policy.is_some()
        || !table_info.meta.column_mask_policy_columns_ids.is_empty()
        || src.parts.is_empty()
        || !ctx.selected_segment_locations().list().is_empty()
    {
        return Ok(());
    }
    let tbl = ctx.build_table_from_source_plan(src)?;
    let fuse = FuseTable::try_from_table(tbl.as_ref())?;
    if fuse.is_native()
        || fuse.snapshot_loc().as_ref() != Some(snapshot)
        || !src.parts.partitions.iter().enumerate().all(|(idx, part)| {
            FuseLazyPartInfo::from_part(part).is_ok_and(|s| {
                s.segment_index == idx
                    && segment_format_from_location(&s.segment_location.0) == FuseSegmentFormat::Row
            })
        })
    {
        return Ok(());
    }
    let Ok(user) = ctx.get_current_user() else {
        return Ok(());
    };
    let identity = (
        ctx.get_tenant().tenant_name().to_owned(),
        user.identity(),
        ctx.get_current_role().map(|r| r.name),
        ctx.get_secondary_roles(),
        src.source_info.catalog_name().to_owned(),
        &table_info.ident,
        snapshot,
        n,
        p,
        filter.map(|f| &f.predicates),
        ctx.get_query_text_hash(),
    );
    let Ok(bytes) = serde_json::to_vec(&identity) else {
        return Ok(());
    };
    let key = WinningBlockKey {
        key: format!("limit-winners:{:x}", Sha256::digest(bytes)),
        snapshot: snapshot.clone(),
        limit: n,
    };
    if let Some(parts) = key.lookup() {
        // Keep the full pinned scan as the fallback. All winners belong to
        // this coordinator scan; do not split them among local LIMITs again.
        log::info!(
            "Replaying {} global LIMIT winner blocks on coordinator",
            parts.len()
        );
        limit.input = input.clone();
        limit.winning_parts = Some(parts);
    }
    fetch.winning_key = Some(key);
    Ok(())
}
