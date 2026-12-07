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

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::LazyLock;

use databend_common_catalog::plan::PartStatistics;
use databend_common_catalog::plan::Partitions;
use databend_common_catalog::plan::PartitionsShuffleKind;
use databend_common_catalog::plan::block_idx_in_segment;
use databend_common_catalog::plan::split_prefix;
use databend_common_catalog::table::Table;
use databend_common_exception::Result;
use databend_storages_common_cache::CacheAccessor;
use databend_storages_common_cache::CacheValue;
use databend_storages_common_cache::CachedObject;
use databend_storages_common_cache::InMemoryLruCache;
use databend_storages_common_cache::LoadParams;
use databend_storages_common_table_meta::meta::NUM_BLOCK_ID_BITS;
use futures_util::stream;
use futures_util::stream::StreamExt;
use futures_util::stream::TryStreamExt;

use super::WinningBlockKey;
use super::winning_blocks::winner_part;
use crate::FuseTable;
use crate::io::MetaReaders;

// Unlike RowFetch, the coordinator doesn't have block metadata on a cold scan.
// Keep only the final prefixes (at most 200 KiB across all entries), and don't
// fetch any extra metadata until a later query actually wants to replay them.
struct Prefixes(Vec<u64>);
impl From<Prefixes> for CacheValue<Prefixes> {
    fn from(value: Prefixes) -> Self {
        let bytes = value.0.capacity() * size_of::<u64>();
        CacheValue::new(value, bytes)
    }
}
static PREFIXES: LazyLock<InMemoryLruCache<Prefixes>> = LazyLock::new(|| {
    InMemoryLruCache::with_items_capacity("filtered_limit_block_prefixes".into(), 128)
});

impl WinningBlockKey {
    pub const MAX_SCAN_ROWS: usize = 200;

    pub fn scan_cache_enabled() -> bool {
        <(PartStatistics, Partitions)>::cache().is_some()
    }

    pub fn record_scan_winners(&self, rows: usize, prefixes: BTreeSet<u64>) {
        if rows == self.limit
            && rows <= Self::MAX_SCAN_ROWS
            && !prefixes.is_empty()
            && prefixes.len() <= rows
        {
            log::info!(
                "Recorded {} global LIMIT source blocks for {} scan rows",
                prefixes.len(),
                rows
            );
            PREFIXES.insert(self.key.clone(), Prefixes(prefixes.into_iter().collect()));
        }
    }

    pub async fn resolve_scan_winners(
        &self,
        table: &FuseTable,
        concurrency: usize,
    ) -> Result<Option<Partitions>> {
        let Some(cache) = <(PartStatistics, Partitions)>::cache() else {
            return Ok(None);
        };
        if let Some(entry) = cache.get(&self.key) {
            return Ok(Some(entry.1.clone()));
        }
        let Some(prefixes) = PREFIXES.get(&self.key) else {
            return Ok(None);
        };
        if table.snapshot_loc().as_ref() != Some(&self.snapshot) {
            return Ok(None);
        }
        let Some(snapshot) = table.read_table_snapshot().await? else {
            return Ok(None);
        };
        let mut segments = BTreeMap::<usize, Vec<usize>>::new();
        for &prefix in &prefixes.0 {
            let (segment, block) = split_prefix(prefix);
            segments
                .entry(segment as usize)
                .or_default()
                .push(block as usize);
        }
        let schema = table.schema();
        let reader = MetaReaders::segment_info_reader(table.operator.clone(), schema.clone());
        let groups = stream::iter(segments)
            .map(|(segment, ids)| {
                let reader = &reader;
                let snapshot = &snapshot;
                let schema = &schema;
                async move {
                    let Some((location, ver)) = snapshot.segments.get(segment) else {
                        return Result::Ok(None);
                    };
                    let info = reader
                        .read(&LoadParams {
                            location: location.clone(),
                            ver: *ver,
                            len_hint: None,
                            put_cache: true,
                        })
                        .await?;
                    let metas = info.block_metas()?;
                    if metas.len() > 1 << NUM_BLOCK_ID_BITS
                        || ids.iter().any(|&id| id >= metas.len())
                    {
                        return Ok(None);
                    }
                    Ok(Some(
                        ids.into_iter()
                            .map(|id| {
                                let idx = block_idx_in_segment(metas.len(), id);
                                winner_part(
                                    schema,
                                    &self.snapshot,
                                    location,
                                    segment,
                                    id,
                                    idx,
                                    &metas[idx],
                                )
                            })
                            .collect::<Vec<_>>(),
                    ))
                }
            })
            .buffer_unordered(concurrency.clamp(1, Self::MAX_SCAN_ROWS))
            .try_collect::<Vec<_>>()
            .await?;
        let Some(groups) = groups.into_iter().collect::<Option<Vec<_>>>() else {
            return Ok(None);
        };
        let parts = Partitions::create(
            PartitionsShuffleKind::Mod,
            groups.into_iter().flatten().collect(),
        );
        cache.insert(self.key.clone(), (PartStatistics::default(), parts.clone()));
        Ok(Some(parts))
    }
}
