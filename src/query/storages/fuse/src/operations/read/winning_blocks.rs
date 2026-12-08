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

use databend_common_catalog::plan::PartInfoPtr;
use databend_common_catalog::plan::PartStatistics;
use databend_common_catalog::plan::Partitions;
use databend_common_catalog::plan::PartitionsShuffleKind;
use databend_common_catalog::plan::split_row_id;
use databend_common_expression::TableSchemaRef;
use databend_storages_common_cache::CacheAccessor;
use databend_storages_common_cache::CachedObject;
use databend_storages_common_pruner::BlockMetaIndex;
use databend_storages_common_table_meta::meta::BlockMeta;
use parking_lot::Mutex;

use crate::FuseTable;

pub(super) fn winner_part(
    schema: &TableSchemaRef,
    snapshot: &str,
    location: &str,
    segment_idx: usize,
    block_id: usize,
    block_idx: usize,
    meta: &BlockMeta,
) -> PartInfoPtr {
    let index = BlockMetaIndex {
        segment_idx,
        block_idx,
        block_id,
        page_size: meta.page_size() as usize,
        block_location: meta.location.0.clone(),
        segment_location: location.to_owned(),
        snapshot_location: Some(snapshot.to_owned()),
        range: None,
        matched_rows: None,
        matched_scores: None,
        vector_scores: None,
        virtual_block_meta: None,
    };
    FuseTable::all_columns_part(Some(schema), &Some(index), &None, meta)
}

/// A coordinator-local entry in the existing bounded pruning cache. Neither a
/// row cache nor a complete pruning result. Block descriptors must include the
/// scan columns, not just the lazy columns used by RowFetch.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct WinningBlockKey {
    pub key: String,
    pub snapshot: String,
    pub limit: usize,
    /// Per-query policy, not part of cache identity. Recheck it on lookup.
    #[serde(default)]
    pub max_blocks: usize,
}

impl WinningBlockKey {
    pub fn lookup(&self) -> Option<Partitions> {
        let entry = <(PartStatistics, Partitions)>::cache()?.get(&self.key)?;
        (entry.1.len() <= self.max_blocks).then(|| entry.1.clone())
    }
}

#[derive(Default)]
struct Evidence {
    blocks: BTreeMap<u64, PartInfoPtr>,
    rows: usize,
    invalid: bool,
}

pub struct WinningBlockRecorder {
    key: WinningBlockKey,
    evidence: Mutex<Evidence>,
}

impl WinningBlockRecorder {
    pub fn new(key: WinningBlockKey) -> Self {
        Self {
            key,
            evidence: Default::default(),
        }
    }

    pub(super) fn snapshot(&self) -> &str {
        &self.key.snapshot
    }

    pub(super) fn record_block(&self, prefix: u64, make_part: impl FnOnce() -> PartInfoPtr) {
        let mut evidence = self.evidence.lock();
        if evidence.invalid {
            return;
        }
        if evidence.blocks.len() >= self.key.max_blocks && !evidence.blocks.contains_key(&prefix) {
            evidence.blocks.clear();
            evidence.invalid = true;
            return;
        }
        evidence.blocks.entry(prefix).or_insert_with(make_part);
    }

    pub(super) fn record_rows(&self, ids: &[u64]) {
        let mut evidence = self.evidence.lock();
        if evidence.invalid {
            return;
        }
        if ids
            .iter()
            .any(|id| !evidence.blocks.contains_key(&split_row_id(*id).0))
        {
            evidence.invalid = true;
        }
        evidence.rows = evidence.rows.saturating_add(ids.len());
    }

    /// Called on successful pipeline completion only. A partial consumer or a
    /// result shorter than LIMIT cannot establish a reusable N-row witness.
    pub fn publish(&self) {
        let mut e = self.evidence.lock();
        if !e.invalid
            && e.rows == self.key.limit
            && !e.blocks.is_empty()
            && let Some(cache) = <(PartStatistics, Partitions)>::cache()
        {
            let parts = Partitions::create(
                PartitionsShuffleKind::Mod,
                std::mem::take(&mut e.blocks).into_values().collect(),
            );
            log::info!(
                "Recorded {} global LIMIT winner blocks for {} rows",
                parts.len(),
                e.rows
            );
            cache.insert(self.key.key.clone(), (PartStatistics::default(), parts));
        }
    }
}
