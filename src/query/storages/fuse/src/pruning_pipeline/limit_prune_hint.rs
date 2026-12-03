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

use std::collections::HashSet;

use databend_common_catalog::plan::PartInfoPtr;
use databend_common_catalog::plan::PartStatistics;
use databend_common_catalog::plan::Partitions;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::runtime_filter_info::PartitionReplay;
use databend_common_catalog::runtime_filter_info::ReplayDecision;
use databend_storages_common_cache::CacheAccessor;
use databend_storages_common_cache::CachedObject;
use tokio::sync::watch;

use crate::FuseBlockPartInfo;

/// Same bounded LRU and snapshot/pushdown identity as full pruning, but a
/// disjoint key: a cached subset can only feed the speculative LIMIT branch.
pub(crate) struct LimitPruneHint {
    key: String,
    replayed: Partitions,
    block_ids: HashSet<(usize, usize)>,
    pub decision: Option<watch::Receiver<ReplayDecision>>,
}

impl LimitPruneHint {
    pub fn eligible(p: &PushDownInfo) -> bool {
        p.is_deterministic
            && p.filters.is_some()
            && p.order_by.is_empty()
            && p.sample.is_none()
            && p.vector_index.is_none()
            && p.inverted_index.is_none()
            && p.agg_index.is_none()
            && p.change_type.is_none()
    }

    pub fn prepare(scan_key: &str, replay: &PartitionReplay) -> Option<Self> {
        let cache = <(PartStatistics, Partitions)>::cache()?;
        let key = format!("limit-head:{scan_key}");
        let mut hint = Self {
            key,
            replayed: Default::default(),
            block_ids: Default::default(),
            decision: None,
        };
        let parts = replay
            .preferred_parts
            .clone()
            .or_else(|| cache.get(&hint.key).map(|entry| entry.1.clone()));
        if let Some(parts) = parts {
            let ids = parts
                .partitions
                .iter()
                .map(Self::block_id)
                .collect::<Option<HashSet<_>>>()?;
            if !parts.is_empty() && ids.len() == parts.len() {
                log::info!(
                    "Replaying {} LIMIT candidates before segment pruning",
                    parts.len()
                );
                hint.replayed = parts.clone();
                hint.block_ids = ids;
                hint.decision = Some(replay.install(parts));
            }
        }
        Some(hint)
    }

    fn block_id(part: &PartInfoPtr) -> Option<(usize, usize)> {
        let index = FuseBlockPartInfo::from_part(part)
            .ok()?
            .block_meta_index()?;
        Some((index.segment_idx, index.block_idx))
    }

    pub fn already_sent(&self, part: &PartInfoPtr) -> bool {
        !self.block_ids.is_empty()
            && Self::block_id(part).is_some_and(|id| self.block_ids.contains(&id))
    }

    pub fn publish(&self, sent: &Partitions) {
        if sent.is_empty() {
            return;
        }
        let mut parts = self.replayed.clone();
        if parts.is_empty() {
            parts.kind = sent.kind.clone();
        }
        parts.partitions.extend(
            sent.partitions
                .iter()
                .filter(|part| !self.already_sent(part))
                .cloned(),
        );
        if parts.len() > self.replayed.len()
            && let Some(cache) = <(PartStatistics, Partitions)>::cache()
        {
            cache.insert(self.key.clone(), (PartStatistics::default(), parts));
        }
    }
}
