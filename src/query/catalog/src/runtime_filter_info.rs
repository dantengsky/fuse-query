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

use std::borrow::Borrow;
use std::cmp::Ordering as CmpOrdering;
use std::collections::HashMap;
use std::fmt::Debug;
use std::fmt::Formatter;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Instant;

use databend_common_expression::ColumnId;
use databend_common_expression::Expr;
use databend_common_expression::Scalar;
use databend_storages_common_table_meta::meta::ColumnStatistics;
use parking_lot::RwLock;
use tokio::sync::watch;
use tokio::sync::watch::Receiver;
use tokio::sync::watch::Sender;

use crate::plan::Partitions;
use crate::sbbf::Sbbf;

pub type RuntimeBloomFilter = Arc<Sbbf>;
pub type RuntimeScanFilterFuture = Pin<Box<dyn Future<Output = ()> + Send + 'static>>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RuntimeScanOrder {
    pub column_id: ColumnId,
    pub asc: bool,
    pub nulls_first: bool,
}

impl RuntimeScanOrder {
    /// Rank column statistics for scheduling: parts more likely to hold top
    /// rows under this order rank first.
    pub fn rank<'a>(
        &self,
        stats: Option<&'a HashMap<ColumnId, ColumnStatistics>>,
    ) -> RuntimeTopNRank<&'a Scalar> {
        let Some(stat) = stats.and_then(|stats| stats.get(&self.column_id)) else {
            return RuntimeTopNRank::Unknown;
        };
        // Under NULLS FIRST null rows sort before every value: parts holding
        // nulls are the most promising ones (and are never prunable).
        if self.nulls_first && stat.null_count > 0 {
            return RuntimeTopNRank::Best;
        }
        let key = if self.asc { stat.min() } else { stat.max() };
        if matches!(key, Scalar::Null) {
            return RuntimeTopNRank::Unknown;
        }
        RuntimeTopNRank::Value(key)
    }

    /// Compare two scheduling ranks under this order: better-ranked parts
    /// (more likely to hold top rows) first.
    pub fn compare_ranks<S: Borrow<Scalar>>(
        &self,
        a: &RuntimeTopNRank<S>,
        b: &RuntimeTopNRank<S>,
    ) -> CmpOrdering {
        match (a, b) {
            (RuntimeTopNRank::Best, RuntimeTopNRank::Best) => CmpOrdering::Equal,
            (RuntimeTopNRank::Best, _) => CmpOrdering::Less,
            (_, RuntimeTopNRank::Best) => CmpOrdering::Greater,
            (RuntimeTopNRank::Value(a), RuntimeTopNRank::Value(b)) => {
                if self.asc {
                    a.borrow().cmp(b.borrow())
                } else {
                    b.borrow().cmp(a.borrow())
                }
            }
            (RuntimeTopNRank::Value(_), RuntimeTopNRank::Unknown) => CmpOrdering::Less,
            (RuntimeTopNRank::Unknown, RuntimeTopNRank::Value(_)) => CmpOrdering::Greater,
            (RuntimeTopNRank::Unknown, RuntimeTopNRank::Unknown) => CmpOrdering::Equal,
        }
    }
}

/// The scheduling rank of a block or segment for runtime TopN reads: `Best`
/// holds rows sorting before every value (nulls under NULLS FIRST — never
/// prunable, read first), `Value` ranks by the best possible sort value (min
/// for ASC, max for DESC), `Unknown` (no usable statistics) schedules last.
pub enum RuntimeTopNRank<S> {
    Best,
    Value(S),
    Unknown,
}

impl RuntimeTopNRank<&Scalar> {
    pub fn cloned(self) -> RuntimeTopNRank<Scalar> {
        match self {
            RuntimeTopNRank::Best => RuntimeTopNRank::Best,
            RuntimeTopNRank::Value(value) => RuntimeTopNRank::Value(value.clone()),
            RuntimeTopNRank::Unknown => RuntimeTopNRank::Unknown,
        }
    }
}

pub trait RuntimeScanFilter: Send + Sync {
    fn partition_replay(&self) -> Option<&PartitionReplay> {
        None
    }

    fn finished(&self) -> bool {
        false
    }

    fn should_prune(&self, stats: Option<&HashMap<ColumnId, ColumnStatistics>>) -> bool;

    fn recheck_notified(&self) -> RuntimeScanFilterFuture;

    fn preferred_order(&self) -> Option<RuntimeScanOrder> {
        None
    }
}

#[derive(Clone, Default)]
pub struct RuntimeScanFilters {
    filters: Vec<Arc<dyn RuntimeScanFilter>>,
}

impl RuntimeScanFilters {
    pub fn is_empty(&self) -> bool {
        self.filters.is_empty()
    }

    pub fn partition_replay(&self) -> Option<&PartitionReplay> {
        match self.filters.as_slice() {
            [filter] => filter.partition_replay(),
            _ => None,
        }
    }

    pub fn push(&mut self, filter: Arc<dyn RuntimeScanFilter>) {
        self.filters.push(filter);
    }

    pub fn should_prune(&self, stats: Option<&HashMap<ColumnId, ColumnStatistics>>) -> bool {
        for filter in &self.filters {
            if filter.should_prune(stats) {
                return true;
            }
        }
        false
    }

    pub fn is_finished(&self) -> bool {
        for filter in &self.filters {
            if filter.finished() {
                return true;
            }
        }
        false
    }

    pub fn recheck_notified(&self) -> Vec<RuntimeScanFilterFuture> {
        let mut notifications = Vec::with_capacity(self.filters.len());
        for filter in &self.filters {
            notifications.push(filter.recheck_notified());
        }
        notifications
    }

    pub fn preferred_filter(&self) -> Option<(Arc<dyn RuntimeScanFilter>, RuntimeScanOrder)> {
        for filter in &self.filters {
            if let Some(order) = filter.preferred_order() {
                return Some((filter.clone(), order));
            }
        }
        None
    }
}

struct RuntimeFilterNotify {
    tx: watch::Sender<u64>,
}

impl RuntimeFilterNotify {
    fn new() -> Self {
        let (tx, _) = watch::channel(0);
        Self { tx }
    }

    fn notify(&self) {
        self.tx.send_modify(|generation| *generation += 1);
    }

    fn notified(&self) -> RuntimeScanFilterFuture {
        // Subscribe synchronously so a change between arming and polling the
        // returned future is observed.
        let mut rx = self.tx.subscribe();
        Box::pin(async move {
            let _ = rx.changed().await;
        })
    }
}

/// A monotonic TopN boundary shared by all local scan and PartialTopN processors
/// for one scan. The boundary is absent until a partial candidate set is full.
///
/// A plain `RwLock` is sufficient here: readers touch the boundary once per
/// pruned block/partition, and publishers call [`Self::update`] only when
/// their local boundary tightens, so contention is negligible.
pub struct RuntimeTopNFilter {
    column_id: u32,
    asc: bool,
    nulls_first: bool,
    boundary: RwLock<Option<Scalar>>,
    recheck: RuntimeFilterNotify,
}

impl RuntimeTopNFilter {
    pub fn new(column_id: u32, asc: bool, nulls_first: bool) -> Self {
        Self {
            column_id,
            asc,
            nulls_first,
            boundary: RwLock::new(None),
            recheck: RuntimeFilterNotify::new(),
        }
    }

    pub fn boundary(&self) -> Option<Scalar> {
        self.boundary.read().clone()
    }

    /// Whether `candidate` is strictly tighter than `current`.
    fn tighter(&self, candidate: &Scalar, current: Option<&Scalar>) -> bool {
        match current {
            None => true,
            Some(old) => match candidate.partial_cmp(old) {
                Some(CmpOrdering::Less) => self.asc,
                Some(CmpOrdering::Greater) => !self.asc,
                _ => false,
            },
        }
    }

    /// Publish a per-stream boundary. ASC boundaries can only decrease and DESC
    /// boundaries can only increase, so readers never observe a weaker filter.
    pub fn update(&self, boundary: &Scalar) {
        if matches!(boundary, Scalar::Null) {
            return;
        }

        // Fast path: skip the write lock when another stream has already
        // published an equal or tighter boundary.
        if !self.tighter(boundary, self.boundary.read().as_ref()) {
            return;
        }

        let mut current = self.boundary.write();
        // Re-check under the write lock: a concurrent update may have won.
        if self.tighter(boundary, current.as_ref()) {
            *current = Some(boundary.clone());
            drop(current);
            self.recheck.notify();
        }
    }

    /// Return true only when every row in a block is strictly worse than the
    /// current boundary. Equal values are retained for tie safety.
    ///
    /// `min`/`max` describe the non-null values of the block and `null_count`
    /// its null rows; boundaries are never null, so null rows rank by
    /// `nulls_first` alone.
    pub fn boundary_excludes(&self, min: &Scalar, max: &Scalar, null_count: u64) -> bool {
        let boundary = self.boundary.read();
        let Some(boundary) = boundary.as_ref() else {
            return false;
        };

        // Under NULLS FIRST null rows sort before the boundary and stay
        // candidates forever.
        if self.nulls_first && null_count > 0 {
            return false;
        }

        // Blocks without non-null values have null min/max statistics. Under
        // NULLS LAST every such row sorts after the non-null boundary.
        if matches!(min, Scalar::Null) || matches!(max, Scalar::Null) {
            return !self.nulls_first && null_count > 0;
        }

        if self.asc {
            min.partial_cmp(boundary) == Some(CmpOrdering::Greater)
        } else {
            max.partial_cmp(boundary) == Some(CmpOrdering::Less)
        }
    }
}

impl RuntimeScanFilter for RuntimeTopNFilter {
    fn should_prune(&self, stats: Option<&HashMap<ColumnId, ColumnStatistics>>) -> bool {
        let Some(stats) = stats else {
            return false;
        };

        let Some(stat) = stats.get(&self.column_id) else {
            return false;
        };

        self.boundary_excludes(stat.min(), stat.max(), stat.null_count)
    }

    fn recheck_notified(&self) -> RuntimeScanFilterFuture {
        self.recheck.notified()
    }

    fn preferred_order(&self) -> Option<RuntimeScanOrder> {
        Some(RuntimeScanOrder {
            column_id: self.column_id,
            asc: self.asc,
            nulls_first: self.nulls_first,
        })
    }
}

pub struct RuntimeLimitFilter {
    finished: AtomicBool,
    recheck: RuntimeFilterNotify,
    replay: Option<PartitionReplay>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReplayDecision {
    Pending,
    NeedRemaining,
    Satisfied,
}

/// Capability shared only by the eligible LIMIT and its scan. A cache miss
/// still permits recording candidates, but does not arm the wait in sources.
pub struct PartitionReplay {
    /// Coordinator-selected final-row blocks. Only consumed by a compatible
    /// pruning pipeline; not armed until its fallback gate is installed.
    pub preferred_parts: Option<Partitions>,
    parts: parking_lot::Mutex<Option<Partitions>>,
    decision: Sender<ReplayDecision>,
    candidate_count: AtomicU64,
    dispatched: AtomicU64,
    pruning_started: OnceLock<Instant>,
    first_read: OnceLock<Instant>,
}

impl PartitionReplay {
    pub fn install(&self, parts: Partitions) -> Receiver<ReplayDecision> {
        self.candidate_count
            .store(parts.len() as u64, Ordering::Relaxed);
        *self.parts.lock() = Some(parts);
        self.decision.subscribe()
    }

    pub fn candidate_count(&self) -> usize {
        self.candidate_count.load(Ordering::Relaxed) as usize
    }

    pub fn pruning_started(&self) {
        self.pruning_started.get_or_init(Instant::now);
    }

    /// Timestamp the first actual reader batch, not partition enumeration
    /// during planning. Includes cold scans so cold/warm timings are comparable.
    pub fn reader_batch(&self, count: usize, from_replay: bool) {
        if let Some(start) = self.pruning_started.get() {
            self.first_read.get_or_init(|| {
                let now = Instant::now();
                log::info!(
                    "Filtered LIMIT: first reader batch after {:?} (replay={from_replay})",
                    now.duration_since(*start)
                );
                now
            });
        }
        if from_replay {
            self.dispatched.fetch_add(count as u64, Ordering::Relaxed);
        }
    }

    pub fn dispatched(&self) -> usize {
        self.dispatched.load(Ordering::Relaxed) as usize
    }

    pub fn decision(&self) -> ReplayDecision {
        *self.decision.borrow()
    }
}

impl RuntimeLimitFilter {
    pub fn new() -> Self {
        Self {
            finished: AtomicBool::new(false),
            recheck: RuntimeFilterNotify::new(),
            replay: None,
        }
    }

    pub fn with_partition_replay() -> Self {
        Self::with_preferred_partitions(None)
    }

    pub fn with_preferred_partitions(preferred_parts: Option<Partitions>) -> Self {
        Self {
            replay: Some(PartitionReplay {
                preferred_parts,
                parts: Default::default(),
                decision: watch::channel(ReplayDecision::Pending).0,
                candidate_count: AtomicU64::new(0),
                dispatched: AtomicU64::new(0),
                pruning_started: OnceLock::new(),
                first_read: OnceLock::new(),
            }),
            ..Self::new()
        }
    }

    pub fn take_replay_partitions(&self) -> Option<Partitions> {
        self.replay.as_ref()?.parts.lock().take()
    }

    pub fn resolve_partition_replay(&self, result: ReplayDecision) {
        if let Some(replay) = &self.replay {
            replay.decision.send_if_modified(|decision| {
                if *decision != ReplayDecision::Pending {
                    return false;
                }
                *decision = result;
                true
            });
        }
    }

    pub fn finish(&self) {
        if !self.finished.swap(true, Ordering::AcqRel) {
            if let Some(start) = self.replay.as_ref().and_then(|r| r.first_read.get()) {
                log::info!(
                    "Filtered LIMIT stopped scan: {:?} since first reader batch",
                    start.elapsed()
                );
            }
            self.resolve_partition_replay(ReplayDecision::Satisfied);
            self.recheck.notify();
        }
    }
}

impl Default for RuntimeLimitFilter {
    fn default() -> Self {
        Self::new()
    }
}

impl RuntimeScanFilter for RuntimeLimitFilter {
    fn partition_replay(&self) -> Option<&PartitionReplay> {
        self.replay.as_ref()
    }

    fn finished(&self) -> bool {
        self.finished.load(Ordering::Acquire)
    }

    fn should_prune(&self, _stats: Option<&HashMap<ColumnId, ColumnStatistics>>) -> bool {
        self.finished()
    }

    fn recheck_notified(&self) -> RuntimeScanFilterFuture {
        self.recheck.notified()
    }
}

#[derive(Clone, Default)]
pub struct RuntimeFilterInfo {
    pub filters: Vec<RuntimeFilterEntry>,
}

impl Debug for RuntimeFilterInfo {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "RuntimeFilterInfo {{ filters: [{}] }}",
            self.filters
                .iter()
                .map(|entry| format!("#{}(probe:{})", entry.id, entry.probe_expr.sql_display()))
                .collect::<Vec<String>>()
                .join(",")
        )
    }
}

impl RuntimeFilterInfo {
    pub fn is_empty(&self) -> bool {
        self.filters.is_empty()
    }

    pub fn is_blooms_empty(&self) -> bool {
        self.filters.iter().all(|entry| entry.bloom.is_none())
    }
}

#[derive(Clone)]
pub struct RuntimeFilterEntry {
    pub id: usize,
    pub probe_expr: Expr<String>,
    pub bloom: Option<RuntimeFilterBloom>,
    pub spatial: Option<RuntimeFilterSpatial>,
    pub inlist: Option<Expr<String>>,
    pub inlist_value_count: usize,
    pub min_max: Option<Expr<String>>,
    pub stats: Arc<RuntimeFilterStats>,
    pub build_rows: usize,
    pub build_table_rows: Option<u64>,
    pub adaptive_bloom: bool,
    pub enabled: bool,
}

#[derive(Clone)]
pub struct RuntimeFilterBloom {
    pub column_name: String,
    pub filter: RuntimeBloomFilter,
}

#[derive(Clone)]
pub struct RuntimeFilterSpatial {
    pub column_name: String,
    pub srid: i32,
    pub rtrees: Arc<Vec<u8>>,
    pub rtree_bounds: Option<[f64; 4]>,
}

#[derive(Default)]
pub struct RuntimeFilterStats {
    bloom_time_ns: AtomicU64,
    bloom_rows_filtered: AtomicU64,
    bloom_rows_checked: AtomicU64,
    bloom_disabled: AtomicBool,
    inlist_min_max_time_ns: AtomicU64,
    min_max_rows_filtered: AtomicU64,
    min_max_partitions_pruned: AtomicU64,
    spatial_time_ns: AtomicU64,
    spatial_rows_filtered: AtomicU64,
    spatial_partitions_pruned: AtomicU64,
}

impl RuntimeFilterStats {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn record_bloom(&self, time_ns: u64, rows_filtered: u64) {
        self.bloom_time_ns.fetch_add(time_ns, Ordering::Relaxed);
        self.bloom_rows_filtered
            .fetch_add(rows_filtered, Ordering::Relaxed);
    }

    pub fn record_adaptive_bloom(&self, time_ns: u64, rows_filtered: u64, rows_checked: u64) {
        self.bloom_time_ns.fetch_add(time_ns, Ordering::Relaxed);
        self.bloom_rows_filtered
            .fetch_add(rows_filtered, Ordering::SeqCst);
        self.bloom_rows_checked
            .fetch_add(rows_checked, Ordering::SeqCst);
    }

    pub fn bloom_disabled(&self) -> bool {
        self.bloom_disabled.load(Ordering::SeqCst)
    }

    /// Stop paying the row-level bloom cost when a shared sample shows little reduction.
    ///
    /// Disabling a runtime filter is always safe: subsequent rows continue to the join instead of
    /// being discarded early. The decision is shared by all scan workers using this filter.
    pub fn disable_bloom_if_unselective(
        &self,
        sample_rows: u64,
        min_filtered_percent: u64,
    ) -> bool {
        if self.bloom_disabled() {
            return true;
        }

        let rows_checked = self.bloom_rows_checked.load(Ordering::SeqCst);
        if rows_checked < sample_rows {
            return false;
        }

        let rows_filtered = self.bloom_rows_filtered.load(Ordering::SeqCst);
        if u128::from(rows_filtered) * 100
            >= u128::from(rows_checked) * u128::from(min_filtered_percent)
        {
            return false;
        }

        self.bloom_disabled.store(true, Ordering::SeqCst);
        true
    }

    pub fn record_inlist_min_max(&self, time_ns: u64, rows_filtered: u64, partitions_pruned: u64) {
        self.inlist_min_max_time_ns
            .fetch_add(time_ns, Ordering::Relaxed);
        self.min_max_rows_filtered
            .fetch_add(rows_filtered, Ordering::Relaxed);
        self.min_max_partitions_pruned
            .fetch_add(partitions_pruned, Ordering::Relaxed);
    }

    pub fn record_spatial(&self, time_ns: u64, rows_filtered: u64, partitions_pruned: u64) {
        self.spatial_time_ns.fetch_add(time_ns, Ordering::Relaxed);
        self.spatial_rows_filtered
            .fetch_add(rows_filtered, Ordering::Relaxed);
        self.spatial_partitions_pruned
            .fetch_add(partitions_pruned, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> RuntimeFilterStatsSnapshot {
        RuntimeFilterStatsSnapshot {
            bloom_time_ns: self.bloom_time_ns.load(Ordering::Relaxed),
            bloom_rows_filtered: self.bloom_rows_filtered.load(Ordering::Relaxed),
            bloom_rows_checked: self.bloom_rows_checked.load(Ordering::SeqCst),
            bloom_disabled: self.bloom_disabled.load(Ordering::SeqCst),
            inlist_min_max_time_ns: self.inlist_min_max_time_ns.load(Ordering::Relaxed),
            min_max_rows_filtered: self.min_max_rows_filtered.load(Ordering::Relaxed),
            min_max_partitions_pruned: self.min_max_partitions_pruned.load(Ordering::Relaxed),
            spatial_time_ns: self.spatial_time_ns.load(Ordering::Relaxed),
            spatial_rows_filtered: self.spatial_rows_filtered.load(Ordering::Relaxed),
            spatial_partitions_pruned: self.spatial_partitions_pruned.load(Ordering::Relaxed),
        }
    }
}

#[derive(Default, Clone, Debug)]
pub struct RuntimeFilterStatsSnapshot {
    pub bloom_time_ns: u64,
    pub bloom_rows_filtered: u64,
    pub bloom_rows_checked: u64,
    pub bloom_disabled: bool,
    pub inlist_min_max_time_ns: u64,
    pub min_max_rows_filtered: u64,
    pub min_max_partitions_pruned: u64,
    pub spatial_time_ns: u64,
    pub spatial_rows_filtered: u64,
    pub spatial_partitions_pruned: u64,
}

#[derive(Clone, Debug)]
pub struct RuntimeFilterReport {
    pub filter_id: usize,
    pub has_bloom: bool,
    pub has_inlist: bool,
    pub has_min_max: bool,
    pub stats: RuntimeFilterStatsSnapshot,
}

pub struct RuntimeFilterReady {
    pub runtime_filter_watcher: Sender<Option<()>>,
    /// A dummy receiver to make runtime_filter_watcher channel open.
    pub _runtime_filter_dummy_receiver: Receiver<Option<()>>,
}

impl Default for RuntimeFilterReady {
    fn default() -> Self {
        let (watcher, dummy_receiver) = watch::channel(None);
        Self {
            runtime_filter_watcher: watcher,
            _runtime_filter_dummy_receiver: dummy_receiver,
        }
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::types::NumberScalar;
    use tokio::time::Duration;
    use tokio::time::timeout;

    use super::*;

    fn int64(value: i64) -> Scalar {
        Scalar::Number(NumberScalar::Int64(value))
    }

    #[test]
    fn runtime_top_n_filter_is_monotonic_and_tie_safe() {
        let asc = RuntimeTopNFilter::new(7, true, false);
        assert!(!asc.boundary_excludes(&int64(11), &int64(20), 0));

        asc.update(&int64(10));
        assert_eq!(asc.boundary(), Some(int64(10)));
        assert!(asc.boundary_excludes(&int64(11), &int64(20), 0));
        assert!(!asc.boundary_excludes(&int64(10), &int64(20), 0));

        // A weaker local boundary must not loosen the shared filter.
        asc.update(&int64(12));
        assert_eq!(asc.boundary(), Some(int64(10)));
        asc.update(&int64(8));
        assert_eq!(asc.boundary(), Some(int64(8)));

        let desc = RuntimeTopNFilter::new(7, false, false);
        desc.update(&int64(10));
        assert!(desc.boundary_excludes(&int64(1), &int64(9), 0));
        assert!(!desc.boundary_excludes(&int64(1), &int64(10), 0));
        desc.update(&int64(8));
        assert_eq!(desc.boundary(), Some(int64(10)));
        desc.update(&int64(12));
        assert_eq!(desc.boundary(), Some(int64(12)));

        desc.update(&Scalar::Null);
        assert_eq!(desc.boundary(), Some(int64(12)));
    }

    #[test]
    fn runtime_top_n_filter_ranks_nulls_by_ordering() {
        let nulls_last = RuntimeTopNFilter::new(1, true, false);
        nulls_last.update(&int64(10));
        // Nulls sort after the boundary, so null rows are prunable too.
        assert!(nulls_last.boundary_excludes(&int64(11), &int64(20), 5));
        // All-null blocks sort entirely after the boundary.
        assert!(nulls_last.boundary_excludes(&Scalar::Null, &Scalar::Null, 7));
        assert!(!nulls_last.boundary_excludes(&int64(9), &int64(20), 5));

        let nulls_first = RuntimeTopNFilter::new(1, true, true);
        nulls_first.update(&int64(10));
        // Null rows are always candidates under NULLS FIRST.
        assert!(!nulls_first.boundary_excludes(&int64(11), &int64(20), 1));
        assert!(nulls_first.boundary_excludes(&int64(11), &int64(20), 0));
        assert!(!nulls_first.boundary_excludes(&Scalar::Null, &Scalar::Null, 7));
    }

    #[test]
    fn runtime_top_n_filter_concurrent_updates_keep_tightest() {
        let filter = Arc::new(RuntimeTopNFilter::new(1, true, false));
        let threads: Vec<_> = (0..4)
            .map(|t| {
                let filter = filter.clone();
                databend_common_base::runtime::Thread::spawn(move || {
                    // Race tightening publishes against reads.
                    for v in (0..500).rev() {
                        filter.update(&int64(v * 4 + t));
                        let _ = filter.boundary_excludes(&int64(1), &int64(2), 0);
                        let _ = filter.boundary();
                    }
                })
            })
            .collect();
        for thread in threads {
            thread.join().unwrap();
        }

        // The global minimum wins regardless of interleaving.
        assert_eq!(filter.boundary(), Some(int64(0)));
        assert!(filter.boundary_excludes(&int64(1), &int64(5), 0));
        assert!(!filter.boundary_excludes(&int64(0), &int64(5), 0));
    }

    #[tokio::test]
    async fn runtime_scan_filter_notifications_are_repeatable() {
        let filter = RuntimeTopNFilter::new(1, true, false);

        let first = filter.recheck_notified();
        filter.update(&int64(10));
        timeout(Duration::from_secs(1), first).await.unwrap();

        let unchanged = filter.recheck_notified();
        filter.update(&int64(12));
        assert!(timeout(Duration::from_millis(10), unchanged).await.is_err());

        let second = filter.recheck_notified();
        filter.update(&int64(8));
        timeout(Duration::from_secs(1), second).await.unwrap();
    }

    #[tokio::test]
    async fn runtime_limit_filter_finishes_and_notifies_once() {
        let filter = RuntimeLimitFilter::new();
        assert!(!filter.finished());

        let notified = filter.recheck_notified();
        filter.finish();
        timeout(Duration::from_secs(1), notified).await.unwrap();
        assert!(filter.finished());
        assert!(filter.should_prune(None));

        let unchanged = filter.recheck_notified();
        filter.finish();
        assert!(timeout(Duration::from_millis(10), unchanged).await.is_err());
    }

    #[test]
    fn runtime_scan_filters_combine_filters() {
        let top_n = Arc::new(RuntimeTopNFilter::new(1, true, false));
        top_n.update(&int64(10));
        let limit = Arc::new(RuntimeLimitFilter::new());

        let mut filters = RuntimeScanFilters::default();
        filters.push(top_n.clone());
        filters.push(limit.clone());

        let order = filters.preferred_filter().unwrap().1;
        assert_eq!(order.column_id, 1);
        assert_eq!(filters.recheck_notified().len(), 2);
        assert!(!filters.is_finished());

        let kept = HashMap::from([(1, ColumnStatistics::new(int64(9), int64(20), 0, 0, None))]);
        let pruned = HashMap::from([(1, ColumnStatistics::new(int64(11), int64(20), 0, 0, None))]);
        assert!(!filters.should_prune(Some(&kept)));
        assert!(filters.should_prune(Some(&pruned)));

        limit.finish();
        assert!(filters.is_finished());
        assert!(filters.should_prune(None));
    }

    fn column_stats(min: i64, max: i64, null_count: u64) -> ColumnStatistics {
        ColumnStatistics::new(int64(min), int64(max), null_count, 0, None)
    }

    #[test]
    fn runtime_scan_filters_prune_by_column_stats() {
        let asc_filter = Arc::new(RuntimeTopNFilter::new(3, true, false));
        asc_filter.update(&int64(10));
        let mut asc = RuntimeScanFilters::default();
        asc.push(asc_filter);

        let mut columns = HashMap::from([(3, column_stats(11, 20, 0))]);
        assert!(asc.should_prune(Some(&columns)));

        // Boundary ties must be retained.
        columns.insert(3, column_stats(10, 20, 0));
        assert!(!asc.should_prune(Some(&columns)));
        // Under NULLS LAST the null rows of a strictly worse block are worse too.
        columns.insert(3, column_stats(11, 20, 1));
        assert!(asc.should_prune(Some(&columns)));
        assert!(!asc.should_prune(None));

        // Under NULLS FIRST null rows are always candidates.
        let nulls_first_filter = Arc::new(RuntimeTopNFilter::new(3, true, true));
        nulls_first_filter.update(&int64(10));
        let mut nulls_first = RuntimeScanFilters::default();
        nulls_first.push(nulls_first_filter);
        assert!(!nulls_first.should_prune(Some(&columns)));

        let desc_filter = Arc::new(RuntimeTopNFilter::new(3, false, false));
        desc_filter.update(&int64(10));
        let mut desc = RuntimeScanFilters::default();
        desc.push(desc_filter);
        columns.insert(3, column_stats(1, 9, 0));
        assert!(desc.should_prune(Some(&columns)));
    }

    #[test]
    fn bloom_filter_stays_enabled_until_sample_is_large_enough() {
        let stats = RuntimeFilterStats::new();
        stats.record_adaptive_bloom(10, 0, 999);

        assert!(!stats.disable_bloom_if_unselective(1_000, 5));
        assert!(!stats.bloom_disabled());
    }

    #[test]
    fn bloom_filter_disables_only_for_low_reduction() {
        let unselective = RuntimeFilterStats::new();
        unselective.record_adaptive_bloom(10, 49, 1_000);
        assert!(unselective.disable_bloom_if_unselective(1_000, 5));
        assert!(unselective.bloom_disabled());

        let selective = RuntimeFilterStats::new();
        selective.record_adaptive_bloom(10, 50, 1_000);
        assert!(!selective.disable_bloom_if_unselective(1_000, 5));
        assert!(!selective.bloom_disabled());
    }
}
