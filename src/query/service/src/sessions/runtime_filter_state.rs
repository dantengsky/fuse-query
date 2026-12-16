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
use std::collections::hash_map::Entry;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use databend_common_catalog::runtime_filter_info::RuntimeBloomFilter;
use databend_common_catalog::runtime_filter_info::RuntimeFilterEntry;
use databend_common_catalog::runtime_filter_info::RuntimeFilterInfo;
use databend_common_catalog::runtime_filter_info::RuntimeFilterReady;
use databend_common_catalog::runtime_filter_info::RuntimeFilterReport;
use databend_common_catalog::runtime_filter_info::RuntimeScanFilter;
use databend_common_catalog::runtime_filter_info::RuntimeScanFilters;
use databend_common_expression::Expr;
use parking_lot::RwLock;

#[derive(Default)]
pub struct RuntimeFilterState {
    runtime_filters: RwLock<HashMap<usize, RuntimeFilterInfo>>,
    runtime_filter_ready: RwLock<HashMap<usize, Vec<Arc<RuntimeFilterReady>>>>,
    runtime_scan_filters: RwLock<HashMap<usize, RuntimeScanFilters>>,
    runtime_filter_logged: AtomicBool,
}

impl RuntimeFilterState {
    pub fn should_log(&self) -> bool {
        !self.runtime_filter_logged.swap(true, Ordering::SeqCst)
    }

    /// Whether the runtime filter stats of the query have already been logged.
    pub fn is_logged(&self) -> bool {
        self.runtime_filter_logged.load(Ordering::SeqCst)
    }

    pub fn clear(&self) {
        self.runtime_filters.write().clear();
        self.runtime_filter_ready.write().clear();
        self.runtime_scan_filters.write().clear();
        self.runtime_filter_logged.store(false, Ordering::SeqCst);
    }

    pub fn register_runtime_scan_filter(&self, scan_id: usize, filter: Arc<dyn RuntimeScanFilter>) {
        let mut filters = self.runtime_scan_filters.write();
        filters.entry(scan_id).or_default().push(filter);
    }

    pub fn get_runtime_scan_filters(&self, scan_id: usize) -> RuntimeScanFilters {
        let filters = self.runtime_scan_filters.read();
        filters.get(&scan_id).cloned().unwrap_or_default()
    }

    pub fn set_runtime_filter(&self, filters: HashMap<usize, RuntimeFilterInfo>) {
        let mut runtime_filters = self.runtime_filters.write();
        for (scan_id, filter) in filters {
            let entry = runtime_filters.entry(scan_id).or_default();
            for new_filter in filter.filters {
                entry.filters.push(new_filter);
            }
        }
    }

    pub fn set_runtime_filter_ready(&self, table_index: usize, ready: Arc<RuntimeFilterReady>) {
        let mut runtime_filter_ready = self.runtime_filter_ready.write();
        match runtime_filter_ready.entry(table_index) {
            Entry::Vacant(v) => {
                v.insert(vec![ready]);
            }
            Entry::Occupied(mut v) => {
                v.get_mut().push(ready);
            }
        }
    }

    pub fn get_runtime_filter_ready(&self, scan_id: usize) -> Vec<Arc<RuntimeFilterReady>> {
        self.runtime_filter_ready
            .read()
            .get(&scan_id)
            .cloned()
            .unwrap_or_default()
    }

    pub fn get_runtime_filters(&self, id: usize) -> Vec<RuntimeFilterEntry> {
        self.runtime_filters
            .read()
            .get(&id)
            .map(|v| v.filters.clone())
            .unwrap_or_default()
    }

    /// Maps the runtime filters of a scan by reference. Unlike `get_runtime_filters` it does
    /// not clone the filter expressions; an inlist filter holds one comparison per distinct
    /// build key, so cloning it is expensive.
    pub fn map_runtime_filters<T>(
        &self,
        id: usize,
        f: impl FnMut(&RuntimeFilterEntry) -> T,
    ) -> Vec<T> {
        self.runtime_filters
            .read()
            .get(&id)
            .map(|v| v.filters.iter().map(f).collect())
            .unwrap_or_default()
    }

    pub fn get_bloom_runtime_filter_with_id(&self, id: usize) -> Vec<(String, RuntimeBloomFilter)> {
        self.get_runtime_filters(id)
            .into_iter()
            .filter_map(|entry| entry.bloom.map(|bloom| (bloom.column_name, bloom.filter)))
            .collect()
    }

    pub fn get_inlist_runtime_filter_with_id(&self, id: usize) -> Vec<Expr<String>> {
        self.get_runtime_filters(id)
            .into_iter()
            .filter_map(|entry| entry.inlist)
            .collect()
    }

    pub fn get_min_max_runtime_filter_with_id(&self, id: usize) -> Vec<Expr<String>> {
        self.get_runtime_filters(id)
            .into_iter()
            .filter_map(|entry| entry.min_max)
            .collect()
    }

    pub fn runtime_filter_reports(&self) -> HashMap<usize, Vec<RuntimeFilterReport>> {
        self.runtime_filters
            .read()
            .iter()
            .map(|(scan_id, info)| {
                let reports = info
                    .filters
                    .iter()
                    .map(|entry| RuntimeFilterReport {
                        filter_id: entry.id,
                        has_bloom: entry.bloom.is_some(),
                        has_inlist: entry.inlist.is_some(),
                        has_min_max: entry.min_max.is_some(),
                        stats: entry.stats.snapshot(),
                    })
                    .collect();
                (*scan_id, reports)
            })
            .collect()
    }

    pub fn has_bloom_runtime_filters(&self, id: usize) -> bool {
        self.runtime_filters
            .read()
            .get(&id)
            .map(|runtime_filter| {
                runtime_filter
                    .filters
                    .iter()
                    .any(|entry| entry.bloom.is_some())
            })
            .unwrap_or(false)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use databend_common_catalog::runtime_filter_info::RuntimeFilterEntry;
    use databend_common_catalog::runtime_filter_info::RuntimeFilterInfo;
    use databend_common_catalog::runtime_filter_info::RuntimeFilterStats;
    use databend_common_expression::ColumnRef;
    use databend_common_expression::Expr;
    use databend_common_expression::types::DataType;

    use super::RuntimeFilterState;

    fn entry(id: usize) -> RuntimeFilterEntry {
        RuntimeFilterEntry {
            id,
            probe_expr: Expr::ColumnRef(ColumnRef {
                span: None,
                id: format!("c{id}"),
                data_type: DataType::String,
                display_name: format!("c{id}"),
            }),
            bloom: None,
            spatial: None,
            inlist: None,
            inlist_value_count: 0,
            min_max: None,
            stats: Arc::new(RuntimeFilterStats::new()),
            build_rows: id * 10,
            build_table_rows: None,
            adaptive_bloom: false,
            enabled: true,
        }
    }

    #[test]
    fn test_map_runtime_filters_matches_get_runtime_filters() {
        let state = RuntimeFilterState::default();
        state.set_runtime_filter(HashMap::from([(7, RuntimeFilterInfo {
            filters: vec![entry(1), entry(2)],
        })]));

        let mapped = state.map_runtime_filters(7, |entry| (entry.id, entry.build_rows));
        let cloned = state
            .get_runtime_filters(7)
            .into_iter()
            .map(|entry| (entry.id, entry.build_rows))
            .collect::<Vec<_>>();
        assert_eq!(mapped, vec![(1, 10), (2, 20)]);
        assert_eq!(mapped, cloned);
        assert!(state.map_runtime_filters(8, |entry| entry.id).is_empty());
    }

    #[test]
    fn test_is_logged_follows_should_log() {
        let state = RuntimeFilterState::default();
        assert!(!state.is_logged());
        assert!(state.should_log());
        assert!(state.is_logged());
        assert!(!state.should_log());
        state.clear();
        assert!(!state.is_logged());
        assert!(state.should_log());
    }
}
