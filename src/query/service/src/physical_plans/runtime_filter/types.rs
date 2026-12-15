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

use databend_common_expression::RemoteExpr;

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize, PartialEq)]
pub enum SpatialRuntimeFilterMode {
    Intersects,
    DistanceWithin(f64),
}

/// Collection of runtime filters for a join operation
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize, Default)]
pub struct PhysicalRuntimeFilters {
    pub filters: Vec<PhysicalRuntimeFilter>,
}

/// A runtime filter that is built once and applied to multiple probe targets
///
/// # Design
/// A single runtime filter is constructed once from the build side and then
/// pushed down to multiple table scans on the probe side. This is particularly
/// useful when join columns form equivalence classes (e.g., t1.c1 = t2.c1 = t3.c1),
/// or spatial functions (e.g., st_within(t1.location, t2.location) ),
/// allowing one filter to be applied to multiple tables.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct PhysicalRuntimeFilter {
    /// Unique identifier for this runtime filter
    pub id: usize,

    /// The build key expression used to construct the filter
    pub build_key: RemoteExpr,

    /// List of (probe_key, scan_id) pairs that this filter should be applied to
    /// A single filter is built once and then pushed down to multiple scans
    /// All probe targets in this list are in the same equivalence class
    pub probe_targets: Vec<(RemoteExpr<String>, usize)>,

    pub build_table_rows: Option<u64>,

    /// Rows in the probe table that originally supplied `probe_targets`.
    ///
    /// This lets the runtime filter account for joins where the build input covers most of its
    /// own table but is still tiny compared with the probe table.
    pub probe_table_rows: Option<u64>,

    /// Enable bloom filter for this runtime filter
    pub enable_bloom_runtime_filter: bool,

    /// Enable inlist filter for this runtime filter
    pub enable_inlist_runtime_filter: bool,

    /// Enable min-max filter for this runtime filter
    pub enable_min_max_runtime_filter: bool,

    /// Is a spatial function runtime filter if spatial mode is some.
    pub spatial_mode: Option<SpatialRuntimeFilterMode>,

    /// Stop building this filter once the build side has produced more rows than this.
    ///
    /// Set for filters whose build key is expensive to evaluate, see
    /// [`cast_back_runtime_filter_build_rows_limit`]. `None` keeps the filter for any build
    /// size, which is also what a plan from a node without this field deserializes to.
    #[serde(default)]
    pub build_rows_limit: Option<u64>,
}

/// Largest build side for which a cast-back runtime filter is built, whatever the probe table.
pub const CAST_BACK_RUNTIME_FILTER_MAX_BUILD_ROWS: u64 = 100_000;

/// A cast-back runtime filter is only built while the probe table has at least this many rows
/// per build row.
pub const CAST_BACK_RUNTIME_FILTER_MIN_PROBE_ROWS_PER_BUILD_ROW: u64 = 500;

/// Build-row limit of a cast-back runtime filter.
///
/// A cast-back filter is built from the decimal join key converted back to the integer type of
/// the probe column. Its key is evaluated on every build row in addition to the join key, and
/// for a string build column that repeats the string-to-decimal parse. Unlike a filter on a
/// plain column it therefore has a cost per build row, while its gain is bounded by the size of
/// the probe scan it can prune.
///
/// The limit keeps that cost small in both absolute and relative terms: the filter is dropped
/// when the build side exceeds [`CAST_BACK_RUNTIME_FILTER_MAX_BUILD_ROWS`], or when the probe
/// table has fewer than [`CAST_BACK_RUNTIME_FILTER_MIN_PROBE_ROWS_PER_BUILD_ROW`] rows per build
/// row. Dropping a runtime filter never changes query results.
pub fn cast_back_runtime_filter_build_rows_limit(probe_table_rows: Option<u64>) -> u64 {
    match probe_table_rows {
        Some(rows) => CAST_BACK_RUNTIME_FILTER_MAX_BUILD_ROWS
            .min(rows / CAST_BACK_RUNTIME_FILTER_MIN_PROBE_ROWS_PER_BUILD_ROW),
        None => CAST_BACK_RUNTIME_FILTER_MAX_BUILD_ROWS,
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::ColumnRef;
    use databend_common_expression::Expr;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::NumberDataType;

    use super::*;

    #[test]
    fn test_cast_back_build_rows_limit() {
        // Unknown or large probe tables are bounded by the absolute cap.
        assert_eq!(cast_back_runtime_filter_build_rows_limit(None), 100_000);
        assert_eq!(
            cast_back_runtime_filter_build_rows_limit(Some(u64::MAX)),
            100_000
        );
        assert_eq!(
            cast_back_runtime_filter_build_rows_limit(Some(50_000_000)),
            100_000
        );
        // Smaller probe tables allow one build row per five hundred probe rows.
        assert_eq!(
            cast_back_runtime_filter_build_rows_limit(Some(1_000_000)),
            2_000
        );
        assert_eq!(cast_back_runtime_filter_build_rows_limit(Some(499)), 0);
        assert_eq!(cast_back_runtime_filter_build_rows_limit(Some(0)), 0);
    }

    /// Plans are exchanged between nodes as JSON. A plan written without the limit field, as a
    /// node running an earlier build would, must still deserialize, to a filter without limit.
    #[test]
    fn test_build_rows_limit_is_optional_on_the_wire() {
        let filter = PhysicalRuntimeFilter {
            id: 7,
            build_key: Expr::ColumnRef(ColumnRef {
                span: None,
                id: 0usize,
                data_type: DataType::Number(NumberDataType::Int64),
                display_name: "k".to_string(),
            })
            .as_remote_expr(),
            probe_targets: vec![],
            build_table_rows: None,
            probe_table_rows: None,
            enable_bloom_runtime_filter: true,
            enable_inlist_runtime_filter: false,
            enable_min_max_runtime_filter: true,
            spatial_mode: None,
            build_rows_limit: Some(123),
        };

        let mut json = serde_json::to_value(&filter).unwrap();
        let round_trip: PhysicalRuntimeFilter = serde_json::from_value(json.clone()).unwrap();
        assert_eq!(round_trip.build_rows_limit, Some(123));

        assert!(
            json.as_object_mut()
                .unwrap()
                .remove("build_rows_limit")
                .is_some()
        );
        let without_field: PhysicalRuntimeFilter = serde_json::from_value(json).unwrap();
        assert_eq!(without_field.id, 7);
        assert_eq!(without_field.build_rows_limit, None);
    }
}
