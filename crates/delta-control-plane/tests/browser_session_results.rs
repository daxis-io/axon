//! Shipped browser engine results over real Delta tables resolved by the trusted control plane.
//!
//! These cases come from `browser_snapshot_preflight.rs`, which runs the same fixtures through the
//! handwritten SQL executor and compares it with the native engine. Here `BrowserDataFusionSession`
//! runs them, and every expected row is a literal computed by hand from the rows the fixture writes:
//!
//! * partitioned and multi-version tables: ids 1 to 6, `value = id * 10`, categories A B A B B C;
//! * year tables: ids 1 to 4, `value = id * 10`, years 2024 2024 2025 2025;
//! * nullable table: ids 1 to 4, values 20, NULL, 10, NULL.

mod support;

use std::collections::BTreeMap;

use delta_control_plane::{attach_browser_http_urls, resolve_snapshot};
use deltalake::arrow::array::Array;
use deltalake::arrow::ipc::reader::StreamReader;
use deltalake::arrow::util::display::array_value_to_string;
use query_contract::{
    BrowserHttpSnapshotDescriptor, ExecutionTarget, PartitionColumnType, QueryError,
    QueryErrorCode, QueryRequest, SnapshotResolutionRequest,
};
use support::{LoopbackObjectServer, TestTableFixture};
use wasm_datafusion_session::BrowserDataFusionSession;
use wasm_query_runtime::BrowserRuntimeConfig;

const TABLE: &str = "axon_table";

/// One fixture table served over loopback HTTP and opened in a browser session.
struct OpenTable {
    session: BrowserDataFusionSession,
    descriptor: BrowserHttpSnapshotDescriptor,
    _server: LoopbackObjectServer,
}

impl OpenTable {
    fn open(fixture: &TestTableFixture, version: Option<i64>) -> Self {
        Self::open_edited(fixture, version, |_| {})
    }

    fn open_edited(
        fixture: &TestTableFixture,
        version: Option<i64>,
        edit: impl FnOnce(&mut BrowserHttpSnapshotDescriptor),
    ) -> Self {
        let resolved = resolve_snapshot(SnapshotResolutionRequest {
            table_uri: fixture.table_uri.clone(),
            snapshot_version: version,
        })
        .expect("snapshot should resolve");
        let paths = resolved.active_files.iter().map(|file| file.path.clone());
        let server = LoopbackObjectServer::from_fixture_paths(fixture, paths.clone());
        let urls = paths
            .map(|path| {
                let url = format!("https://example.invalid/{path}");
                (path, url)
            })
            .collect::<BTreeMap<_, _>>();
        let mut descriptor =
            attach_browser_http_urls(resolved, &urls).expect("browser URLs should attach");
        // The control plane attaches only HTTPS URLs. The session also reads loopback in tests.
        for file in &mut descriptor.active_files {
            file.url = server.url_for_path(&file.path);
        }
        edit(&mut descriptor);

        let mut session = BrowserDataFusionSession::new(BrowserRuntimeConfig::default(), u64::MAX)
            .expect("browser session should construct");
        runtime()
            .block_on(session.open_delta_table(TABLE, descriptor.clone()))
            .expect("table should open");
        Self {
            session,
            descriptor,
            _server: server,
        }
    }

    /// Runs one query and renders each row as its comma-separated values.
    fn query(&mut self, sql: &str) -> Result<Vec<String>, QueryError> {
        let mut request = QueryRequest::new(
            &self.descriptor.table_uri,
            sql,
            ExecutionTarget::BrowserWasm,
        );
        request.snapshot_version = Some(self.descriptor.snapshot_version);
        let result = runtime().block_on(self.session.sql(TABLE, &request))?;
        let mut rows = Vec::new();
        for batch in StreamReader::try_new(result.runtime_result.ipc_bytes.as_ref(), None)
            .expect("result should be an Arrow IPC stream")
        {
            let batch = batch.expect("result batch should decode");
            for row in 0..batch.num_rows() {
                let values = batch
                    .columns()
                    .iter()
                    .map(|column| {
                        if column.is_null(row) {
                            "NULL".to_owned()
                        } else {
                            array_value_to_string(column, row).expect("value should format")
                        }
                    })
                    .collect::<Vec<_>>();
                rows.push(values.join(","));
            }
        }
        assert_eq!(result.runtime_result.row_count, rows.len() as u64, "{sql}");
        Ok(rows)
    }

    fn assert_rows(&mut self, sql: &str, expected: &[&str]) {
        let rows = self
            .query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error:?}"));
        assert_eq!(rows, expected, "{sql}");
    }
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Runtime::new().expect("test runtime should construct")
}

#[test]
fn partitioned_table_queries_return_the_fixture_rows() {
    let fixture = TestTableFixture::create_partitioned();
    let mut table = OpenTable::open(&fixture, None);
    assert_eq!(table.descriptor.active_files.len(), 3);

    for (sql, expected) in [
        (
            "SELECT id, category, value FROM axon_table ORDER BY id",
            &["1,A,10", "2,B,20", "3,A,30", "4,B,40", "5,B,50", "6,C,60"][..],
        ),
        ("SELECT id FROM axon_table ORDER BY id LIMIT 1", &["1"]),
        ("SELECT COUNT(*) FROM axon_table", &["6"]),
        ("SELECT AVG(value) FROM axon_table", &["35.0"]),
        (
            "SELECT COUNT(value), SUM(value), MIN(value), MAX(value) FROM axon_table",
            &["6,210,10,60"],
        ),
        (
            "SELECT category, SUM(value) AS total FROM axon_table GROUP BY category ORDER BY category",
            &["A,40", "B,110", "C,60"],
        ),
        (
            "SELECT total FROM (SELECT value AS total FROM axon_table) AS filtered ORDER BY total",
            &["10", "20", "30", "40", "50", "60"],
        ),
        (
            "SELECT DISTINCT category FROM axon_table ORDER BY category",
            &["A", "B", "C"],
        ),
        ("SELECT id FROM axon_table WHERE category = 'C'", &["6"]),
        ("SELECT id FROM axon_table WHERE category = 'Z'", &[]),
        (
            "SELECT id FROM axon_table WHERE value >= 40 ORDER BY id",
            &["4", "5", "6"],
        ),
        (
            "SELECT id FROM axon_table WHERE category = 'A' OR value = 60 ORDER BY id",
            &["1", "3", "6"],
        ),
        (
            "SELECT id FROM axon_table WHERE NOT (category = 'B') ORDER BY id",
            &["1", "3", "6"],
        ),
    ] {
        table.assert_rows(sql, expected);
    }
}

#[test]
fn filters_on_shadowing_columns_do_not_prune_files() {
    // The outer `category` and `value` are computed, so they say nothing about the partition or the
    // statistics of the physical columns with those names.
    let fixture = TestTableFixture::create_partitioned();
    let mut table = OpenTable::open(&fixture, None);
    let all = ["1", "2", "3", "4", "5", "6"];

    table.assert_rows(
        "SELECT id FROM (SELECT id, 'C' AS category FROM axon_table) AS s \
         WHERE category = 'C' ORDER BY id",
        &all,
    );
    table.assert_rows(
        "SELECT id FROM (SELECT id, 99 AS value FROM axon_table) AS s \
         WHERE value > 90 ORDER BY id",
        &all,
    );
    table.assert_rows(
        "SELECT id FROM (SELECT id, category AS value, value AS category FROM axon_table) AS s \
         WHERE value = 'B' AND category > 20 ORDER BY id",
        &["4", "5"],
    );
}

#[test]
fn historical_version_reads_only_its_own_files() {
    let fixture = TestTableFixture::create_multi_version();
    for (version, file_count, expected) in [
        (Some(1), 1, &["1,10", "2,20", "3,30"][..]),
        (
            None,
            2,
            &["1,10", "2,20", "3,30", "4,40", "5,50", "6,60"][..],
        ),
    ] {
        let mut table = OpenTable::open(&fixture, version);
        assert_eq!(table.descriptor.active_files.len(), file_count);
        table.assert_rows("SELECT id, value FROM axon_table ORDER BY id", expected);
    }
}

#[test]
fn integer_partition_values_are_typed_and_keep_their_case() {
    let fixture = TestTableFixture::create_integer_partitioned_mixed_case();
    let mut table = OpenTable::open(&fixture, None);
    assert_eq!(
        table.descriptor.partition_column_types,
        BTreeMap::from([("Year".to_owned(), PartitionColumnType::Int64)])
    );
    table.assert_rows(
        "SELECT id FROM axon_table WHERE \"Year\" = 2024 ORDER BY id",
        &["1", "2"],
    );
    table.assert_rows(
        "SELECT id FROM axon_table WHERE \"Year\" > 2024 ORDER BY id",
        &["3", "4"],
    );
    table.assert_rows(
        "SELECT \"Year\" AS year, SUM(value) AS total FROM axon_table GROUP BY \"Year\" ORDER BY year",
        &["2024,30", "2025,70"],
    );
    // Arithmetic needs a number, not the partition's directory text.
    table.assert_rows(
        "SELECT DISTINCT \"Year\" + 1 AS next_year FROM axon_table ORDER BY next_year",
        &["2025", "2026"],
    );
}

#[test]
fn numeric_looking_string_partitions_stay_strings() {
    let fixture = TestTableFixture::create_numeric_string_partitioned();
    let mut table = OpenTable::open(&fixture, None);
    assert_eq!(
        table.descriptor.partition_column_types,
        BTreeMap::from([("year_code".to_owned(), PartitionColumnType::String)])
    );
    table.assert_rows(
        "SELECT id FROM axon_table WHERE year_code = '2024' ORDER BY id",
        &["1", "2"],
    );
    table.assert_rows(
        "SELECT year_code || 'x' AS code, SUM(value) AS total \
         FROM axon_table GROUP BY year_code ORDER BY year_code",
        &["2024x,30", "2025x,70"],
    );
}

#[test]
fn nulls_sort_last_ascending_and_first_descending() {
    let fixture = TestTableFixture::create_nullable_values();
    let mut table = OpenTable::open(&fixture, None);
    table.assert_rows(
        "SELECT id, value FROM axon_table ORDER BY value, id",
        &["3,10", "1,20", "2,NULL", "4,NULL"],
    );
    table.assert_rows(
        "SELECT id, value FROM axon_table ORDER BY value DESC, id",
        &["2,NULL", "4,NULL", "1,20", "3,10"],
    );
    table.assert_rows(
        "SELECT COUNT(*), COUNT(value), SUM(value) FROM axon_table",
        &["4,2,30"],
    );
}

#[test]
fn wrong_descriptor_size_is_a_protocol_error() {
    let fixture = TestTableFixture::create_partitioned();
    for wrong_by in [-1_i64, 1] {
        let mut table = OpenTable::open_edited(&fixture, None, |descriptor| {
            let size = &mut descriptor.active_files[0].size_bytes;
            *size = size.checked_add_signed(wrong_by).expect("file size");
        });
        let error = table
            .query("SELECT id FROM axon_table ORDER BY id")
            .expect_err("a file whose size differs from the log must not be read");
        assert_eq!(
            error.code,
            QueryErrorCode::ObjectStoreProtocol,
            "{wrong_by}"
        );
    }
}
