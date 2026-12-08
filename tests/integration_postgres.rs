mod common;
#[path = "common/postgres_cluster.rs"]
mod postgres_cluster;

use std::fs;
use std::io::{BufRead, BufReader};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{self, Receiver};
use std::thread;
use std::time::{Duration, Instant, SystemTime};

use predicates::prelude::PredicateBooleanExt;
use predicates::str::contains;
use tempfile::{TempDir, tempdir};

use common::{cargo_bin, fixture_path, install_fixture, query, write_fixture_with_source_files};
use postgres_cluster::{DATABASE, PASSWORD, ROLE, SCHEMA, TestCluster};

const TABLES: [&str; 9] = [
    "files",
    "runs",
    "instrument_configs",
    "software",
    "samples",
    "data_processings",
    "source_files",
    "ontologies",
    "curies",
];

const INTERRUPTED_CONVERSION: &str = "<?xml version=\"1.0\"?><mzML><run id=\"interrupted\"";

const INHERITED_DESTINATIONS: [&str; 5] = [
    "MZMLWATCHER_SQLITE",
    "MZMLWATCHER_TSV",
    "MZMLWATCHER_OUTPUT_DIR",
    "MZMLWATCHER_POSTGRES_URL",
    "MZMLWATCHER_POSTGRES_SCHEMA",
];

/// `mzmlwatcher`, run from an empty directory so no `.env` of the developer
/// and no destination of the calling shell leaks into the test.
fn mzmlwatcher(working_directory: &TempDir) -> assert_cmd::Command {
    let mut command = cargo_bin();
    command.current_dir(working_directory.path());
    for variable in INHERITED_DESTINATIONS {
        command.env_remove(variable);
    }
    command
}

fn scan_into_postgres(
    working_directory: &TempDir,
    tree: &TempDir,
    cluster: &TestCluster,
) -> assert_cmd::Command {
    let mut command = mzmlwatcher(working_directory);
    command
        .args([
            "scan",
            tree.path().to_str().unwrap(),
            "--settle-seconds",
            "0",
        ])
        .args([
            "--postgres-url",
            &cluster.url(),
            "--postgres-schema",
            SCHEMA,
        ]);
    command
}

fn scan_into_sqlite(
    working_directory: &TempDir,
    tree: &TempDir,
    sqlite: &Path,
) -> assert_cmd::Command {
    let mut command = mzmlwatcher(working_directory);
    command
        .args([
            "scan",
            tree.path().to_str().unwrap(),
            "--settle-seconds",
            "0",
        ])
        .args(["--sqlite", sqlite.to_str().unwrap()]);
    command
}

/// Identifier and inserting transaction of every row of the inventory. Any
/// insert, update or replacement of a row changes this text.
fn row_versions(cluster: &TestCluster, filter: &str) -> String {
    let selects = TABLES
        .iter()
        .map(|table| {
            let file_column = if *table == "files" { "id" } else { "file_id" };
            format!(
                "SELECT '{table}' AS table_name, id, xmin::text AS inserted_by FROM {SCHEMA}.{table} WHERE {file_column} {filter}"
            )
        })
        .collect::<Vec<_>>()
        .join(" UNION ALL ");
    cluster.query(&format!("{selects} ORDER BY table_name, id"))
}

fn file_id(cluster: &TestCluster, file_name: &str) -> String {
    cluster.query(&format!(
        "SELECT id FROM {SCHEMA}.files WHERE file_name = '{file_name}'"
    ))
}

fn set_modification_time(path: &Path, modified: SystemTime) {
    fs::File::options()
        .write(true)
        .open(path)
        .unwrap()
        .set_modified(modified)
        .unwrap();
}

#[test]
fn scan_writes_the_inventory_into_the_named_schema_only() {
    let cluster = TestCluster::start();
    let (working_directory, tree) = (tempdir().unwrap(), tempdir().unwrap());
    install_fixture(&tree, "20260923_CVOL_James_QC_01.mzML");

    scan_into_postgres(&working_directory, &tree, &cluster)
        .assert()
        .success()
        .stdout(contains("scanned=1 changed=1 skipped=0 failed=0"));

    let fixture_size = fs::metadata(fixture_path("minimal.mzML")).unwrap().len();
    assert_eq!(
        cluster.query(&format!(
            "SELECT f.file_name, f.file_size_bytes, i.instrument_model, s.source_file_name, s.checksum_sha1
             FROM {SCHEMA}.files f
             JOIN {SCHEMA}.instrument_configs i ON i.file_id = f.id
             JOIN {SCHEMA}.source_files s ON s.file_id = f.id"
        )),
        format!(
            "20260923_CVOL_James_QC_01.mzML\t{fixture_size}\tMS:1002634|Q Exactive Plus\tfixture.raw\t0123456789abcdef0123456789abcdef01234567"
        )
    );
    assert_eq!(
        cluster.query(&format!(
            "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
             WHERE n.nspname NOT IN ('{SCHEMA}', 'pg_catalog', 'information_schema', 'pg_toast')"
        )),
        "0"
    );
    assert_eq!(
        cluster.query(&format!(
            "SELECT rolsuper OR rolcreatedb OR rolcreaterole FROM pg_roles WHERE rolname = '{ROLE}'"
        )),
        "f"
    );
}

#[test]
fn destination_and_password_come_from_the_dotenv_file() {
    let cluster = TestCluster::start();
    let (working_directory, tree) = (tempdir().unwrap(), tempdir().unwrap());
    install_fixture(&tree, "fixture.mzML");
    fs::write(
        working_directory.path().join(".env"),
        format!(
            "MZMLWATCHER_POSTGRES_URL={}\nMZMLWATCHER_POSTGRES_SCHEMA={SCHEMA}\n",
            cluster.url()
        ),
    )
    .unwrap();

    mzmlwatcher(&working_directory)
        .args([
            "scan",
            tree.path().to_str().unwrap(),
            "--settle-seconds",
            "0",
        ])
        .assert()
        .success()
        .stdout(contains("scanned=1 changed=1 skipped=0 failed=0"));
    assert_eq!(
        cluster.query(&format!("SELECT file_name FROM {SCHEMA}.files")),
        "fixture.mzML"
    );

    mzmlwatcher(&working_directory)
        .args(["scan", "--help"])
        .assert()
        .success()
        .stdout(contains("MZMLWATCHER_POSTGRES_URL").and(contains(PASSWORD).not()));
}

#[test]
fn tables_and_view_carry_the_names_and_columns_of_the_sqlite_store() {
    let cluster = TestCluster::start();
    let (working_directory, tree) = (tempdir().unwrap(), tempdir().unwrap());
    install_fixture(&tree, "fixture.mzML");
    let sqlite = working_directory.path().join("reference.sqlite");
    scan_into_sqlite(&working_directory, &tree, &sqlite)
        .assert()
        .success();
    scan_into_postgres(&working_directory, &tree, &cluster)
        .assert()
        .success();

    for relation in TABLES.iter().chain(&["v_metadata_flat"]) {
        let reference = query(
            &sqlite,
            &format!("SELECT name FROM pragma_table_info('{relation}') ORDER BY cid"),
        );
        let reference_columns = without_header(&reference);
        assert!(
            !reference_columns.is_empty(),
            "{relation} is missing from the SQLite store"
        );
        assert_eq!(
            cluster.query(&format!(
                "SELECT column_name FROM information_schema.columns
                 WHERE table_schema = '{SCHEMA}' AND table_name = '{relation}' ORDER BY ordinal_position"
            )),
            reference_columns,
            "columns of {relation}"
        );
    }
}

#[test]
fn acquisition_start_time_is_stored_as_the_text_of_the_file() {
    let cluster = TestCluster::start();
    let (working_directory, tree) = (tempdir().unwrap(), tempdir().unwrap());
    install_fixture(&tree, "fixture.mzML");
    scan_into_postgres(&working_directory, &tree, &cluster)
        .assert()
        .success();

    assert_eq!(
        cluster.query(&format!(
            "SELECT start_time_stamp, pg_typeof(start_time_stamp) FROM {SCHEMA}.runs"
        )),
        "2024-01-02T03:04:05Z\ttext"
    );
}

#[test]
fn second_scan_of_an_unchanged_tree_changes_no_row() {
    let cluster = TestCluster::start();
    let (working_directory, tree) = (tempdir().unwrap(), tempdir().unwrap());
    install_fixture(&tree, "a.mzML");
    install_fixture(&tree, "b.mzML");
    scan_into_postgres(&working_directory, &tree, &cluster)
        .assert()
        .success();
    let before = row_versions(&cluster, "IS NOT NULL");

    scan_into_postgres(&working_directory, &tree, &cluster)
        .assert()
        .success()
        .stdout(contains("scanned=2 changed=0 skipped=2 failed=0"));

    assert_eq!(row_versions(&cluster, "IS NOT NULL"), before);
}

#[test]
fn changed_file_replaces_its_own_rows_and_no_others() {
    let cluster = TestCluster::start();
    let (working_directory, tree) = (tempdir().unwrap(), tempdir().unwrap());
    install_fixture(&tree, "kept.mzML");
    let changed = tree.path().join("changed.mzML");
    fs::write(&changed, INTERRUPTED_CONVERSION).unwrap();
    scan_into_postgres(&working_directory, &tree, &cluster)
        .assert()
        .success()
        .stdout(contains("scanned=2 changed=2 skipped=0 failed=1"));
    let (kept_id, changed_id) = (
        file_id(&cluster, "kept.mzML"),
        file_id(&cluster, "changed.mzML"),
    );
    let kept_before = row_versions(&cluster, &format!("= {kept_id}"));

    fs::copy(fixture_path("minimal.mzML"), &changed).unwrap();
    scan_into_postgres(&working_directory, &tree, &cluster)
        .assert()
        .success()
        .stdout(contains("scanned=2 changed=1 skipped=1 failed=0"));

    assert_eq!(row_versions(&cluster, &format!("= {kept_id}")), kept_before);
    assert_eq!(file_id(&cluster, "changed.mzML"), changed_id);
    assert_eq!(
        cluster.query(&format!(
            "SELECT parse_status, parse_error IS NULL FROM {SCHEMA}.files WHERE id = {changed_id}"
        )),
        "success\tt"
    );
    let child_rows = |file: &str| {
        row_versions(&cluster, &format!("= {file}"))
            .lines()
            .map(|line| line.split('\t').next().unwrap().to_string())
            .collect::<Vec<_>>()
    };
    assert_eq!(child_rows(&changed_id), child_rows(&kept_id));

    set_modification_time(&changed, SystemTime::now() - Duration::from_secs(3600));
    scan_into_postgres(&working_directory, &tree, &cluster)
        .assert()
        .success()
        .stdout(contains("scanned=2 changed=1 skipped=1 failed=0"));
    assert_eq!(child_rows(&changed_id), child_rows(&kept_id));
    assert_eq!(row_versions(&cluster, &format!("= {kept_id}")), kept_before);

    let duplicate = cluster.psql_output(&format!(
        "INSERT INTO {SCHEMA}.files (canonical_path, discovered_path, file_name, file_size_bytes, modified_time, parse_timestamp, parser_version, parse_status)
         SELECT canonical_path, discovered_path, file_name, file_size_bytes, modified_time, parse_timestamp, parser_version, parse_status
         FROM {SCHEMA}.files WHERE id = {kept_id}"
    ));
    assert!(!duplicate.status.success());
    assert!(String::from_utf8_lossy(&duplicate.stderr).contains("files_canonical_path_key"));
}

#[test]
fn unparsable_file_is_recorded_and_does_not_stop_the_scan() {
    let cluster = TestCluster::start();
    let (working_directory, tree) = (tempdir().unwrap(), tempdir().unwrap());
    install_fixture(&tree, "good.mzML");
    fs::write(tree.path().join("broken.mzML"), INTERRUPTED_CONVERSION).unwrap();

    scan_into_postgres(&working_directory, &tree, &cluster)
        .assert()
        .success()
        .stdout(contains("scanned=2 changed=2 skipped=0 failed=1"));

    assert_eq!(
        cluster.query(&format!(
            "SELECT file_name, parse_status, COALESCE(parse_error, '') <> '' FROM {SCHEMA}.files ORDER BY file_name"
        )),
        "broken.mzML\tfailed\tt\ngood.mzML\tsuccess\tf"
    );
}

#[test]
fn file_with_many_source_files_is_stored_whole() {
    let cluster = TestCluster::start();
    let (working_directory, tree) = (tempdir().unwrap(), tempdir().unwrap());
    write_fixture_with_source_files(&tree.path().join("merged.mzML"), 9_000);

    scan_into_postgres(&working_directory, &tree, &cluster)
        .assert()
        .success()
        .stdout(contains("scanned=1 changed=1 skipped=0 failed=0"));

    assert_eq!(
        cluster.query(&format!(
            "SELECT count(*), (SELECT source_file_name FROM {SCHEMA}.source_files ORDER BY id DESC LIMIT 1) FROM {SCHEMA}.source_files"
        )),
        "9000\tpart_9000.raw"
    );
}

#[test]
fn flat_view_and_tsv_snapshot_equal_those_of_the_sqlite_store() {
    let cluster = TestCluster::start();
    let (working_directory, tree) = (tempdir().unwrap(), tempdir().unwrap());
    install_fixture(&tree, "a.mzML");
    install_fixture(&tree, "B.mzML");
    fs::write(tree.path().join("broken.mzML"), INTERRUPTED_CONVERSION).unwrap();
    // Identifiers that byte order and a linguistic collation sort differently.
    fs::write(
        tree.path().join("lowercase_ontology.mzML"),
        fs::read_to_string(fixture_path("minimal.mzML"))
            .unwrap()
            .replace("UO", "b")
            .replace("MS:1000569", "a:1000569"),
    )
    .unwrap();
    let sqlite = working_directory.path().join("reference.sqlite");
    let sqlite_snapshot = working_directory.path().join("sqlite.tsv");
    let postgres_snapshot = working_directory.path().join("postgres.tsv");

    scan_into_sqlite(&working_directory, &tree, &sqlite)
        .args([
            "--include-failed",
            "--tsv",
            sqlite_snapshot.to_str().unwrap(),
        ])
        .assert()
        .success();
    scan_into_postgres(&working_directory, &tree, &cluster)
        .args([
            "--include-failed",
            "--tsv",
            postgres_snapshot.to_str().unwrap(),
        ])
        .assert()
        .success();

    let reference = without_parse_timestamp(&sqlite_snapshot);
    assert_eq!(reference.len(), 5);
    assert_eq!(without_parse_timestamp(&postgres_snapshot), reference);

    assert_eq!(
        cluster.query(&format!(
            "SELECT file_name, ontology_curies FROM {SCHEMA}.v_metadata_flat ORDER BY file_path"
        )),
        without_header(&query(
            &sqlite,
            "SELECT file_name, ontology_curies FROM v_metadata_flat ORDER BY file_path"
        ))
    );
}

/// What `mzmlwatcher query` printed below its header line.
fn without_header(lines: &str) -> &str {
    lines.split_once('\n').map_or("", |(_, rows)| rows)
}

/// Rows of a TSV snapshot, header included, with the one column blanked that
/// records when each store parsed the file.
fn without_parse_timestamp(snapshot: &Path) -> Vec<Vec<String>> {
    let text = fs::read_to_string(snapshot).unwrap();
    let mut rows = text
        .lines()
        .map(|line| line.split('\t').map(str::to_string).collect::<Vec<_>>())
        .collect::<Vec<_>>();
    let column = rows[0]
        .iter()
        .position(|name| name == "parse_timestamp")
        .unwrap();
    for row in &mut rows[1..] {
        row[column].clear();
    }
    rows
}

#[test]
fn simultaneous_first_scans_share_one_empty_schema() {
    let cluster = TestCluster::start();
    let (working_directory, tree) = (tempdir().unwrap(), tempdir().unwrap());
    install_fixture(&tree, "a.mzML");
    install_fixture(&tree, "b.mzML");

    let scans = (0..4)
        .map(|_| {
            let mut scan = scan_into_postgres(&working_directory, &tree, &cluster);
            thread::spawn(move || {
                scan.assert().success();
            })
        })
        .collect::<Vec<_>>();
    for scan in scans {
        scan.join().unwrap();
    }

    assert_eq!(
        cluster.query(&format!("SELECT count(*) FROM {SCHEMA}.files")),
        "2"
    );
    assert_eq!(
        cluster.query(&format!("SELECT count(*) FROM {SCHEMA}.runs")),
        "2"
    );
}

#[test]
fn missing_schema_is_named_and_nothing_is_created() {
    let cluster = TestCluster::start();
    let (working_directory, tree) = (tempdir().unwrap(), tempdir().unwrap());
    install_fixture(&tree, "fixture.mzML");

    mzmlwatcher(&working_directory)
        .args([
            "scan",
            tree.path().to_str().unwrap(),
            "--settle-seconds",
            "0",
        ])
        .args([
            "--postgres-url",
            &cluster.url(),
            "--postgres-schema",
            "absent_schema",
        ])
        .assert()
        .failure()
        .stderr(contains("absent_schema"));

    assert_eq!(
        cluster.query(
            "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
             WHERE n.nspname NOT IN ('pg_catalog', 'information_schema', 'pg_toast')"
        ),
        "0"
    );
}

#[test]
fn sqlite_and_postgres_destinations_exclude_each_other() {
    let (working_directory, tree) = (tempdir().unwrap(), tempdir().unwrap());
    let url = format!("postgresql://{ROLE}@127.0.0.1:1/{DATABASE}");

    mzmlwatcher(&working_directory)
        .args([
            "scan",
            tree.path().to_str().unwrap(),
            "--sqlite",
            "inventory.sqlite",
        ])
        .args(["--postgres-url", &url, "--postgres-schema", SCHEMA])
        .assert()
        .failure()
        .stderr(contains("--sqlite").and(contains("--postgres-url")));

    fs::write(
        working_directory.path().join(".env"),
        "MZMLWATCHER_SQLITE=inventory.sqlite\n",
    )
    .unwrap();
    mzmlwatcher(&working_directory)
        .args(["scan", tree.path().to_str().unwrap()])
        .args(["--postgres-url", &url, "--postgres-schema", SCHEMA])
        .assert()
        .failure()
        .stderr(contains("--sqlite").and(contains("--postgres-url")));
    assert!(!working_directory.path().join("inventory.sqlite").exists());
}

#[test]
fn postgres_destination_requires_a_schema() {
    let (working_directory, tree) = (tempdir().unwrap(), tempdir().unwrap());

    mzmlwatcher(&working_directory)
        .args(["scan", tree.path().to_str().unwrap()])
        .args([
            "--postgres-url",
            &format!("postgresql://{ROLE}@127.0.0.1:1/{DATABASE}"),
        ])
        .assert()
        .failure()
        .stderr(contains("--postgres-schema"));
}

/// A running `mzmlwatcher watch` whose log lines arrive on a channel.
struct Watcher {
    process: Child,
    lines: Receiver<String>,
}

impl Watcher {
    fn start(working_directory: &TempDir, tree: &TempDir, cluster: &TestCluster) -> Self {
        let mut command = Command::new(assert_cmd::cargo::cargo_bin("mzmlwatcher"));
        command
            .current_dir(working_directory.path())
            .args([
                "watch",
                tree.path().to_str().unwrap(),
                "--settle-seconds",
                "0",
            ])
            .args([
                "--postgres-url",
                &cluster.url(),
                "--postgres-schema",
                SCHEMA,
            ])
            .env("NO_COLOR", "1")
            .stdin(Stdio::null())
            .stdout(Stdio::piped());
        for variable in INHERITED_DESTINATIONS {
            command.env_remove(variable);
        }
        let mut process = command.spawn().unwrap();
        let output = BufReader::new(process.stdout.take().unwrap());
        let (sender, lines) = mpsc::channel();
        thread::spawn(move || {
            for line in output.lines().map_while(Result::ok) {
                if sender.send(line).is_err() {
                    break;
                }
            }
        });
        Self { process, lines }
    }

    /// Block until the watcher logs a line containing `event`.
    fn await_event(&self, event: &str) {
        let deadline = Instant::now() + Duration::from_secs(120);
        loop {
            let line = self
                .lines
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .unwrap_or_else(|_| panic!("the watcher never logged {event:?}"));
            if line.contains(event) {
                return;
            }
        }
    }
}

impl Drop for Watcher {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

#[test]
fn watch_survives_a_database_restart_without_losing_files() {
    let cluster = TestCluster::start();
    let (working_directory, tree) = (tempdir().unwrap(), tempdir().unwrap());
    install_fixture(&tree, "before.mzML");
    let mut watcher = Watcher::start(&working_directory, &tree, &cluster);
    watcher.await_event("initial scan complete");

    cluster.stop_server();
    install_fixture(&tree, "during.mzML");
    watcher.await_event("PostgreSQL connection lost");
    cluster.start_server();
    watcher.await_event("watch batch processed");

    assert_eq!(
        cluster.query(&format!(
            "SELECT file_name, parse_status FROM {SCHEMA}.files ORDER BY file_name"
        )),
        "before.mzML\tsuccess\nduring.mzML\tsuccess"
    );
    assert!(watcher.process.try_wait().unwrap().is_none());
}
