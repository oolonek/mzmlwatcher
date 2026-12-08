mod common;

use std::fs;
use std::path::Path;

use diesel::connection::SimpleConnection;
use diesel::{Connection, SqliteConnection};
use predicates::str::contains;
use tempfile::tempdir;

use common::{cargo_bin, fixture_path, install_fixture, query, write_fixture_with_source_files};

fn scan(tree: &Path, database: &Path) -> assert_cmd::Command {
    let mut command = cargo_bin();
    command.current_dir(database.parent().unwrap()).args([
        "scan",
        tree.to_str().unwrap(),
        "--sqlite",
        database.to_str().unwrap(),
        "--settle-seconds",
        "0",
    ]);
    command
}

#[test]
fn scan_populates_sqlite_metadata() {
    let tempdir = tempdir().unwrap();
    install_fixture(&tempdir, "fixture.mzML");
    let db_path = tempdir.path().join("metadata.sqlite");

    scan(tempdir.path(), &db_path)
        .assert()
        .success()
        .stdout(contains("scanned=1 changed=1 skipped=0 failed=0"));

    assert_eq!(
        query(
            &db_path,
            "SELECT file_name, instrument_model, sample_name, raw_file_sha1,
                    ontology_links LIKE '%MS=https://raw.githubusercontent.com/HUPO-PSI/psi-ms-CV/master/psi-ms.obo%' AS has_link,
                    ontology_curies LIKE '%MS:1000569%' AS has_curie
             FROM v_metadata_flat"
        ),
        "file_name\tinstrument_model\tsample_name\traw_file_sha1\thas_link\thas_curie\n\
         fixture.mzML\tMS:1002634|Q Exactive Plus\tFixture Sample\t0123456789abcdef0123456789abcdef01234567\t1\t1"
    );
}

#[test]
fn second_scan_of_an_unchanged_tree_skips_every_file() {
    let tempdir = tempdir().unwrap();
    install_fixture(&tempdir, "a.mzML");
    install_fixture(&tempdir, "b.mzML");
    let db_path = tempdir.path().join("metadata.sqlite");
    scan(tempdir.path(), &db_path).assert().success();
    let before = query(
        &db_path,
        "SELECT id, parse_timestamp FROM files ORDER BY id",
    );

    scan(tempdir.path(), &db_path)
        .assert()
        .success()
        .stdout(contains("scanned=2 changed=0 skipped=2 failed=0"));

    assert_eq!(
        query(
            &db_path,
            "SELECT id, parse_timestamp FROM files ORDER BY id"
        ),
        before
    );
}

#[test]
fn changed_file_replaces_its_own_rows() {
    let tempdir = tempdir().unwrap();
    let changed = tempdir.path().join("changed.mzML");
    fs::write(
        &changed,
        "<?xml version=\"1.0\"?><mzML><run id=\"interrupted\"",
    )
    .unwrap();
    let db_path = tempdir.path().join("metadata.sqlite");
    scan(tempdir.path(), &db_path)
        .assert()
        .success()
        .stdout(contains("scanned=1 changed=1 skipped=0 failed=1"));

    fs::copy(fixture_path("minimal.mzML"), &changed).unwrap();
    scan(tempdir.path(), &db_path)
        .assert()
        .success()
        .stdout(contains("scanned=1 changed=1 skipped=0 failed=0"));

    assert_eq!(
        query(
            &db_path,
            "SELECT f.id, f.parse_status, f.parse_error IS NULL AS cleared,
                    (SELECT count(*) FROM runs) AS runs, (SELECT count(*) FROM source_files) AS source_files
             FROM files f"
        ),
        "id\tparse_status\tcleared\truns\tsource_files\n1\tsuccess\t1\t1\t1"
    );
}

#[test]
fn files_that_are_not_mzml_are_recorded_as_failed() {
    let tempdir = tempdir().unwrap();
    install_fixture(&tempdir, "good.mzML");
    fs::write(tempdir.path().join("notes.mzML"), "acquisition notes, not data\n").unwrap();
    fs::write(tempdir.path().join("empty.mzML"), "").unwrap();
    let db_path = tempdir.path().join("metadata.sqlite");

    scan(tempdir.path(), &db_path)
        .assert()
        .success()
        .stdout(contains("scanned=3 changed=3 skipped=0 failed=2"));

    assert_eq!(
        query(
            &db_path,
            "SELECT file_name, parse_status, coalesce(parse_error, '') <> '' AS has_error FROM files ORDER BY file_name"
        ),
        "file_name\tparse_status\thas_error\n\
         empty.mzML\tfailed\t1\n\
         good.mzML\tsuccess\t0\n\
         notes.mzML\tfailed\t1"
    );
}

#[test]
fn file_with_many_source_files_is_stored_whole() {
    let tempdir = tempdir().unwrap();
    write_fixture_with_source_files(&tempdir.path().join("merged.mzML"), 9_000);
    let db_path = tempdir.path().join("metadata.sqlite");

    scan(tempdir.path(), &db_path)
        .assert()
        .success()
        .stdout(contains("scanned=1 changed=1 skipped=0 failed=0"));

    assert_eq!(
        query(
            &db_path,
            "SELECT count(*) AS stored, (SELECT source_file_name FROM source_files ORDER BY id DESC LIMIT 1) AS last FROM source_files"
        ),
        "stored\tlast\n9000\tpart_9000.raw"
    );
}

#[test]
fn inventory_of_the_initial_layout_keeps_working() {
    let tempdir = tempdir().unwrap();
    let tree = tempdir.path().join("tree");
    fs::create_dir(&tree).unwrap();
    fs::copy(fixture_path("minimal.mzML"), tree.join("fixture.mzML")).unwrap();
    let db_path = tempdir.path().join("metadata.sqlite");
    SqliteConnection::establish(db_path.to_str().unwrap())
        .unwrap()
        .batch_execute(include_str!("fixtures/initial_layout.sql"))
        .unwrap();

    scan(&tree, &db_path)
        .assert()
        .success()
        .stdout(contains("scanned=1 changed=1 skipped=0 failed=0"));

    assert_eq!(
        query(
            &db_path,
            "SELECT file_name, acquisition_date, instrument_model, spectrum_count, converted_file_sha1, ontology_curies <> '' AS has_curies
             FROM v_metadata_flat ORDER BY file_name"
        ),
        "file_name\tacquisition_date\tinstrument_model\tspectrum_count\tconverted_file_sha1\thas_curies\n\
         first_run.mzML\t2024-03-01T09:30:00Z\tMS:1002523|Q Exactive HF\t12\t\t0\n\
         fixture.mzML\t2024-01-02T03:04:05Z\tMS:1002634|Q Exactive Plus\t1\t\t1"
    );
}

#[test]
fn export_tsv_writes_stable_header() {
    let tempdir = tempdir().unwrap();
    install_fixture(&tempdir, "fixture.mzML");
    let db_path = tempdir.path().join("metadata.sqlite");
    let tsv_path = tempdir.path().join("metadata.tsv");
    scan(tempdir.path(), &db_path).assert().success();

    cargo_bin()
        .current_dir(tempdir.path())
        .args([
            "export-tsv",
            db_path.to_str().unwrap(),
            tsv_path.to_str().unwrap(),
        ])
        .assert()
        .success();

    let expected_header = concat!(
        "file_path\tfile_name\tfile_size_bytes\tmodified_time\tchecksum\tconverted_file_sha1\t",
        "parse_timestamp\tparser_version\tmzml_version\tparse_status\tparse_error\trun_id\t",
        "acquisition_date\tdefault_instrument_configuration_ref\tdefault_source_file_ref\t",
        "sample_ref\tnative_id_format\tpolarity\tms_level_coverage\tspectrum_count\t",
        "chromatogram_count\tsignal_continuity\tsample_name\tinstrument_model\t",
        "ionization_source\tanalyzer\tdetector\tsoftware_names\tsoftware_versions\t",
        "data_processing_ids\tprocessing_actions\tsource_file_names\tsource_file_paths\t",
        "raw_file_sha1\tontology_links"
    );
    let exported = fs::read_to_string(tsv_path).unwrap();
    let mut lines = exported.lines();
    assert_eq!(lines.next().unwrap(), expected_header);
    let row = lines.next().unwrap().split('\t').collect::<Vec<_>>();
    assert_eq!(row[1], "fixture.mzML");
    assert_eq!(row[19], "1");
    assert_eq!(row[23], "MS:1002634|Q Exactive Plus");
    assert_eq!(lines.next(), None);
}

#[test]
fn export_tsv_leaves_failed_files_out_unless_asked() {
    let tempdir = tempdir().unwrap();
    install_fixture(&tempdir, "good.mzML");
    fs::write(
        tempdir.path().join("broken.mzML"),
        "<?xml version=\"1.0\"?><mzML><run id=\"interrupted\"",
    )
    .unwrap();
    let db_path = tempdir.path().join("metadata.sqlite");
    let tsv_path = tempdir.path().join("metadata.tsv");
    scan(tempdir.path(), &db_path).assert().success();
    let exported_names = |arguments: &[&str]| {
        cargo_bin()
            .current_dir(tempdir.path())
            .args([
                "export-tsv",
                db_path.to_str().unwrap(),
                tsv_path.to_str().unwrap(),
            ])
            .args(arguments)
            .assert()
            .success();
        fs::read_to_string(&tsv_path)
            .unwrap()
            .lines()
            .skip(1)
            .map(|line| line.split('\t').nth(1).unwrap().to_string())
            .collect::<Vec<_>>()
    };

    assert_eq!(exported_names(&[]), ["good.mzML"]);
    assert_eq!(
        exported_names(&["--include-failed"]),
        ["broken.mzML", "good.mzML"]
    );
}

#[test]
fn query_prints_tabular_output() {
    let tempdir = tempdir().unwrap();
    install_fixture(&tempdir, "fixture.mzML");
    let db_path = tempdir.path().join("metadata.sqlite");
    scan(tempdir.path(), &db_path).assert().success();

    assert_eq!(
        query(
            &db_path,
            "SELECT file_name, instrument_model FROM v_metadata_flat ORDER BY file_name;"
        ),
        "file_name\tinstrument_model\nfixture.mzML\tMS:1002634|Q Exactive Plus"
    );
}

#[test]
fn query_prints_the_header_of_an_empty_result() {
    let tempdir = tempdir().unwrap();
    let db_path = tempdir.path().join("metadata.sqlite");

    assert_eq!(
        query(
            &db_path,
            "SELECT file_name, file_size_bytes AS bytes FROM files"
        ),
        "file_name\tbytes"
    );
}

#[test]
fn query_renders_null_numbers_text_and_blobs() {
    let tempdir = tempdir().unwrap();
    let db_path = tempdir.path().join("metadata.sqlite");

    assert_eq!(
        query(
            &db_path,
            "WITH cell AS (SELECT NULL AS missing, 42 AS whole, 1.5 AS real, 'a\tb' AS text, x'00ff' AS bytes) SELECT * FROM cell"
        ),
        "missing\twhole\treal\ttext\tbytes\n\t42\t1.5\t\"a\tb\"\t00ff"
    );
}

#[test]
fn query_refuses_statements_that_write() {
    let tempdir = tempdir().unwrap();
    install_fixture(&tempdir, "fixture.mzML");
    let db_path = tempdir.path().join("metadata.sqlite");
    scan(tempdir.path(), &db_path).assert().success();

    for statement in [
        "DELETE FROM files",
        "WITH doomed AS (SELECT id FROM files) DELETE FROM files WHERE id IN (SELECT id FROM doomed)",
        "SELECT 1; DELETE FROM files",
    ] {
        cargo_bin()
            .current_dir(tempdir.path())
            .args(["query", db_path.to_str().unwrap(), "--sql", statement])
            .assert()
            .failure();
    }

    assert_eq!(
        query(&db_path, "SELECT count(*) AS files FROM files"),
        "files\n1"
    );
}

#[test]
fn schema_prints_the_tables_and_the_view() {
    let tempdir = tempdir().unwrap();

    cargo_bin()
        .current_dir(tempdir.path())
        .args([
            "schema",
            tempdir.path().join("metadata.sqlite").to_str().unwrap(),
        ])
        .assert()
        .success()
        .stdout(contains("CREATE TABLE IF NOT EXISTS curies"))
        .stdout(contains("CREATE VIEW v_metadata_flat"));
}

#[test]
fn scan_and_export_use_dotenv_defaults() {
    let tempdir = tempdir().unwrap();
    let scan_dir = tempdir.path().join("input");
    let output_dir = tempdir.path().join("output");
    fs::create_dir_all(&scan_dir).unwrap();
    fs::copy(fixture_path("minimal.mzML"), scan_dir.join("fixture.mzML")).unwrap();
    fs::write(
        tempdir.path().join(".env"),
        format!(
            "MZMLWATCHER_SCAN_DIR={}\nMZMLWATCHER_OUTPUT_DIR={}\n",
            scan_dir.display(),
            output_dir.display()
        ),
    )
    .unwrap();

    cargo_bin()
        .current_dir(tempdir.path())
        .args(["scan", "--settle-seconds", "0"])
        .assert()
        .success()
        .stdout(contains("scanned=1 changed=1 skipped=0 failed=0"));

    let db_path = output_dir.join("mzmlwatcher.sqlite");
    let tsv_path = output_dir.join("mzmlwatcher.tsv");
    assert!(db_path.exists());
    assert!(tsv_path.exists());

    cargo_bin()
        .current_dir(tempdir.path())
        .args(["export-tsv"])
        .assert()
        .success();

    let exported = fs::read_to_string(tsv_path).unwrap();
    assert!(exported.contains("fixture.mzML"));
}
