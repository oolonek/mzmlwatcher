use std::fs;
use std::path::{Path, PathBuf};

use assert_cmd::Command;
use tempfile::TempDir;

pub fn fixture_path(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join(name)
}

pub fn install_fixture(tempdir: &TempDir, file_name: &str) -> PathBuf {
    let source = fixture_path("minimal.mzML");
    let target = tempdir.path().join(file_name);
    fs::copy(source, &target).unwrap();
    target
}

pub fn cargo_bin() -> Command {
    Command::cargo_bin("mzmlwatcher").unwrap()
}

/// Lines that `mzmlwatcher query` prints for a statement, header first.
pub fn query(database: &Path, sql: &str) -> String {
    let output = cargo_bin()
        .current_dir(database.parent().unwrap())
        .args(["query", database.to_str().unwrap(), "--sql", sql])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout)
        .unwrap()
        .trim_end()
        .to_string()
}

/// Write the mzML fixture with `count` entries in its source file list.
pub fn write_fixture_with_source_files(target: &Path, count: usize) {
    let fixture = fs::read_to_string(fixture_path("minimal.mzML")).unwrap();
    let list_start = fixture.find("<sourceFileList").unwrap();
    let list_end = fixture.find("</sourceFileList>").unwrap();
    let entries = (1..=count)
        .map(|number| {
            format!(
                "<sourceFile id=\"RAW{number}\" name=\"part_{number}.raw\" location=\"file:///tmp\"></sourceFile>"
            )
        })
        .collect::<String>();
    fs::write(
        target,
        format!(
            "{}<sourceFileList count=\"{count}\">{entries}{}",
            &fixture[..list_start],
            &fixture[list_end..]
        ),
    )
    .unwrap();
}
