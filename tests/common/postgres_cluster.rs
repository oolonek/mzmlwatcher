//! Throwaway PostgreSQL cluster for the integration tests.
//!
//! Each cluster listens on a Unix socket inside its own temporary directory
//! and is queried through `psql`, the way a consumer of the inventory reads it.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

use tempfile::TempDir;

pub const ROLE: &str = "mzml_inventory";
pub const PASSWORD: &str = "5f2a9c0e7b41d683";
pub const DATABASE: &str = "mapp";
pub const SCHEMA: &str = "mzml_inventory";

const SUPERUSER: &str = "postgres";

pub struct TestCluster {
    root: TempDir,
    binaries: PathBuf,
}

impl TestCluster {
    /// Start a cluster holding database `mapp`, the empty schema
    /// `mzml_inventory` and a password role whose only rights are `CONNECT`
    /// on the database and `USAGE` and `CREATE` on that schema.
    pub fn start() -> Self {
        let cluster = Self {
            root: tempfile::tempdir().unwrap(),
            binaries: binaries_directory(),
        };
        run(Command::new(cluster.binaries.join("initdb"))
            .arg("--pgdata")
            .arg(cluster.data_directory())
            .args(["--username", SUPERUSER, "--auth", "trust", "--no-sync"])
            .args(["--encoding", "UTF8", "--locale", "C"]));
        fs::write(
            cluster.data_directory().join("pg_hba.conf"),
            format!("local all {SUPERUSER} trust\nlocal all all scram-sha-256\n"),
        )
        .unwrap();
        let mut configuration = fs::OpenOptions::new()
            .append(true)
            .open(cluster.data_directory().join("postgresql.conf"))
            .unwrap();
        std::io::Write::write_all(
            &mut configuration,
            format!(
                "listen_addresses = ''\nunix_socket_directories = '{}'\nfsync = off\npassword_encryption = 'scram-sha-256'\n",
                cluster.root.path().display()
            )
            .as_bytes(),
        )
        .unwrap();
        cluster.start_server();
        for statement in [
            format!("CREATE ROLE {ROLE} LOGIN PASSWORD '{PASSWORD}'"),
            // A linguistic default collation, so the tests notice any ordering
            // that silently relies on the locale of the database.
            format!(
                "CREATE DATABASE {DATABASE} TEMPLATE template0 LOCALE_PROVIDER icu ICU_LOCALE 'en-US'"
            ),
            format!("REVOKE ALL ON DATABASE {DATABASE} FROM PUBLIC"),
            format!("GRANT CONNECT ON DATABASE {DATABASE} TO {ROLE}"),
        ] {
            succeed(cluster.psql("postgres", &statement));
        }
        cluster.query("REVOKE ALL ON SCHEMA public FROM PUBLIC");
        cluster.query(&format!("CREATE SCHEMA {SCHEMA}"));
        cluster.query(&format!("GRANT USAGE, CREATE ON SCHEMA {SCHEMA} TO {ROLE}"));
        cluster
    }

    pub fn start_server(&self) {
        let log = self.root.path().join("server.log");
        let status = self
            .pg_ctl()
            .args(["--wait", "--timeout", "60", "--log"])
            .arg(&log)
            .arg("start")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .unwrap();
        assert!(
            status.success(),
            "PostgreSQL did not start: {}",
            fs::read_to_string(log).unwrap_or_default()
        );
    }

    pub fn stop_server(&self) {
        run(self.pg_ctl().args(["--wait", "--mode", "fast", "stop"]));
    }

    /// Connection URL of the restricted role, password included.
    pub fn url(&self) -> String {
        self.url_for(&format!("{ROLE}:{PASSWORD}"))
    }

    /// Run one statement as superuser in database `mapp` and return what
    /// `psql --no-align --tuples-only` prints, with tabs between fields.
    pub fn query(&self, sql: &str) -> String {
        succeed(self.psql(DATABASE, sql))
    }

    /// Run one statement as superuser in database `mapp` without judging it.
    pub fn psql_output(&self, sql: &str) -> Output {
        self.psql(DATABASE, sql)
    }

    fn psql(&self, database: &str, sql: &str) -> Output {
        Command::new(self.binaries.join("psql"))
            .args([
                "--no-psqlrc",
                "--no-align",
                "--tuples-only",
                "--field-separator",
                "\t",
            ])
            .args(["--set", "ON_ERROR_STOP=1", "--command", sql])
            .arg(self.url_for(SUPERUSER).replace(DATABASE, database))
            .output()
            .unwrap()
    }

    fn url_for(&self, credentials: &str) -> String {
        let socket_directory = self.root.path().to_str().unwrap().replace('/', "%2F");
        format!("postgresql://{credentials}@{socket_directory}/{DATABASE}")
    }

    fn data_directory(&self) -> PathBuf {
        self.root.path().join("data")
    }

    fn pg_ctl(&self) -> Command {
        let mut command = Command::new(self.binaries.join("pg_ctl"));
        command.arg("--pgdata").arg(self.data_directory());
        command
    }
}

impl Drop for TestCluster {
    fn drop(&mut self) {
        let _ = self
            .pg_ctl()
            .args(["--wait", "--mode", "immediate", "stop"])
            .output();
    }
}

fn run(command: &mut Command) {
    succeed(command.output().unwrap());
}

fn succeed(output: Output) -> String {
    assert!(
        output.status.success(),
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout)
        .unwrap()
        .trim_end()
        .to_string()
}

/// Directory holding `initdb`, `pg_ctl` and `psql`. Debian and Ubuntu keep
/// the server binaries off `PATH`, under `/usr/lib/postgresql/<version>/bin`.
fn binaries_directory() -> PathBuf {
    let reported = Command::new("pg_config")
        .arg("--bindir")
        .output()
        .ok()
        .map(|output| PathBuf::from(String::from_utf8_lossy(&output.stdout).trim()));
    let packaged = fs::read_dir("/usr/lib/postgresql")
        .into_iter()
        .flatten()
        .flatten()
        .map(|entry| entry.path().join("bin"));
    reported
        .filter(|directory| has_server_binaries(directory))
        .or_else(|| packaged.filter(|directory| has_server_binaries(directory)).max())
        .expect("the PostgreSQL tests need initdb, pg_ctl and psql, reachable through pg_config or /usr/lib/postgresql")
}

fn has_server_binaries(directory: &Path) -> bool {
    ["initdb", "pg_ctl", "psql"]
        .iter()
        .all(|binary| directory.join(binary).is_file())
}
