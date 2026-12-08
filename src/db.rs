//! SQLite storage through Diesel.

use std::path::Path;

use anyhow::{Result, anyhow};
use diesel::connection::SimpleConnection;
use diesel::prelude::*;
use diesel_migrations::{EmbeddedMigrations, MigrationHarness, embed_migrations};

use crate::export::export_view_to_tsv;
use crate::model::{FileIdentity, ParsedMetadata};
use crate::queries::sqlite::{stored_fingerprint, write_file};
use crate::schema::pragma_table_info;
use crate::store::MetadataStore;

const MIGRATIONS: EmbeddedMigrations = embed_migrations!("migrations/sqlite");

/// SQLite store in one database file.
pub struct Database {
    connection: SqliteConnection,
}

impl Database {
    /// Open or create the SQLite database and bring its schema up to date.
    ///
    /// # Errors
    ///
    /// Fails when the path is not UTF-8, the file cannot be opened or its schema cannot be migrated.
    pub fn open(path: &Path) -> Result<Self> {
        let path = path
            .to_str()
            .ok_or_else(|| anyhow!("SQLite path {} is not valid UTF-8", path.display()))?;
        let mut connection = SqliteConnection::establish(path)?;
        // SQLite settings exist only as PRAGMA statements.
        connection.batch_execute("PRAGMA busy_timeout = 10000; PRAGMA foreign_keys = ON;")?;
        // A filesystem without shared memory refuses the write-ahead log, and the rollback journal then stays.
        let _ = connection.batch_execute("PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL;");
        add_missing_checksum_column(&mut connection)?;
        connection
            .run_pending_migrations(MIGRATIONS)
            .map_err(anyhow::Error::from_boxed)?;
        Ok(Self { connection })
    }

    /// Borrow the underlying SQLite connection.
    pub fn connection(&mut self) -> &mut SqliteConnection {
        &mut self.connection
    }
}

impl MetadataStore for Database {
    fn is_unchanged(&mut self, identity: &FileIdentity) -> Result<bool> {
        let stored = stored_fingerprint(&mut self.connection, identity)?;
        Ok(stored.is_some_and(|fingerprint| fingerprint.matches(identity)))
    }

    fn upsert_metadata(&mut self, metadata: &ParsedMetadata) -> Result<()> {
        self.connection
            .transaction(|connection| write_file(connection, metadata))?;
        Ok(())
    }

    /// All files share a single transaction.
    fn upsert_metadata_batch(&mut self, records: &[ParsedMetadata]) -> Result<()> {
        self.connection.transaction(|connection| {
            records
                .iter()
                .try_for_each(|metadata| write_file(connection, metadata))
        })?;
        Ok(())
    }

    fn export_view_to_tsv(&mut self, output_tsv: &Path, include_failed: bool) -> Result<()> {
        export_view_to_tsv(&mut self.connection, output_tsv, include_failed)
    }
}

/// Column names of a table or view, in their declared order, and none when it does not exist.
pub(crate) fn column_names(
    connection: &mut SqliteConnection,
    relation: &str,
) -> QueryResult<Vec<String>> {
    pragma_table_info::table
        .filter(pragma_table_info::arg.eq(relation))
        .order(pragma_table_info::cid)
        .select(pragma_table_info::name)
        .load(connection)
}

/// Give `files` its `converted_file_sha1` column when the file predates it.
fn add_missing_checksum_column(connection: &mut SqliteConnection) -> QueryResult<()> {
    let columns = column_names(connection, "files")?;
    if !columns.is_empty() && !columns.iter().any(|name| name == "converted_file_sha1") {
        // SQLite cannot add a column conditionally, so no migration file can hold this statement.
        connection.batch_execute("ALTER TABLE files ADD COLUMN converted_file_sha1 TEXT")?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use tempfile::tempdir;

    use super::Database;
    use crate::fs::now_rfc3339;
    use crate::model::{
        CurieRecord, FileIdentity, FileRecord, OntologyRecord, ParseStatus, ParsedMetadata,
        RunRecord, SpectrumSummary,
    };
    use crate::store::MetadataStore;

    #[test]
    fn dedup_detects_unchanged_identity() {
        let dir = tempdir().unwrap();
        let db_path = dir.path().join("test.sqlite");
        let mut db = Database::open(&db_path).unwrap();
        let metadata = ParsedMetadata {
            file: FileRecord {
                identity: FileIdentity {
                    path: PathBuf::from("/tmp/test.mzML"),
                    canonical_path: "/tmp/test.mzML".to_string(),
                    file_name: "test.mzML".to_string(),
                    file_size_bytes: 123,
                    modified_time: "2024-01-01T00:00:00.000Z".to_string(),
                    checksum: Some("abc".to_string()),
                },
                parse_timestamp: now_rfc3339(),
                parser_version: env!("CARGO_PKG_VERSION").to_string(),
                mzml_version: Some("1.1.0".to_string()),
                converted_file_sha1: Some("def".to_string()),
                status: ParseStatus::Success,
                parse_error: None,
            },
            run: RunRecord {
                spectrum_count: Some(1),
                ms_level_coverage: SpectrumSummary::default().ms_level_coverage(),
                ..RunRecord::default()
            },
            instrument_configs: Vec::new(),
            software: Vec::new(),
            samples: Vec::new(),
            data_processings: Vec::new(),
            source_files: Vec::new(),
            ontologies: vec![OntologyRecord {
                cv_id: "MS".to_string(),
                full_name: Some("Mass spectrometry".to_string()),
                version: Some("1".to_string()),
                uri: Some("https://example.org/ms.obo".to_string()),
            }],
            curies: vec![CurieRecord {
                source_kind: "cv_param".to_string(),
                cv_ref: Some("MS".to_string()),
                accession: "MS:1000569".to_string(),
                name: Some("SHA-1".to_string()),
                ontology_uri: Some("https://example.org/ms.obo".to_string()),
            }],
        };
        db.upsert_metadata(&metadata).unwrap();
        assert!(db.is_unchanged(&metadata.file.identity).unwrap());

        let mut from_older_parser = metadata.clone();
        from_older_parser.file.parser_version = "0.0.0".to_string();
        db.upsert_metadata(&from_older_parser).unwrap();
        assert!(!db.is_unchanged(&metadata.file.identity).unwrap());
    }
}
