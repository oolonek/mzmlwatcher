//! Storage interface shared by the SQLite and PostgreSQL stores.

use std::path::Path;

use anyhow::Result;

use crate::config::{Destination, ensure_parent_dir};
use crate::db::Database;
use crate::model::{FileIdentity, ParsedMetadata};
use crate::postgres_store::PostgresStore;

/// Inventory that `scan` and `watch` write to.
pub trait MetadataStore {
    /// Return `true` when the stored fingerprint matches the current file.
    ///
    /// # Errors
    ///
    /// Fails when the store cannot be read.
    fn is_unchanged(&mut self, identity: &FileIdentity) -> Result<bool>;

    /// Insert or replace one file and its child records in one transaction.
    ///
    /// # Errors
    ///
    /// Fails when the store rejects the write. Nothing of the file is then stored.
    fn upsert_metadata(&mut self, metadata: &ParsedMetadata) -> Result<()>;

    /// Insert or replace many parsed files. Unless a store overrides it,
    /// each file gets its own transaction.
    ///
    /// # Errors
    ///
    /// Fails at the first file the store rejects.
    fn upsert_metadata_batch(&mut self, records: &[ParsedMetadata]) -> Result<()> {
        records
            .iter()
            .try_for_each(|metadata| self.upsert_metadata(metadata))
    }

    /// Write the flattened metadata view to a TSV file.
    ///
    /// # Errors
    ///
    /// Fails when the view cannot be read or the file cannot be written.
    fn export_view_to_tsv(&mut self, output_tsv: &Path, include_failed: bool) -> Result<()>;
}

/// Open the store a destination names.
///
/// # Errors
///
/// Fails when the SQLite file cannot be opened, or when PostgreSQL stays
/// unreachable or its schema cannot be prepared.
pub fn open_store(destination: &Destination) -> Result<Box<dyn MetadataStore>> {
    Ok(match destination {
        Destination::Sqlite(path) => {
            ensure_parent_dir(path)?;
            Box::new(Database::open(path)?)
        }
        Destination::Postgres(destination) => Box::new(PostgresStore::connect(destination)?),
    })
}

/// What a store recorded about a file when it last parsed it.
pub(crate) struct StoredFingerprint {
    pub(crate) file_size_bytes: u64,
    pub(crate) modified_time: String,
    pub(crate) checksum: Option<String>,
    pub(crate) parser_version: String,
}

impl StoredFingerprint {
    /// Return `true` when the file on disk is the one this parser version already stored.
    pub(crate) fn matches(&self, identity: &FileIdentity) -> bool {
        self.file_size_bytes == identity.file_size_bytes
            && self.modified_time == identity.modified_time
            && self.checksum == identity.checksum
            && self.parser_version == env!("CARGO_PKG_VERSION")
    }
}
