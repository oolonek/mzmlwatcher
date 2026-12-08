//! Error types used by `mzmlwatcher`.

use std::path::PathBuf;

use thiserror::Error;

/// Application error variants for internal modules.
#[derive(Debug, Error)]
pub enum AppError {
    /// Filesystem operation failed.
    #[error("filesystem error for {path}: {source}")]
    Filesystem {
        /// Path associated with the failure.
        path: PathBuf,
        /// Underlying IO error.
        #[source]
        source: std::io::Error,
    },

    /// XML parsing failed.
    #[error("xml parsing error for {path}: {message}")]
    Xml {
        /// Path associated with the failure.
        path: PathBuf,
        /// Human-readable error message.
        message: String,
    },

    /// The file holds no `<mzML>` element, as an empty, plain-text or other XML file does.
    #[error("{path} is not an mzML document: no <mzML> element")]
    MissingMzmlElement {
        /// Path associated with the failure.
        path: PathBuf,
    },

    /// mzML validation with `mzdata` failed.
    #[error("mzdata could not read {path}: {message}")]
    MzData {
        /// Path associated with the failure.
        path: PathBuf,
        /// Human-readable error message.
        message: String,
    },

    /// The database refused the connection.
    #[error(transparent)]
    Connection(#[from] diesel::ConnectionError),

    /// The database rejected a statement or dropped the connection.
    #[error(transparent)]
    Query(#[from] diesel::result::Error),

    /// PostgreSQL refused or dropped every connection until the reconnection budget ran out.
    #[error("PostgreSQL stayed unreachable for {seconds} s")]
    DatabaseUnreachable {
        /// Length of the reconnection budget.
        seconds: u64,
        /// Failure of the last attempt.
        #[source]
        source: Box<AppError>,
    },

    /// The tables and the view could not be created in the PostgreSQL schema.
    #[error(
        "could not prepare PostgreSQL schema {schema:?}, which must exist and grant USAGE and CREATE to the connecting role"
    )]
    SchemaPreparation {
        /// Schema named by the caller.
        schema: String,
        /// Failure reported by the migration.
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },
}
