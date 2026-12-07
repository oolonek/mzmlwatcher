//! PostgreSQL storage through Diesel, with migrations, typed upserts and reconnection.
//!
//! Every operation of [`MetadataStore`](crate::store::MetadataStore) runs against one connection that the
//! store replaces when the server drops it. The table lists what happens to
//! each event in each situation of the store.
//!
//! ```text
//! event / job                         starting             connected               reconnecting             budget spent
//! connection attempt fails            retry after 2 s      -                       retry after 2 s          exit with error
//! schema missing or CREATE refused    exit with error      -                       -                        -
//! connection lost while migrating     exit with error      -                       -                        -
//! fingerprint lookup                  -                    serve                   hold, replay             exit with error
//! write of one file                   -                    serve                   hold, replay whole       exit with error
//! TSV snapshot query                  -                    serve                   hold, replay whole       exit with error
//! operation fails, server answered    -                    exit with error         exit with error          -
//! operation fails, connection gone    -                    go to reconnecting      stay, budget not reset   -
//! lock not granted within 60 s        exit with error      exit with error         -                        -
//! file event from the watcher         queued by the caller served by the caller    queued by the caller     lost with the process
//! ```
//!
//! The budget is five minutes per operation, counted from the first loss on a
//! monotonic clock. A file event lost with the process is found again by the
//! initial scan of the next start, because that scan compares every file with
//! its stored fingerprint.
//!
//! A new connection invalidates the session settings, which
//! `open_session` applies again, and the transaction in flight, which the
//! server rolls back. Replaying a write whose commit was acknowledged late is
//! safe, since a write replaces the rows of its file.

use std::path::Path;
use std::thread;
use std::time::{Duration, Instant};

use anyhow::Result;
use csv::WriterBuilder;
use diesel::prelude::*;
use diesel::result::{DatabaseErrorKind, Error as QueryError};
use diesel::upsert::excluded;
use diesel_migrations::{EmbeddedMigrations, MigrationHarness, embed_migrations};
use serde::Serialize;
use tracing::{info, warn};

use crate::config::PostgresDestination;
use crate::error::AppError;
use crate::export::EXPORT_COLUMNS;
use crate::model::{FileIdentity, ParsedMetadata, RunRecord};
use crate::postgres_schema::{
    curies, data_processings, files, instrument_configs, ontologies, pg_advisory_xact_lock,
    quote_ident, runs, samples, set_config, software, source_files, v_metadata_flat,
};
use crate::store::{MetadataStore, StoredFingerprint};

const MIGRATIONS: EmbeddedMigrations = embed_migrations!("migrations");

const RECONNECT_BUDGET: Duration = Duration::from_secs(300);
const RECONNECT_INTERVAL: Duration = Duration::from_secs(2);
const LOCK_TIMEOUT: &str = "60s";
const MIGRATION_LOCK_KEY: i64 = 0x6D7A_6D6C;

// PostgreSQL accepts 65 535 bind values per statement and the widest child
// table binds eight per row.
const INSERT_CHUNK_ROWS: usize = 8_000;

// Without these libpq waits without limit on a connection attempt and two hours on a vanished peer.
const DEFAULT_PARAMETERS: [(&str, &str); 5] = [
    ("connect_timeout", "10"),
    ("keepalives_idle", "30"),
    ("keepalives_interval", "10"),
    ("keepalives_count", "3"),
    ("tcp_user_timeout", "30000"),
];

/// PostgreSQL store writing into one schema.
pub struct PostgresStore {
    connection_string: String,
    schema: String,
    connection: PgConnection,
}

impl PostgresStore {
    /// Connect, select the schema and create the tables and the view it lacks.
    ///
    /// # Errors
    ///
    /// Fails when PostgreSQL stays unreachable for five minutes, or when the
    /// schema does not exist or refuses `USAGE` or `CREATE` to the role.
    pub fn connect(destination: &PostgresDestination) -> Result<Self, AppError> {
        let connection_string = with_default_parameters(destination.url.as_str());
        let mut connection = open_session(
            &connection_string,
            &destination.schema,
            Instant::now() + RECONNECT_BUDGET,
        )?;
        migrate(&mut connection).map_err(|source| AppError::PostgresSchema {
            schema: destination.schema.clone(),
            source,
        })?;
        Ok(Self {
            connection_string,
            schema: destination.schema.clone(),
            connection,
        })
    }

    /// Run an operation, replacing the connection and replaying the operation
    /// whenever the server dropped it.
    fn with_retry<T>(
        &mut self,
        mut operation: impl FnMut(&mut PgConnection) -> QueryResult<T>,
    ) -> Result<T, AppError> {
        let mut deadline = None;
        loop {
            let loss = match operation(&mut self.connection) {
                Ok(value) => return Ok(value),
                Err(error) if is_connection_loss(&error) => error,
                Err(error) => return Err(error.into()),
            };
            warn!("PostgreSQL connection lost, reconnecting: {loss}");
            let deadline = *deadline.get_or_insert_with(|| Instant::now() + RECONNECT_BUDGET);
            if Instant::now() >= deadline {
                return Err(unreachable_error(loss.into()));
            }
            // Backoff, which also paces a server that accepts connections and then drops them.
            thread::sleep(RECONNECT_INTERVAL);
            self.connection = open_session(&self.connection_string, &self.schema, deadline)?;
            info!("PostgreSQL connection restored");
        }
    }
}

impl MetadataStore for PostgresStore {
    fn is_unchanged(&mut self, identity: &FileIdentity) -> Result<bool> {
        let stored = self.with_retry(|connection| {
            files::table
                .filter(files::canonical_path.eq(&identity.canonical_path))
                .select((
                    files::file_size_bytes,
                    files::modified_time,
                    files::checksum,
                    files::parser_version,
                ))
                .first::<(i64, String, Option<String>, String)>(connection)
                .optional()
        })?;
        let Some((file_size_bytes, modified_time, checksum, parser_version)) = stored else {
            return Ok(false);
        };
        let fingerprint = StoredFingerprint {
            file_size_bytes: u64::try_from(file_size_bytes)?,
            modified_time,
            checksum,
            parser_version,
        };
        Ok(fingerprint.matches(identity))
    }

    fn upsert_metadata(&mut self, metadata: &ParsedMetadata) -> Result<()> {
        self.with_retry(|connection| {
            connection.transaction(|connection| write_file(connection, metadata))
        })?;
        Ok(())
    }

    fn export_view_to_tsv(&mut self, output_tsv: &Path, include_failed: bool) -> Result<()> {
        let rows = self.with_retry(|connection| {
            let mut query = v_metadata_flat::table
                .select(FlatRow::as_select())
                .order(v_metadata_flat::file_path)
                .into_boxed();
            if !include_failed {
                query = query.filter(v_metadata_flat::parse_status.eq("success"));
            }
            query.load(connection)
        })?;
        let mut writer = WriterBuilder::new()
            .delimiter(b'\t')
            .has_headers(false)
            .from_path(output_tsv)?;
        writer.write_record(EXPORT_COLUMNS)?;
        for row in &rows {
            writer.serialize(row)?;
        }
        writer.flush()?;
        Ok(())
    }
}

/// One row of `v_metadata_flat`, with the columns and the order of [`EXPORT_COLUMNS`].
#[derive(Queryable, Selectable, Serialize)]
#[diesel(table_name = v_metadata_flat)]
#[diesel(check_for_backend(diesel::pg::Pg))]
struct FlatRow {
    file_path: String,
    file_name: String,
    file_size_bytes: i64,
    modified_time: String,
    checksum: String,
    converted_file_sha1: String,
    parse_timestamp: String,
    parser_version: String,
    mzml_version: String,
    parse_status: String,
    parse_error: String,
    run_id: String,
    acquisition_date: String,
    default_instrument_configuration_ref: String,
    default_source_file_ref: String,
    sample_ref: String,
    native_id_format: String,
    polarity: String,
    ms_level_coverage: String,
    spectrum_count: String,
    chromatogram_count: String,
    signal_continuity: String,
    sample_name: String,
    instrument_model: String,
    ionization_source: String,
    analyzer: String,
    detector: String,
    software_names: String,
    software_versions: String,
    data_processing_ids: String,
    processing_actions: String,
    source_file_names: String,
    source_file_paths: String,
    raw_file_sha1: String,
    ontology_links: String,
}

/// Complete a libpq connection string, URI or keyword form, with the bounds of [`DEFAULT_PARAMETERS`].
fn with_default_parameters(connection_string: &str) -> String {
    let is_uri = ["postgresql://", "postgres://"]
        .iter()
        .any(|scheme| connection_string.starts_with(scheme));
    let mut complete = connection_string.to_string();
    for (name, value) in DEFAULT_PARAMETERS {
        if complete.contains(&format!("{name}=")) {
            continue;
        }
        complete.push(match (is_uri, complete.contains('?')) {
            (false, _) => ' ',
            (true, false) => '?',
            (true, true) => '&',
        });
        complete.push_str(name);
        complete.push('=');
        complete.push_str(value);
    }
    complete
}

/// Connect and apply the session settings, trying again every two seconds
/// until the deadline while the server refuses or drops the connection.
fn open_session(
    connection_string: &str,
    schema: &str,
    deadline: Instant,
) -> Result<PgConnection, AppError> {
    loop {
        let failure = match try_open_session(connection_string, schema) {
            Ok(connection) => return Ok(connection),
            Err(AppError::Postgres(error)) if !is_connection_loss(&error) => {
                return Err(error.into());
            }
            Err(failure) => failure,
        };
        if Instant::now() >= deadline {
            return Err(unreachable_error(failure));
        }
        warn!(
            "PostgreSQL unreachable, next attempt in {} s: {failure}",
            RECONNECT_INTERVAL.as_secs()
        );
        // Reconnection backoff.
        thread::sleep(RECONNECT_INTERVAL);
    }
}

fn try_open_session(connection_string: &str, schema: &str) -> Result<PgConnection, AppError> {
    let mut connection = PgConnection::establish(connection_string)?;
    diesel::select((
        set_config("search_path", quote_ident(schema), false),
        set_config("lock_timeout", LOCK_TIMEOUT, false),
    ))
    .execute(&mut connection)?;
    Ok(connection)
}

fn unreachable_error(source: AppError) -> AppError {
    AppError::PostgresUnreachable {
        seconds: RECONNECT_BUDGET.as_secs(),
        source: Box::new(source),
    }
}

/// Apply the pending migrations under an advisory lock, so processes that start together on an empty schema take turns.
fn migrate(connection: &mut PgConnection) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    connection.transaction(|connection| {
        diesel::select(pg_advisory_xact_lock(MIGRATION_LOCK_KEY)).execute(connection)?;
        connection.run_pending_migrations(MIGRATIONS)?;
        Ok(())
    })
}

fn is_connection_loss(error: &QueryError) -> bool {
    match error {
        QueryError::DatabaseError(
            DatabaseErrorKind::ClosedConnection | DatabaseErrorKind::UnableToSendCommand,
            _,
        )
        | QueryError::BrokenTransactionManager => true,
        QueryError::RollbackErrorOnCommit {
            rollback_error,
            commit_error,
        } => is_connection_loss(rollback_error) || is_connection_loss(commit_error),
        _ => false,
    }
}

fn to_bigint(value: u64) -> QueryResult<i64> {
    i64::try_from(value).map_err(|error| QueryError::SerializationError(Box::new(error)))
}

fn join(values: &[String]) -> String {
    values.join("; ")
}

/// Insert or update the row of a file and replace all its child rows.
fn write_file(connection: &mut PgConnection, metadata: &ParsedMetadata) -> QueryResult<()> {
    let file = &metadata.file;
    let discovered_path = file.identity.path.to_string_lossy();
    let file_id = diesel::insert_into(files::table)
        .values((
            files::canonical_path.eq(&file.identity.canonical_path),
            files::discovered_path.eq(discovered_path.as_ref()),
            files::file_name.eq(&file.identity.file_name),
            files::file_size_bytes.eq(to_bigint(file.identity.file_size_bytes)?),
            files::modified_time.eq(&file.identity.modified_time),
            files::checksum.eq(&file.identity.checksum),
            files::parse_timestamp.eq(&file.parse_timestamp),
            files::parser_version.eq(&file.parser_version),
            files::mzml_version.eq(&file.mzml_version),
            files::converted_file_sha1.eq(&file.converted_file_sha1),
            files::parse_status.eq(file.status.as_str()),
            files::parse_error.eq(&file.parse_error),
        ))
        .on_conflict(files::canonical_path)
        .do_update()
        .set((
            files::discovered_path.eq(excluded(files::discovered_path)),
            files::file_name.eq(excluded(files::file_name)),
            files::file_size_bytes.eq(excluded(files::file_size_bytes)),
            files::modified_time.eq(excluded(files::modified_time)),
            files::checksum.eq(excluded(files::checksum)),
            files::parse_timestamp.eq(excluded(files::parse_timestamp)),
            files::parser_version.eq(excluded(files::parser_version)),
            files::mzml_version.eq(excluded(files::mzml_version)),
            files::converted_file_sha1.eq(excluded(files::converted_file_sha1)),
            files::parse_status.eq(excluded(files::parse_status)),
            files::parse_error.eq(excluded(files::parse_error)),
        ))
        .returning(files::id)
        .get_result::<i64>(connection)?;

    diesel::delete(runs::table.filter(runs::file_id.eq(file_id))).execute(connection)?;
    diesel::delete(instrument_configs::table.filter(instrument_configs::file_id.eq(file_id)))
        .execute(connection)?;
    diesel::delete(software::table.filter(software::file_id.eq(file_id))).execute(connection)?;
    diesel::delete(samples::table.filter(samples::file_id.eq(file_id))).execute(connection)?;
    diesel::delete(data_processings::table.filter(data_processings::file_id.eq(file_id)))
        .execute(connection)?;
    diesel::delete(source_files::table.filter(source_files::file_id.eq(file_id)))
        .execute(connection)?;
    diesel::delete(ontologies::table.filter(ontologies::file_id.eq(file_id)))
        .execute(connection)?;
    diesel::delete(curies::table.filter(curies::file_id.eq(file_id))).execute(connection)?;

    let run = &metadata.run;
    if *run != RunRecord::default() {
        diesel::insert_into(runs::table)
            .values((
                runs::file_id.eq(file_id),
                runs::run_id.eq(&run.run_id),
                runs::start_time_stamp.eq(&run.start_time_stamp),
                runs::default_instrument_configuration_ref
                    .eq(&run.default_instrument_configuration_ref),
                runs::default_source_file_ref.eq(&run.default_source_file_ref),
                runs::sample_ref.eq(&run.sample_ref),
                runs::native_id_format.eq(&run.native_id_format),
                runs::polarity.eq(&run.polarity),
                runs::ms_level_coverage.eq(&run.ms_level_coverage),
                runs::spectrum_count.eq(run.spectrum_count.map(to_bigint).transpose()?),
                runs::chromatogram_count.eq(run.chromatogram_count.map(to_bigint).transpose()?),
                runs::signal_continuity.eq(&run.signal_continuity),
            ))
            .execute(connection)?;
    }

    let rows = metadata
        .instrument_configs
        .iter()
        .map(|record| {
            (
                instrument_configs::file_id.eq(file_id),
                instrument_configs::instrument_configuration_id.eq(&record.id),
                instrument_configs::instrument_model.eq(&record.model),
                instrument_configs::ionization_source.eq(join(&record.ionization_sources)),
                instrument_configs::analyzer.eq(join(&record.analyzers)),
                instrument_configs::detector.eq(join(&record.detectors)),
                instrument_configs::important_cv_terms.eq(join(&record.important_cv_terms)),
            )
        })
        .collect::<Vec<_>>();
    for chunk in rows.chunks(INSERT_CHUNK_ROWS) {
        diesel::insert_into(instrument_configs::table)
            .values(chunk)
            .execute(connection)?;
    }

    let rows = metadata
        .software
        .iter()
        .map(|record| {
            (
                software::file_id.eq(file_id),
                software::software_id.eq(&record.id),
                software::software_name.eq(&record.name),
                software::software_version.eq(&record.version),
                software::important_cv_terms.eq(join(&record.important_cv_terms)),
            )
        })
        .collect::<Vec<_>>();
    for chunk in rows.chunks(INSERT_CHUNK_ROWS) {
        diesel::insert_into(software::table)
            .values(chunk)
            .execute(connection)?;
    }

    let rows = metadata
        .samples
        .iter()
        .map(|record| {
            (
                samples::file_id.eq(file_id),
                samples::sample_id.eq(&record.id),
                samples::sample_name.eq(&record.name),
                samples::important_cv_terms.eq(join(&record.important_cv_terms)),
            )
        })
        .collect::<Vec<_>>();
    for chunk in rows.chunks(INSERT_CHUNK_ROWS) {
        diesel::insert_into(samples::table)
            .values(chunk)
            .execute(connection)?;
    }

    let rows = metadata
        .data_processings
        .iter()
        .map(|record| {
            (
                data_processings::file_id.eq(file_id),
                data_processings::data_processing_id.eq(&record.id),
                data_processings::software_ref.eq(&record.software_ref),
                data_processings::processing_actions.eq(join(&record.processing_actions)),
            )
        })
        .collect::<Vec<_>>();
    for chunk in rows.chunks(INSERT_CHUNK_ROWS) {
        diesel::insert_into(data_processings::table)
            .values(chunk)
            .execute(connection)?;
    }

    let rows = metadata
        .source_files
        .iter()
        .map(|record| {
            (
                source_files::file_id.eq(file_id),
                source_files::source_file_id.eq(&record.id),
                source_files::source_file_name.eq(&record.name),
                source_files::source_file_location.eq(&record.location),
                source_files::native_id_format.eq(&record.native_id_format),
                source_files::file_format.eq(&record.file_format),
                source_files::checksum_sha1.eq(&record.checksum_sha1),
                source_files::important_cv_terms.eq(join(&record.important_cv_terms)),
            )
        })
        .collect::<Vec<_>>();
    for chunk in rows.chunks(INSERT_CHUNK_ROWS) {
        diesel::insert_into(source_files::table)
            .values(chunk)
            .execute(connection)?;
    }

    let rows = metadata
        .ontologies
        .iter()
        .map(|record| {
            (
                ontologies::file_id.eq(file_id),
                ontologies::cv_id.eq(&record.cv_id),
                ontologies::full_name.eq(&record.full_name),
                ontologies::version.eq(&record.version),
                ontologies::uri.eq(&record.uri),
            )
        })
        .collect::<Vec<_>>();
    for chunk in rows.chunks(INSERT_CHUNK_ROWS) {
        diesel::insert_into(ontologies::table)
            .values(chunk)
            .execute(connection)?;
    }

    let rows = metadata
        .curies
        .iter()
        .map(|record| {
            (
                curies::file_id.eq(file_id),
                curies::source_kind.eq(&record.source_kind),
                curies::cv_ref.eq(&record.cv_ref),
                curies::accession.eq(&record.accession),
                curies::term_name.eq(&record.name),
                curies::ontology_uri.eq(&record.ontology_uri),
            )
        })
        .collect::<Vec<_>>();
    for chunk in rows.chunks(INSERT_CHUNK_ROWS) {
        diesel::insert_into(curies::table)
            .values(chunk)
            .execute(connection)?;
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::with_default_parameters;

    #[test]
    fn bounds_are_appended_to_a_uri_without_parameters() {
        assert_eq!(
            with_default_parameters("postgresql://role@127.0.0.1:5440/mapp"),
            "postgresql://role@127.0.0.1:5440/mapp?connect_timeout=10&keepalives_idle=30&keepalives_interval=10&keepalives_count=3&tcp_user_timeout=30000"
        );
    }

    #[test]
    fn parameters_of_the_caller_are_kept() {
        assert_eq!(
            with_default_parameters("postgres://role@host/mapp?connect_timeout=3&sslmode=disable"),
            "postgres://role@host/mapp?connect_timeout=3&sslmode=disable&keepalives_idle=30&keepalives_interval=10&keepalives_count=3&tcp_user_timeout=30000"
        );
    }

    #[test]
    fn bounds_are_appended_to_a_keyword_string() {
        assert_eq!(
            with_default_parameters("host=/run/postgresql dbname=mapp keepalives_idle=5"),
            "host=/run/postgresql dbname=mapp keepalives_idle=5 connect_timeout=10 keepalives_interval=10 keepalives_count=3 tcp_user_timeout=30000"
        );
    }
}
