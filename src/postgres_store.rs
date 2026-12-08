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
//! operation fails, connection alive   -                    exit with error         exit with error          -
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
use diesel::prelude::*;
use diesel::result::{DatabaseErrorKind, Error as QueryError};
use diesel_migrations::{EmbeddedMigrations, MigrationHarness, embed_migrations};
use tracing::{info, warn};

use crate::config::PostgresDestination;
use crate::error::AppError;
use crate::export::write_flat_rows;
use crate::model::{FileIdentity, ParsedMetadata};
use crate::queries::postgres::{flat_rows, stored_fingerprint, write_file};
use crate::schema::{pg_advisory_xact_lock, quote_ident, set_config};
use crate::store::MetadataStore;

const MIGRATIONS: EmbeddedMigrations = embed_migrations!("migrations/postgres");

const RECONNECT_BUDGET: Duration = Duration::from_secs(300);
const RECONNECT_INTERVAL: Duration = Duration::from_secs(2);
const LOCK_TIMEOUT: &str = "60s";
const MIGRATION_LOCK_KEY: i64 = 0x6D7A_6D6C;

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
        migrate(&mut connection).map_err(|source| AppError::SchemaPreparation {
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
                Err(error) if is_connection_loss(&error, &self.connection) => error,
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
        let stored = self.with_retry(|connection| stored_fingerprint(connection, identity))?;
        Ok(stored.is_some_and(|fingerprint| fingerprint.matches(identity)))
    }

    fn upsert_metadata(&mut self, metadata: &ParsedMetadata) -> Result<()> {
        self.with_retry(|connection| {
            connection.transaction(|connection| write_file(connection, metadata))
        })?;
        Ok(())
    }

    fn export_view_to_tsv(&mut self, output_tsv: &Path, include_failed: bool) -> Result<()> {
        let rows = self.with_retry(|connection| flat_rows(connection, include_failed))?;
        write_flat_rows(&rows, output_tsv)
    }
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
            Err(failure @ AppError::Query(_)) => return Err(failure),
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
    let configured = diesel::select((
        set_config("search_path", quote_ident(schema), false),
        set_config("lock_timeout", LOCK_TIMEOUT, false),
    ))
    .execute(&mut connection);
    match configured {
        Ok(_) => Ok(connection),
        Err(error) if is_connection_loss(&error, &connection) => Err(AppError::Connection(
            ConnectionError::CouldntSetupConfiguration(error),
        )),
        Err(error) => Err(error.into()),
    }
}

fn unreachable_error(source: AppError) -> AppError {
    AppError::DatabaseUnreachable {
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

/// Whether an error means the server is gone, as opposed to a statement the server or libpq refused.
fn is_connection_loss(error: &QueryError, connection: &PgConnection) -> bool {
    match error {
        QueryError::DatabaseError(DatabaseErrorKind::ClosedConnection, _) => true,
        // libpq also fails to send what it refuses itself, such as too many
        // parameters. It forgets the server version only when the connection is bad.
        QueryError::DatabaseError(DatabaseErrorKind::UnableToSendCommand, _)
        | QueryError::BrokenTransactionManager => connection.version().is_err(),
        QueryError::RollbackErrorOnCommit {
            rollback_error,
            commit_error,
        } => {
            is_connection_loss(rollback_error, connection)
                || is_connection_loss(commit_error, connection)
        }
        _ => false,
    }
}

#[cfg(test)]
#[expect(
    dead_code,
    reason = "the integration tests use the rest of this harness"
)]
#[path = "../tests/common/postgres_cluster.rs"]
mod postgres_cluster;

#[cfg(test)]
mod tests {
    use diesel::prelude::*;
    use diesel::result::{DatabaseErrorKind, Error as QueryError};

    use super::postgres_cluster::{SCHEMA, TestCluster};
    use super::{PostgresStore, is_connection_loss, try_open_session, with_default_parameters};
    use crate::config::PostgresDestination;
    use crate::error::AppError;
    use crate::schema::source_files;

    #[test]
    fn statement_that_libpq_refuses_to_send_fails_without_reconnecting() {
        let cluster = TestCluster::start();
        let mut store = PostgresStore::connect(&PostgresDestination {
            url: cluster.url().parse().unwrap(),
            schema: SCHEMA.to_string(),
        })
        .unwrap();
        // 72 000 bind values, above the 65 535 one statement can carry.
        let rows = (0..9_000)
            .map(|number| {
                (
                    source_files::file_id.eq(1_i64),
                    source_files::source_file_id.eq(format!("RAW{number}")),
                    source_files::source_file_name.eq("part.raw"),
                    source_files::source_file_location.eq("file:///tmp"),
                    source_files::native_id_format.eq("MS:1000768"),
                    source_files::file_format.eq("MS:1000563"),
                    source_files::checksum_sha1.eq("0123"),
                    source_files::important_cv_terms.eq(""),
                )
            })
            .collect::<Vec<_>>();

        let result = store.with_retry(|connection| {
            diesel::insert_into(source_files::table)
                .values(&rows)
                .execute(connection)
        });

        assert!(
            matches!(
                result,
                Err(AppError::Query(QueryError::DatabaseError(
                    DatabaseErrorKind::UnableToSendCommand,
                    _
                )))
            ),
            "{result:?}"
        );
    }

    #[test]
    fn failed_send_on_a_stopped_server_counts_as_a_lost_connection() {
        let cluster = TestCluster::start();
        let mut connection = try_open_session(&cluster.url(), SCHEMA).unwrap();
        cluster.stop_server();

        let failure = diesel::select(diesel::dsl::now)
            .execute(&mut connection)
            .unwrap_err();

        assert!(is_connection_loss(&failure, &connection), "{failure:?}");
        let failed_send = QueryError::DatabaseError(
            DatabaseErrorKind::UnableToSendCommand,
            Box::new(String::from("could not send data to server")),
        );
        assert!(is_connection_loss(&failed_send, &connection));
    }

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
