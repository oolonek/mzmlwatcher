//! Typed inventory queries, written once and compiled for each database backend.

use diesel::prelude::*;
use diesel::result::Error as QueryError;
use serde::Serialize;

use crate::schema::v_metadata_flat;

// SQLite accepts 32 766 bind values per statement, PostgreSQL 65 535, and the
// widest child table binds eight per row.
const INSERT_CHUNK_ROWS: usize = 4_000;

/// One row of `v_metadata_flat`, with the columns and the order of [`EXPORT_COLUMNS`](crate::export::EXPORT_COLUMNS).
#[derive(Queryable, Selectable, Serialize)]
#[diesel(table_name = v_metadata_flat)]
#[diesel(check_for_backend(diesel::pg::Pg, diesel::sqlite::Sqlite))]
pub(crate) struct FlatRow {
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

fn to_bigint(value: u64) -> QueryResult<i64> {
    i64::try_from(value).map_err(|error| QueryError::SerializationError(Box::new(error)))
}

fn join(values: &[String]) -> String {
    values.join("; ")
}


macro_rules! inventory_queries {
    ($connection:ty) => {
        use diesel::prelude::*;
        use diesel::result::Error as QueryError;
        use diesel::upsert::excluded;

        use crate::model::{FileIdentity, ParsedMetadata, RunRecord};
        use crate::queries::{FlatRow, INSERT_CHUNK_ROWS, join, to_bigint};
        use crate::schema::{
            curies, data_processings, files, instrument_configs, ontologies, runs, samples,
            software, source_files, v_metadata_flat,
        };
        use crate::store::StoredFingerprint;

        /// What the store recorded about a file, when it holds the file.
        pub(crate) fn stored_fingerprint(
            connection: &mut $connection,
            identity: &FileIdentity,
        ) -> QueryResult<Option<StoredFingerprint>> {
            files::table
                .filter(files::canonical_path.eq(&identity.canonical_path))
                .select((
                    files::file_size_bytes,
                    files::modified_time,
                    files::checksum,
                    files::parser_version,
                ))
                .first::<(i64, String, Option<String>, String)>(connection)
                .optional()?
                .map(|(file_size_bytes, modified_time, checksum, parser_version)| {
                    Ok(StoredFingerprint {
                        file_size_bytes: u64::try_from(file_size_bytes)
                            .map_err(|error| QueryError::DeserializationError(Box::new(error)))?,
                        modified_time,
                        checksum,
                        parser_version,
                    })
                })
                .transpose()
        }

        /// Rows of `v_metadata_flat` in the order of the file paths.
        pub(crate) fn flat_rows(
            connection: &mut $connection,
            include_failed: bool,
        ) -> QueryResult<Vec<FlatRow>> {
            let mut query = v_metadata_flat::table
                .select(FlatRow::as_select())
                .order(v_metadata_flat::file_path)
                .into_boxed();
            if !include_failed {
                query = query.filter(v_metadata_flat::parse_status.eq("success"));
            }
            query.load(connection)
        }

        /// Insert or update the row of a file and replace all its child rows. The caller opens the transaction.
        pub(crate) fn write_file(connection: &mut $connection, metadata: &ParsedMetadata) -> QueryResult<()> {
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
    };
}

pub(crate) mod postgres {
    inventory_queries!(diesel::PgConnection);
}

pub(crate) mod sqlite {
    inventory_queries!(diesel::SqliteConnection);
}
