//! TSV export and read-only query helpers.

use std::io::Write;
use std::path::Path;

use anyhow::{Context, Result, anyhow};
use csv::WriterBuilder;
use diesel::connection::SimpleConnection;
use diesel::deserialize::{self, FromSql};
use diesel::prelude::*;
use diesel::sqlite::{Sqlite, SqliteType, SqliteValue};
use diesel_dynamic_schema::dynamic_value::{Any, DynamicRow, NamedField};

use crate::db::column_names;
use crate::queries::FlatRow;
use crate::queries::sqlite::flat_rows;

pub(crate) const EXPORT_COLUMNS: [&str; 35] = [
    "file_path",
    "file_name",
    "file_size_bytes",
    "modified_time",
    "checksum",
    "converted_file_sha1",
    "parse_timestamp",
    "parser_version",
    "mzml_version",
    "parse_status",
    "parse_error",
    "run_id",
    "acquisition_date",
    "default_instrument_configuration_ref",
    "default_source_file_ref",
    "sample_ref",
    "native_id_format",
    "polarity",
    "ms_level_coverage",
    "spectrum_count",
    "chromatogram_count",
    "signal_continuity",
    "sample_name",
    "instrument_model",
    "ionization_source",
    "analyzer",
    "detector",
    "software_names",
    "software_versions",
    "data_processing_ids",
    "processing_actions",
    "source_file_names",
    "source_file_paths",
    "raw_file_sha1",
    "ontology_links",
];

const QUERY_VIEW: &str = "mzmlwatcher_query";

/// Export the flattened metadata view to a TSV file.
///
/// # Errors
///
/// Fails when the view cannot be read or the file cannot be written.
pub fn export_view_to_tsv(
    connection: &mut SqliteConnection,
    output_tsv: &Path,
    include_failed: bool,
) -> Result<()> {
    write_flat_rows(&flat_rows(connection, include_failed)?, output_tsv)
}

/// Write rows of the flat view as TSV under the header of [`EXPORT_COLUMNS`].
pub(crate) fn write_flat_rows(rows: &[FlatRow], output_tsv: &Path) -> Result<()> {
    let mut writer = WriterBuilder::new()
        .delimiter(b'\t')
        .has_headers(false)
        .from_path(output_tsv)?;
    writer.write_record(EXPORT_COLUMNS)?;
    for row in rows {
        writer.serialize(row)?;
    }
    writer.flush()?;
    Ok(())
}

/// Execute a validated read-only query and write TSV to the provided writer.
///
/// # Errors
///
/// Fails when the text is not one `SELECT` statement, when SQLite rejects it or when the writer fails.
pub fn export_query_to_writer<W: Write>(
    connection: &mut SqliteConnection,
    sql: &str,
    writer: W,
) -> Result<()> {
    let statement = validated_statement(sql)?;
    // The statement is the caller's text, which no typed query can stand for.
    // A view holds exactly one SELECT, so SQLite itself refuses whatever writes.
    connection
        .batch_execute(&format!(
            "DROP VIEW IF EXISTS temp.{QUERY_VIEW}; CREATE TEMP VIEW {QUERY_VIEW} AS {statement}"
        ))
        .context("query must be a single read-only SELECT")?;
    let rows =
        diesel::sql_query(statement).load::<DynamicRow<NamedField<Option<Cell>>>>(connection)?;

    let mut csv_writer = WriterBuilder::new().delimiter(b'\t').from_writer(writer);
    match rows.first() {
        Some(row) => csv_writer.write_record(row.iter().map(|field| field.name.as_str()))?,
        // Diesel reports column names with a row, and the view knows them without one.
        None => csv_writer.write_record(column_names(connection, QUERY_VIEW)?)?,
    }
    for row in &rows {
        csv_writer.write_record(row.iter().map(|field| {
            field
                .value
                .as_ref()
                .map_or("", |Cell(rendered)| rendered.as_str())
        }))?;
    }
    csv_writer.flush()?;
    Ok(())
}

/// Return the schema DDL used by `mzmlwatcher` for SQLite.
pub fn schema_sql() -> &'static str {
    include_str!("../migrations/sqlite/2026-12-08-000000_create_inventory/up.sql")
}

/// One non-NULL cell of a query result, rendered for TSV.
struct Cell(String);

impl FromSql<Any, Sqlite> for Cell {
    fn from_sql(mut value: SqliteValue<'_, '_, '_>) -> deserialize::Result<Self> {
        Ok(Self(match value.value_type() {
            Some(SqliteType::Binary) => hex::encode(value.read_blob()),
            Some(SqliteType::Double | SqliteType::Float) => value.read_double().to_string(),
            Some(SqliteType::Long | SqliteType::Integer | SqliteType::SmallInt) => {
                value.read_long().to_string()
            }
            Some(SqliteType::Text) | None => value.read_text().to_string(),
        }))
    }
}

/// The statement without surrounding blanks and closing semicolon, when it is one `SELECT` or `WITH` statement.
fn validated_statement(sql: &str) -> Result<&str> {
    let trimmed = sql.trim();
    if trimmed.is_empty() {
        return Err(anyhow!("query must not be empty"));
    }
    let statement = trimmed.strip_suffix(';').unwrap_or(trimmed);
    if statement.contains(';') {
        return Err(anyhow!("multiple SQL statements are not allowed"));
    }
    let starts_with = |keyword: &str| {
        statement
            .get(..keyword.len())
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case(keyword))
    };
    if !(starts_with("SELECT") || starts_with("WITH")) {
        return Err(anyhow!("only SELECT or WITH queries are allowed"));
    }
    Ok(statement)
}
