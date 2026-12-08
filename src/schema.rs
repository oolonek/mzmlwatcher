//! Diesel description of the inventory tables and view created by `migrations/`,
//! of the PostgreSQL functions its store calls and of the SQLite column listing.

use diesel::sql_types::{BigInt, Bool, Text};

diesel::define_sql_function! {
    fn set_config(setting: Text, value: Text, is_local: Bool) -> Text;
}

diesel::define_sql_function! {
    fn quote_ident(identifier: Text) -> Text;
}

diesel::define_sql_function! {
    fn pg_advisory_xact_lock(key: BigInt);
}

diesel::table! {
    files (id) {
        id -> Int8,
        canonical_path -> Text,
        discovered_path -> Text,
        file_name -> Text,
        file_size_bytes -> Int8,
        modified_time -> Text,
        checksum -> Nullable<Text>,
        parse_timestamp -> Text,
        parser_version -> Text,
        mzml_version -> Nullable<Text>,
        converted_file_sha1 -> Nullable<Text>,
        parse_status -> Text,
        parse_error -> Nullable<Text>,
    }
}

diesel::table! {
    runs (id) {
        id -> Int8,
        file_id -> Int8,
        run_id -> Nullable<Text>,
        start_time_stamp -> Nullable<Text>,
        default_instrument_configuration_ref -> Nullable<Text>,
        default_source_file_ref -> Nullable<Text>,
        sample_ref -> Nullable<Text>,
        native_id_format -> Nullable<Text>,
        polarity -> Nullable<Text>,
        ms_level_coverage -> Nullable<Text>,
        spectrum_count -> Nullable<Int8>,
        chromatogram_count -> Nullable<Int8>,
        signal_continuity -> Nullable<Text>,
    }
}

diesel::table! {
    instrument_configs (id) {
        id -> Int8,
        file_id -> Int8,
        instrument_configuration_id -> Text,
        instrument_model -> Nullable<Text>,
        ionization_source -> Nullable<Text>,
        analyzer -> Nullable<Text>,
        detector -> Nullable<Text>,
        important_cv_terms -> Nullable<Text>,
    }
}

diesel::table! {
    software (id) {
        id -> Int8,
        file_id -> Int8,
        software_id -> Text,
        software_name -> Nullable<Text>,
        software_version -> Nullable<Text>,
        important_cv_terms -> Nullable<Text>,
    }
}

diesel::table! {
    samples (id) {
        id -> Int8,
        file_id -> Int8,
        sample_id -> Text,
        sample_name -> Nullable<Text>,
        important_cv_terms -> Nullable<Text>,
    }
}

diesel::table! {
    data_processings (id) {
        id -> Int8,
        file_id -> Int8,
        data_processing_id -> Text,
        software_ref -> Nullable<Text>,
        processing_actions -> Nullable<Text>,
    }
}

diesel::table! {
    source_files (id) {
        id -> Int8,
        file_id -> Int8,
        source_file_id -> Text,
        source_file_name -> Nullable<Text>,
        source_file_location -> Nullable<Text>,
        native_id_format -> Nullable<Text>,
        file_format -> Nullable<Text>,
        checksum_sha1 -> Nullable<Text>,
        important_cv_terms -> Nullable<Text>,
    }
}

diesel::table! {
    ontologies (id) {
        id -> Int8,
        file_id -> Int8,
        cv_id -> Text,
        full_name -> Nullable<Text>,
        version -> Nullable<Text>,
        uri -> Nullable<Text>,
    }
}

diesel::table! {
    curies (id) {
        id -> Int8,
        file_id -> Int8,
        source_kind -> Text,
        cv_ref -> Nullable<Text>,
        accession -> Text,
        term_name -> Nullable<Text>,
        ontology_uri -> Nullable<Text>,
    }
}

diesel::table! {
    v_metadata_flat (file_id) {
        file_id -> Int8,
        file_path -> Text,
        file_name -> Text,
        file_size_bytes -> Int8,
        modified_time -> Text,
        checksum -> Text,
        converted_file_sha1 -> Text,
        parse_timestamp -> Text,
        parser_version -> Text,
        mzml_version -> Text,
        parse_status -> Text,
        parse_error -> Text,
        run_id -> Text,
        acquisition_date -> Text,
        default_instrument_configuration_ref -> Text,
        default_source_file_ref -> Text,
        sample_ref -> Text,
        native_id_format -> Text,
        polarity -> Text,
        ms_level_coverage -> Text,
        spectrum_count -> Text,
        chromatogram_count -> Text,
        signal_continuity -> Text,
        sample_name -> Text,
        instrument_model -> Text,
        ionization_source -> Text,
        analyzer -> Text,
        detector -> Text,
        software_names -> Text,
        software_versions -> Text,
        data_processing_ids -> Text,
        processing_actions -> Text,
        source_file_names -> Text,
        source_file_paths -> Text,
        raw_file_sha1 -> Text,
        ontology_links -> Text,
        ontology_curies -> Text,
    }
}

// SQLite exposes this pragma as a table whose hidden column `arg` takes the relation name.
diesel::table! {
    pragma_table_info (cid) {
        cid -> Integer,
        name -> Text,
        arg -> Text,
    }
}
