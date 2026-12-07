-- Every statement tolerates a file that an earlier mzmlwatcher already filled.

CREATE TABLE IF NOT EXISTS files (
    id INTEGER PRIMARY KEY,
    canonical_path TEXT NOT NULL UNIQUE,
    discovered_path TEXT NOT NULL,
    file_name TEXT NOT NULL,
    file_size_bytes INTEGER NOT NULL,
    modified_time TEXT NOT NULL,
    checksum TEXT,
    parse_timestamp TEXT NOT NULL,
    parser_version TEXT NOT NULL,
    mzml_version TEXT,
    converted_file_sha1 TEXT,
    parse_status TEXT NOT NULL,
    parse_error TEXT
);

CREATE TABLE IF NOT EXISTS runs (
    id INTEGER PRIMARY KEY,
    file_id INTEGER NOT NULL UNIQUE REFERENCES files(id) ON DELETE CASCADE,
    run_id TEXT,
    start_time_stamp TEXT,
    default_instrument_configuration_ref TEXT,
    default_source_file_ref TEXT,
    sample_ref TEXT,
    native_id_format TEXT,
    polarity TEXT,
    ms_level_coverage TEXT,
    spectrum_count INTEGER,
    chromatogram_count INTEGER,
    signal_continuity TEXT
);

CREATE TABLE IF NOT EXISTS instrument_configs (
    id INTEGER PRIMARY KEY,
    file_id INTEGER NOT NULL REFERENCES files(id) ON DELETE CASCADE,
    instrument_configuration_id TEXT NOT NULL,
    instrument_model TEXT,
    ionization_source TEXT,
    analyzer TEXT,
    detector TEXT,
    important_cv_terms TEXT
);

CREATE TABLE IF NOT EXISTS software (
    id INTEGER PRIMARY KEY,
    file_id INTEGER NOT NULL REFERENCES files(id) ON DELETE CASCADE,
    software_id TEXT NOT NULL,
    software_name TEXT,
    software_version TEXT,
    important_cv_terms TEXT
);

CREATE TABLE IF NOT EXISTS samples (
    id INTEGER PRIMARY KEY,
    file_id INTEGER NOT NULL REFERENCES files(id) ON DELETE CASCADE,
    sample_id TEXT NOT NULL,
    sample_name TEXT,
    important_cv_terms TEXT
);

CREATE TABLE IF NOT EXISTS data_processings (
    id INTEGER PRIMARY KEY,
    file_id INTEGER NOT NULL REFERENCES files(id) ON DELETE CASCADE,
    data_processing_id TEXT NOT NULL,
    software_ref TEXT,
    processing_actions TEXT
);

CREATE TABLE IF NOT EXISTS source_files (
    id INTEGER PRIMARY KEY,
    file_id INTEGER NOT NULL REFERENCES files(id) ON DELETE CASCADE,
    source_file_id TEXT NOT NULL,
    source_file_name TEXT,
    source_file_location TEXT,
    native_id_format TEXT,
    file_format TEXT,
    checksum_sha1 TEXT,
    important_cv_terms TEXT
);

CREATE TABLE IF NOT EXISTS ontologies (
    id INTEGER PRIMARY KEY,
    file_id INTEGER NOT NULL REFERENCES files(id) ON DELETE CASCADE,
    cv_id TEXT NOT NULL,
    full_name TEXT,
    version TEXT,
    uri TEXT
);

CREATE TABLE IF NOT EXISTS curies (
    id INTEGER PRIMARY KEY,
    file_id INTEGER NOT NULL REFERENCES files(id) ON DELETE CASCADE,
    source_kind TEXT NOT NULL,
    cv_ref TEXT,
    accession TEXT NOT NULL,
    term_name TEXT,
    ontology_uri TEXT
);

CREATE INDEX IF NOT EXISTS idx_files_path ON files(canonical_path);
CREATE INDEX IF NOT EXISTS idx_runs_run_id ON runs(run_id);
CREATE INDEX IF NOT EXISTS idx_runs_start_time_stamp ON runs(start_time_stamp);
CREATE INDEX IF NOT EXISTS idx_samples_name ON samples(sample_name);
CREATE INDEX IF NOT EXISTS idx_instrument_model ON instrument_configs(instrument_model);
CREATE INDEX IF NOT EXISTS idx_source_files_name ON source_files(source_file_name);
CREATE INDEX IF NOT EXISTS idx_ontologies_cv_id ON ontologies(cv_id);
CREATE INDEX IF NOT EXISTS idx_curies_accession ON curies(accession);

DROP VIEW IF EXISTS v_metadata_flat;

CREATE VIEW v_metadata_flat AS
SELECT
    f.id AS file_id,
    f.canonical_path AS file_path,
    f.file_name,
    f.file_size_bytes,
    f.modified_time,
    COALESCE(f.checksum, '') AS checksum,
    COALESCE(f.converted_file_sha1, '') AS converted_file_sha1,
    f.parse_timestamp,
    f.parser_version,
    COALESCE(f.mzml_version, '') AS mzml_version,
    f.parse_status,
    COALESCE(f.parse_error, '') AS parse_error,
    COALESCE(r.run_id, '') AS run_id,
    COALESCE(r.start_time_stamp, '') AS acquisition_date,
    COALESCE(r.default_instrument_configuration_ref, '') AS default_instrument_configuration_ref,
    COALESCE(r.default_source_file_ref, '') AS default_source_file_ref,
    COALESCE(r.sample_ref, '') AS sample_ref,
    COALESCE(r.native_id_format, '') AS native_id_format,
    COALESCE(r.polarity, '') AS polarity,
    COALESCE(r.ms_level_coverage, '') AS ms_level_coverage,
    COALESCE(r.spectrum_count, '') AS spectrum_count,
    COALESCE(r.chromatogram_count, '') AS chromatogram_count,
    COALESCE(r.signal_continuity, '') AS signal_continuity,
    COALESCE((SELECT GROUP_CONCAT(sample_name, '; ') FROM samples s WHERE s.file_id = f.id), '') AS sample_name,
    COALESCE((SELECT GROUP_CONCAT(instrument_model, '; ') FROM instrument_configs i WHERE i.file_id = f.id), '') AS instrument_model,
    COALESCE((SELECT GROUP_CONCAT(ionization_source, '; ') FROM instrument_configs i WHERE i.file_id = f.id), '') AS ionization_source,
    COALESCE((SELECT GROUP_CONCAT(analyzer, '; ') FROM instrument_configs i WHERE i.file_id = f.id), '') AS analyzer,
    COALESCE((SELECT GROUP_CONCAT(detector, '; ') FROM instrument_configs i WHERE i.file_id = f.id), '') AS detector,
    COALESCE((SELECT GROUP_CONCAT(software_name, '; ') FROM software sw WHERE sw.file_id = f.id), '') AS software_names,
    COALESCE((SELECT GROUP_CONCAT(software_version, '; ') FROM software sw WHERE sw.file_id = f.id), '') AS software_versions,
    COALESCE((SELECT GROUP_CONCAT(data_processing_id, '; ') FROM data_processings dp WHERE dp.file_id = f.id), '') AS data_processing_ids,
    COALESCE((SELECT GROUP_CONCAT(processing_actions, '; ') FROM data_processings dp WHERE dp.file_id = f.id), '') AS processing_actions,
    COALESCE((SELECT GROUP_CONCAT(source_file_name, '; ') FROM source_files sf WHERE sf.file_id = f.id), '') AS source_file_names,
    COALESCE((SELECT GROUP_CONCAT(source_file_location, '; ') FROM source_files sf WHERE sf.file_id = f.id), '') AS source_file_paths,
    COALESCE((SELECT GROUP_CONCAT(checksum_sha1, '; ') FROM source_files sf WHERE sf.file_id = f.id), '') AS raw_file_sha1,
    COALESCE((
        SELECT GROUP_CONCAT(link, '; ')
        FROM (
            SELECT DISTINCT o.cv_id || '=' || o.uri AS link
            FROM ontologies o
            WHERE o.file_id = f.id AND o.uri IS NOT NULL
            ORDER BY o.cv_id
        )
    ), '') AS ontology_links,
    COALESCE((
        SELECT GROUP_CONCAT(accession, '; ')
        FROM (
            SELECT DISTINCT c.accession AS accession
            FROM curies c
            WHERE c.file_id = f.id
            ORDER BY c.accession
        )
    ), '') AS ontology_curies
FROM files f
LEFT JOIN runs r ON r.file_id = f.id;
