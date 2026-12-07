-- Names are unqualified and land in the first schema of the search path, which mzmlwatcher sets to the caller's schema.

CREATE TABLE files (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    -- Compared and sorted in byte order, as the SQLite store does, whatever
    -- the locale of the database.
    canonical_path TEXT COLLATE "C" NOT NULL UNIQUE,
    discovered_path TEXT NOT NULL,
    file_name TEXT NOT NULL,
    file_size_bytes BIGINT NOT NULL,
    modified_time TEXT NOT NULL,
    checksum TEXT,
    parse_timestamp TEXT NOT NULL,
    parser_version TEXT NOT NULL,
    mzml_version TEXT,
    converted_file_sha1 TEXT,
    parse_status TEXT NOT NULL,
    parse_error TEXT
);

CREATE TABLE runs (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    file_id BIGINT NOT NULL UNIQUE REFERENCES files(id) ON DELETE CASCADE,
    run_id TEXT,
    -- The text the file contains. Some files carry local time marked with Z,
    -- so a timestamp type would assert a time zone the file does not prove.
    start_time_stamp TEXT,
    default_instrument_configuration_ref TEXT,
    default_source_file_ref TEXT,
    sample_ref TEXT,
    native_id_format TEXT,
    polarity TEXT,
    ms_level_coverage TEXT,
    spectrum_count BIGINT,
    chromatogram_count BIGINT,
    signal_continuity TEXT
);

CREATE TABLE instrument_configs (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    file_id BIGINT NOT NULL REFERENCES files(id) ON DELETE CASCADE,
    instrument_configuration_id TEXT NOT NULL,
    instrument_model TEXT,
    ionization_source TEXT,
    analyzer TEXT,
    detector TEXT,
    important_cv_terms TEXT
);

CREATE TABLE software (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    file_id BIGINT NOT NULL REFERENCES files(id) ON DELETE CASCADE,
    software_id TEXT NOT NULL,
    software_name TEXT,
    software_version TEXT,
    important_cv_terms TEXT
);

CREATE TABLE samples (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    file_id BIGINT NOT NULL REFERENCES files(id) ON DELETE CASCADE,
    sample_id TEXT NOT NULL,
    sample_name TEXT,
    important_cv_terms TEXT
);

CREATE TABLE data_processings (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    file_id BIGINT NOT NULL REFERENCES files(id) ON DELETE CASCADE,
    data_processing_id TEXT NOT NULL,
    software_ref TEXT,
    processing_actions TEXT
);

CREATE TABLE source_files (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    file_id BIGINT NOT NULL REFERENCES files(id) ON DELETE CASCADE,
    source_file_id TEXT NOT NULL,
    source_file_name TEXT,
    source_file_location TEXT,
    native_id_format TEXT,
    file_format TEXT,
    checksum_sha1 TEXT,
    important_cv_terms TEXT
);

CREATE TABLE ontologies (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    file_id BIGINT NOT NULL REFERENCES files(id) ON DELETE CASCADE,
    cv_id TEXT NOT NULL,
    full_name TEXT,
    version TEXT,
    uri TEXT
);

CREATE TABLE curies (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    file_id BIGINT NOT NULL REFERENCES files(id) ON DELETE CASCADE,
    source_kind TEXT NOT NULL,
    cv_ref TEXT,
    accession TEXT NOT NULL,
    term_name TEXT,
    ontology_uri TEXT
);

-- Replacing one file's rows, the cascade from files and consumer joins all go through file_id.
CREATE INDEX idx_instrument_configs_file_id ON instrument_configs(file_id);
CREATE INDEX idx_software_file_id ON software(file_id);
CREATE INDEX idx_samples_file_id ON samples(file_id);
CREATE INDEX idx_data_processings_file_id ON data_processings(file_id);
CREATE INDEX idx_source_files_file_id ON source_files(file_id);
CREATE INDEX idx_ontologies_file_id ON ontologies(file_id);
CREATE INDEX idx_curies_file_id ON curies(file_id);

CREATE INDEX idx_runs_run_id ON runs(run_id);
CREATE INDEX idx_runs_start_time_stamp ON runs(start_time_stamp);
CREATE INDEX idx_samples_name ON samples(sample_name);
CREATE INDEX idx_instrument_model ON instrument_configs(instrument_model);
CREATE INDEX idx_source_files_name ON source_files(source_file_name);
CREATE INDEX idx_ontologies_cv_id ON ontologies(cv_id);
CREATE INDEX idx_curies_accession ON curies(accession);

-- One row per file and no NULL. Lists keep insertion order, distinct lists sort in byte order.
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
    COALESCE(r.spectrum_count::text, '') AS spectrum_count,
    COALESCE(r.chromatogram_count::text, '') AS chromatogram_count,
    COALESCE(r.signal_continuity, '') AS signal_continuity,
    COALESCE((SELECT string_agg(s.sample_name, '; ' ORDER BY s.id) FROM samples s WHERE s.file_id = f.id), '') AS sample_name,
    COALESCE((SELECT string_agg(i.instrument_model, '; ' ORDER BY i.id) FROM instrument_configs i WHERE i.file_id = f.id), '') AS instrument_model,
    COALESCE((SELECT string_agg(i.ionization_source, '; ' ORDER BY i.id) FROM instrument_configs i WHERE i.file_id = f.id), '') AS ionization_source,
    COALESCE((SELECT string_agg(i.analyzer, '; ' ORDER BY i.id) FROM instrument_configs i WHERE i.file_id = f.id), '') AS analyzer,
    COALESCE((SELECT string_agg(i.detector, '; ' ORDER BY i.id) FROM instrument_configs i WHERE i.file_id = f.id), '') AS detector,
    COALESCE((SELECT string_agg(sw.software_name, '; ' ORDER BY sw.id) FROM software sw WHERE sw.file_id = f.id), '') AS software_names,
    COALESCE((SELECT string_agg(sw.software_version, '; ' ORDER BY sw.id) FROM software sw WHERE sw.file_id = f.id), '') AS software_versions,
    COALESCE((SELECT string_agg(dp.data_processing_id, '; ' ORDER BY dp.id) FROM data_processings dp WHERE dp.file_id = f.id), '') AS data_processing_ids,
    COALESCE((SELECT string_agg(dp.processing_actions, '; ' ORDER BY dp.id) FROM data_processings dp WHERE dp.file_id = f.id), '') AS processing_actions,
    COALESCE((SELECT string_agg(sf.source_file_name, '; ' ORDER BY sf.id) FROM source_files sf WHERE sf.file_id = f.id), '') AS source_file_names,
    COALESCE((SELECT string_agg(sf.source_file_location, '; ' ORDER BY sf.id) FROM source_files sf WHERE sf.file_id = f.id), '') AS source_file_paths,
    COALESCE((SELECT string_agg(sf.checksum_sha1, '; ' ORDER BY sf.id) FROM source_files sf WHERE sf.file_id = f.id), '') AS raw_file_sha1,
    COALESCE((
        SELECT string_agg(link.cv_id || '=' || link.uri, '; ' ORDER BY link.cv_id COLLATE "C", link.uri COLLATE "C")
        FROM (
            SELECT DISTINCT o.cv_id, o.uri
            FROM ontologies o
            WHERE o.file_id = f.id AND o.uri IS NOT NULL
        ) AS link
    ), '') AS ontology_links,
    COALESCE((
        SELECT string_agg(curie.accession, '; ' ORDER BY curie.accession COLLATE "C")
        FROM (
            SELECT DISTINCT c.accession
            FROM curies c
            WHERE c.file_id = f.id
        ) AS curie
    ), '') AS ontology_curies
FROM files f
LEFT JOIN runs r ON r.file_id = f.id;
