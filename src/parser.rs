//! mzML parsing and metadata extraction.

use std::collections::{BTreeSet, HashMap};
use std::fs::File;
use std::io::BufReader;
use std::path::Path;

use anyhow::Result;
use mzdata::io::MZFileReader;
use mzdata::MzMLReader;
use quick_xml::events::{BytesStart, Event};
use quick_xml::name::QName;
use quick_xml::Reader;

use crate::error::AppError;
use crate::fs::now_rfc3339;
use crate::model::{
    CurieRecord, DataProcessingRecord, FileIdentity, FileRecord, InstrumentConfigRecord,
    OntologyRecord, ParseStatus, ParsedMetadata, RunRecord, SampleRecord, SoftwareRecord,
    SourceFileRecord, SpectrumSummary,
};

#[derive(Debug, Clone, Default)]
struct CvTerm {
    cv_ref: Option<String>,
    accession: Option<String>,
    name: String,
    value: Option<String>,
    unit_cv_ref: Option<String>,
    unit_accession: Option<String>,
    unit_name: Option<String>,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum ComponentKind {
    Source,
    Analyzer,
    Detector,
}

#[derive(Debug, Clone, Default)]
struct ParsingState {
    mzml_version: Option<String>,
    converted_file_sha1: Option<String>,
    run: RunRecord,
    spectrum: SpectrumSummary,
    ontologies: Vec<OntologyRecord>,
    curies: BTreeSet<CurieRecord>,
    instrument_configs: Vec<InstrumentConfigRecord>,
    software: Vec<SoftwareRecord>,
    samples: Vec<SampleRecord>,
    data_processings: Vec<DataProcessingRecord>,
    source_files: Vec<SourceFileRecord>,
    referenceable_groups: HashMap<String, Vec<CvTerm>>,
    current_referenceable_group: Option<(String, Vec<CvTerm>)>,
    current_instrument: Option<InstrumentConfigRecord>,
    current_component: Option<ComponentKind>,
    current_software: Option<SoftwareRecord>,
    current_sample: Option<SampleRecord>,
    current_data_processing: Option<DataProcessingRecord>,
    current_source_file: Option<SourceFileRecord>,
    in_file_checksum: bool,
    in_spectrum: bool,
    saw_mzml_element: bool,
}

pub(crate) fn parse_mzml(identity: FileIdentity) -> Result<ParsedMetadata> {
    let header = match parse_header(&identity.path) {
        Ok(header) => header,
        Err(error) => {
            validate_with_mzdata(&identity.path)?;
            return Err(error);
        }
    };

    Ok(ParsedMetadata {
        file: FileRecord {
            identity,
            parse_timestamp: now_rfc3339(),
            parser_version: env!("CARGO_PKG_VERSION").to_string(),
            mzml_version: header.mzml_version,
            converted_file_sha1: header.converted_file_sha1,
            status: ParseStatus::Success,
            parse_error: None,
        },
        run: header.run,
        instrument_configs: header.instrument_configs,
        software: header.software,
        samples: header.samples,
        data_processings: header.data_processings,
        source_files: header.source_files,
        ontologies: header.ontologies,
        curies: header.curies.into_iter().collect(),
    })
}

pub(crate) fn failed_metadata(identity: FileIdentity, error: &anyhow::Error) -> ParsedMetadata {
    ParsedMetadata {
        file: FileRecord {
            identity,
            parse_timestamp: now_rfc3339(),
            parser_version: env!("CARGO_PKG_VERSION").to_string(),
            mzml_version: None,
            converted_file_sha1: None,
            status: ParseStatus::Failed,
            parse_error: Some(format!("{error:#}")),
        },
        run: RunRecord::default(),
        instrument_configs: Vec::new(),
        software: Vec::new(),
        samples: Vec::new(),
        data_processings: Vec::new(),
        source_files: Vec::new(),
        ontologies: Vec::new(),
        curies: Vec::new(),
    }
}

fn validate_with_mzdata(path: &Path) -> Result<()> {
    MzMLReader::open_path(path).map_err(|error| AppError::MzData {
        path: path.to_path_buf(),
        message: error.to_string(),
    })?;
    Ok(())
}

fn parse_header(path: &Path) -> Result<ParsingState> {
    let file = File::open(path).map_err(|source| AppError::Filesystem {
        path: path.to_path_buf(),
        source,
    })?;
    let mut reader = Reader::from_reader(BufReader::new(file));
    reader.config_mut().trim_text(true);
    let mut state = ParsingState::default();
    let mut buffer = Vec::new();
    let mut skip_buffer = Vec::new();

    loop {
        match reader.read_event_into(&mut buffer) {
            Ok(Event::Start(event)) => {
                handle_start(&event, &mut state)?;
                if should_skip_section(event.local_name().as_ref()) {
                    reader
                        .read_to_end_into(event.name(), &mut skip_buffer)
                        .map_err(|error| AppError::Xml {
                            path: path.to_path_buf(),
                            message: error.to_string(),
                        })?;
                    skip_buffer.clear();
                }
            }
            Ok(Event::Empty(event)) => {
                handle_start(&event, &mut state)?;
                handle_empty(&event, &mut state)?;
                handle_end(event.local_name().as_ref(), &mut state);
            }
            Ok(Event::Text(event)) => handle_text(&event, &mut state)?,
            Ok(Event::End(event)) => handle_end(event.local_name().as_ref(), &mut state),
            Ok(Event::Eof) => break,
            Ok(_) => {}
            Err(error) => {
                return Err(AppError::Xml {
                    path: path.to_path_buf(),
                    message: error.to_string(),
                }
                .into())
            }
        }
        buffer.clear();
    }

    if !state.saw_mzml_element {
        return Err(AppError::MissingMzmlElement {
            path: path.to_path_buf(),
        }
        .into());
    }

    if state.run.native_id_format.is_none() {
        state.run.native_id_format = state
            .source_files
            .iter()
            .find_map(|source| source.native_id_format.clone());
    }
    state.run.polarity = state.spectrum.polarity_label();
    state.run.ms_level_coverage = state.spectrum.ms_level_coverage_label();
    state.run.signal_continuity = state.spectrum.signal_continuity_label();

    Ok(state)
}

fn should_skip_section(tag: &[u8]) -> bool {
    matches!(tag, b"binaryDataArrayList" | b"chromatogramList" | b"indexList")
}

fn handle_start(event: &BytesStart<'_>, state: &mut ParsingState) -> Result<()> {
    match event.local_name().as_ref() {
        b"mzML" => {
            state.saw_mzml_element = true;
            state.mzml_version = attr_value(event, b"version")?;
        }
        b"cv" => {
            state.ontologies.push(OntologyRecord {
                cv_id: attr_value(event, b"id")?.unwrap_or_default(),
                full_name: attr_value(event, b"fullName")?,
                version: attr_value(event, b"version")?,
                uri: attr_value(event, b"URI")?,
            });
        }
        b"fileChecksum" => state.in_file_checksum = true,
        b"referenceableParamGroup" => {
            let id = attr_value(event, b"id")?.unwrap_or_default();
            state.current_referenceable_group = Some((id, Vec::new()));
        }
        b"software" => {
            state.current_software = Some(SoftwareRecord {
                id: attr_value(event, b"id")?.unwrap_or_default(),
                version: attr_value(event, b"version")?,
                ..SoftwareRecord::default()
            });
        }
        b"sample" => {
            state.current_sample = Some(SampleRecord {
                id: attr_value(event, b"id")?.unwrap_or_default(),
                name: attr_value(event, b"name")?,
                ..SampleRecord::default()
            });
        }
        b"instrumentConfiguration" => {
            state.current_instrument = Some(InstrumentConfigRecord {
                id: attr_value(event, b"id")?.unwrap_or_default(),
                ..InstrumentConfigRecord::default()
            });
        }
        b"source" => state.current_component = Some(ComponentKind::Source),
        b"analyzer" => state.current_component = Some(ComponentKind::Analyzer),
        b"detector" => state.current_component = Some(ComponentKind::Detector),
        b"dataProcessing" => {
            state.current_data_processing = Some(DataProcessingRecord {
                id: attr_value(event, b"id")?.unwrap_or_default(),
                ..DataProcessingRecord::default()
            });
        }
        b"processingMethod" => {
            if let Some(data_processing) = state.current_data_processing.as_mut() {
                data_processing.software_ref = attr_value(event, b"softwareRef")?;
            }
        }
        b"sourceFile" => {
            state.current_source_file = Some(SourceFileRecord {
                id: attr_value(event, b"id")?.unwrap_or_default(),
                name: attr_value(event, b"name")?,
                location: attr_value(event, b"location")?,
                ..SourceFileRecord::default()
            });
        }
        b"run" => {
            state.run.run_id = attr_value(event, b"id")?;
            state.run.start_time_stamp = attr_value(event, b"startTimeStamp")?;
            state.run.default_instrument_configuration_ref =
                attr_value(event, b"defaultInstrumentConfigurationRef")?;
            state.run.default_source_file_ref = attr_value(event, b"defaultSourceFileRef")?;
            state.run.sample_ref = attr_value(event, b"sampleRef")?;
        }
        b"spectrumList" => {
            state.run.spectrum_count =
                attr_value(event, b"count")?.and_then(|value| value.parse::<u64>().ok());
        }
        b"chromatogramList" => {
            state.run.chromatogram_count =
                attr_value(event, b"count")?.and_then(|value| value.parse::<u64>().ok());
        }
        b"spectrum" => state.in_spectrum = true,
        _ => {}
    }
    Ok(())
}

fn handle_text(event: &quick_xml::events::BytesText<'_>, state: &mut ParsingState) -> Result<()> {
    if state.in_file_checksum {
        state.converted_file_sha1 = Some(String::from_utf8_lossy(event.as_ref()).trim().to_string());
    }
    Ok(())
}

fn handle_empty(event: &BytesStart<'_>, state: &mut ParsingState) -> Result<()> {
    match event.local_name().as_ref() {
        b"cvParam" => apply_cv_term(parse_cv_term(event)?, state),
        b"referenceableParamGroupRef" => apply_referenceable_group(event, state)?,
        _ => {}
    }
    Ok(())
}

fn handle_end(tag: &[u8], state: &mut ParsingState) {
    match tag {
        b"referenceableParamGroup" => {
            if let Some((id, terms)) = state.current_referenceable_group.take() {
                state.referenceable_groups.insert(id, terms);
            }
        }
        b"software" => {
            if let Some(software) = state.current_software.take() {
                state.software.push(software);
            }
        }
        b"sample" => {
            if let Some(sample) = state.current_sample.take() {
                state.samples.push(sample);
            }
        }
        b"instrumentConfiguration" => {
            if let Some(instrument) = state.current_instrument.take() {
                state.instrument_configs.push(instrument);
            }
        }
        b"source" | b"analyzer" | b"detector" => state.current_component = None,
        b"dataProcessing" => {
            if let Some(record) = state.current_data_processing.take() {
                state.data_processings.push(record);
            }
        }
        b"sourceFile" => {
            if let Some(record) = state.current_source_file.take() {
                state.source_files.push(record);
            }
        }
        b"fileChecksum" => state.in_file_checksum = false,
        b"spectrum" => state.in_spectrum = false,
        _ => {}
    }
}

fn apply_referenceable_group(event: &BytesStart<'_>, state: &mut ParsingState) -> Result<()> {
    let Some(reference) = attr_value(event, b"ref")? else {
        return Ok(());
    };
    let Some(terms) = state.referenceable_groups.get(&reference) else {
        return Ok(());
    };
    for term in terms.clone() {
        apply_cv_term(term, state);
    }
    Ok(())
}

fn apply_cv_term(term: CvTerm, state: &mut ParsingState) {
    if let Some((_, terms)) = state.current_referenceable_group.as_mut() {
        terms.push(term);
        return;
    }

    track_curie(&term, state);

    if state.in_spectrum {
        apply_spectrum_cv_term(&term, &mut state.spectrum);
    }

    if let Some(instrument) = state.current_instrument.as_mut() {
        apply_instrument_cv_term(&term, instrument, state.current_component);
        return;
    }
    if let Some(software) = state.current_software.as_mut() {
        apply_software_cv_term(&term, software);
        return;
    }
    if let Some(sample) = state.current_sample.as_mut() {
        sample.important_cv_terms.push(format_cv_term(&term));
        return;
    }
    if let Some(data_processing) = state.current_data_processing.as_mut() {
        let label = format_curie_name(&term);
        if !data_processing.processing_actions.contains(&label) {
            data_processing.processing_actions.push(label);
        }
        return;
    }
    if let Some(source_file) = state.current_source_file.as_mut() {
        apply_source_file_cv_term(&term, source_file);
    }
}

fn apply_instrument_cv_term(
    term: &CvTerm,
    instrument: &mut InstrumentConfigRecord,
    component: Option<ComponentKind>,
) {
    match component {
        Some(ComponentKind::Source) => instrument.ionization_sources.push(format_curie_name(term)),
        Some(ComponentKind::Analyzer) => instrument.analyzers.push(format_curie_name(term)),
        Some(ComponentKind::Detector) => instrument.detectors.push(format_curie_name(term)),
        None => {
            if instrument.model.is_none() && !looks_like_non_model_instrument_term(term) {
                instrument.model = Some(format_curie_name(term));
            }
        }
    }
    instrument.important_cv_terms.push(format_cv_term(term));
}

fn apply_software_cv_term(term: &CvTerm, software: &mut SoftwareRecord) {
    if software.name.is_none() {
        software.name = Some(format_curie_name(term));
    }
    software.important_cv_terms.push(format_cv_term(term));
}

fn apply_source_file_cv_term(term: &CvTerm, source_file: &mut SourceFileRecord) {
    let lower = term.name.to_ascii_lowercase();
    if lower.contains("nativeid format") && source_file.native_id_format.is_none() {
        source_file.native_id_format = Some(format_curie_name(term));
    } else if lower.ends_with(" format") && source_file.file_format.is_none() {
        source_file.file_format = Some(format_curie_name(term));
    } else if lower == "sha-1" && source_file.checksum_sha1.is_none() {
        source_file.checksum_sha1 = term.value.clone();
    }
    source_file.important_cv_terms.push(format_cv_term(term));
}

fn apply_spectrum_cv_term(term: &CvTerm, spectrum: &mut SpectrumSummary) {
    match term.name.as_str() {
        "ms level" => {
            if let Some(value) = &term.value
                && let Ok(level) = value.parse::<u32>()
            {
                spectrum.ms_levels.insert(level);
            }
        }
        "positive scan" => spectrum.saw_positive = true,
        "negative scan" => spectrum.saw_negative = true,
        "centroid spectrum" => spectrum.saw_centroid = true,
        "profile spectrum" => spectrum.saw_profile = true,
        _ => {}
    }
}

fn looks_like_non_model_instrument_term(term: &CvTerm) -> bool {
    term.name == "instrument serial number"
}

fn parse_cv_term(event: &BytesStart<'_>) -> Result<CvTerm> {
    Ok(CvTerm {
        cv_ref: attr_value(event, b"cvRef")?,
        accession: attr_value(event, b"accession")?,
        name: attr_value(event, b"name")?.unwrap_or_default(),
        value: attr_value(event, b"value")?,
        unit_cv_ref: attr_value(event, b"unitCvRef")?,
        unit_accession: attr_value(event, b"unitAccession")?,
        unit_name: attr_value(event, b"unitName")?,
    })
}

fn format_cv_term(term: &CvTerm) -> String {
    match (&term.accession, &term.value) {
        (Some(accession), Some(value)) if !value.is_empty() => {
            format!("{accession}|{}={value}", term.name)
        }
        (Some(accession), _) => format!("{accession}|{}", term.name),
        (None, Some(value)) if !value.is_empty() => format!("{}={value}", term.name),
        (None, _) => term.name.clone(),
    }
}

fn format_curie_name(term: &CvTerm) -> String {
    term.accession
        .as_ref()
        .map(|accession| format!("{accession}|{}", term.name))
        .unwrap_or_else(|| term.name.clone())
}

fn attr_value(event: &BytesStart<'_>, key: &[u8]) -> Result<Option<String>> {
    for attribute in event.attributes().with_checks(false) {
        let attribute = attribute?;
        if attribute.key == QName(key) {
            return Ok(Some(
                String::from_utf8_lossy(attribute.value.as_ref()).into_owned(),
            ));
        }
    }
    Ok(None)
}

fn track_curie(term: &CvTerm, state: &mut ParsingState) {
    if let Some(accession) = &term.accession {
        state.curies.insert(CurieRecord {
            source_kind: "cv_param".to_string(),
            cv_ref: term.cv_ref.clone(),
            accession: accession.clone(),
            name: Some(term.name.clone()),
            ontology_uri: ontology_uri_for(term.cv_ref.as_deref(), &state.ontologies),
        });
    }
    if let Some(accession) = &term.unit_accession {
        state.curies.insert(CurieRecord {
            source_kind: "unit".to_string(),
            cv_ref: term.unit_cv_ref.clone(),
            accession: accession.clone(),
            name: term.unit_name.clone(),
            ontology_uri: ontology_uri_for(term.unit_cv_ref.as_deref(), &state.ontologies),
        });
    }
}

fn ontology_uri_for(cv_ref: Option<&str>, ontologies: &[OntologyRecord]) -> Option<String> {
    let cv_ref = cv_ref?;
    ontologies
        .iter()
        .find(|ontology| ontology.cv_id == cv_ref)
        .and_then(|ontology| ontology.uri.clone())
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::collections::BTreeSet;

    use tempfile::tempdir;

    use super::{apply_spectrum_cv_term, CvTerm};
    use crate::model::SpectrumSummary;

    #[test]
    fn summarizes_spectrum_properties() {
        let mut summary = SpectrumSummary {
            ms_levels: BTreeSet::new(),
            ..SpectrumSummary::default()
        };
        apply_spectrum_cv_term(
            &CvTerm {
                accession: None,
                name: "ms level".to_string(),
                value: Some("1".to_string()),
                ..CvTerm::default()
            },
            &mut summary,
        );
        apply_spectrum_cv_term(
            &CvTerm {
                accession: None,
                name: "positive scan".to_string(),
                value: None,
                ..CvTerm::default()
            },
            &mut summary,
        );
        apply_spectrum_cv_term(
            &CvTerm {
                accession: None,
                name: "centroid spectrum".to_string(),
                value: None,
                ..CvTerm::default()
            },
            &mut summary,
        );
        assert_eq!(summary.ms_level_coverage_label().as_deref(), Some("MS:1000511|1"));
        assert_eq!(summary.polarity_label().as_deref(), Some("MS:1000130|positive scan"));
        assert_eq!(
            summary.signal_continuity_label().as_deref(),
            Some("MS:1000127|centroid spectrum")
        );
    }

    #[test]
    fn extracts_converted_file_checksum() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("indexed.mzML");
        fs::write(
            &path,
            r#"<?xml version="1.0" encoding="UTF-8"?>
<indexedmzML xmlns="http://psi.hupo.org/ms/mzml">
  <mzML id="x" version="1.1.0"></mzML>
  <indexList count="0"></indexList>
  <indexListOffset>0</indexListOffset>
  <fileChecksum>3be919f263a1a088c82a1f1171961a7d23853cfb</fileChecksum>
</indexedmzML>"#,
        )
        .unwrap();
        let parsed = super::parse_header(&path).unwrap();
        assert_eq!(
            parsed.converted_file_sha1.as_deref(),
            Some("3be919f263a1a088c82a1f1171961a7d23853cfb")
        );
    }

    #[test]
    fn extracts_ontologies_and_curies() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("fixture.mzML");
        fs::copy(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("tests")
                .join("fixtures")
                .join("minimal.mzML"),
            &path,
        )
        .unwrap();
        let parsed = super::parse_header(&path).unwrap();
        assert_eq!(parsed.ontologies.len(), 2);
        assert!(parsed
            .curies
            .iter()
            .any(|term| term.accession == "MS:1000569"));
        assert!(parsed
            .curies
            .iter()
            .any(|term| term.accession == "UO:0000031"));
    }

    #[test]
    fn self_closing_elements_are_recorded_like_open_ones() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("self_closing.mzML");
        fs::write(
            &path,
            r#"<?xml version="1.0" encoding="UTF-8"?>
<mzML id="x" version="1.1.0">
  <cvList count="0"/>
  <fileDescription>
    <fileContent/>
    <sourceFileList count="1">
      <sourceFile id="RAW1" name="sample.raw" location="file:///data"/>
    </sourceFileList>
  </fileDescription>
  <sampleList count="1">
    <sample id="S1" name="Pseudomonas extract"/>
  </sampleList>
  <softwareList count="1">
    <software id="pwiz" version="3.0"/>
  </softwareList>
  <dataProcessingList count="1">
    <dataProcessing id="conversion">
      <processingMethod order="0" softwareRef="pwiz"/>
    </dataProcessing>
  </dataProcessingList>
  <run id="empty_run">
    <spectrumList count="0" defaultDataProcessingRef="conversion"/>
    <chromatogramList count="0" defaultDataProcessingRef="conversion"/>
  </run>
</mzML>"#,
        )
        .unwrap();

        let parsed = super::parse_header(&path).unwrap();

        assert_eq!(
            parsed
                .source_files
                .iter()
                .map(|record| (record.id.as_str(), record.name.as_deref(), record.location.as_deref()))
                .collect::<Vec<_>>(),
            [("RAW1", Some("sample.raw"), Some("file:///data"))]
        );
        assert_eq!(
            parsed
                .samples
                .iter()
                .map(|record| (record.id.as_str(), record.name.as_deref()))
                .collect::<Vec<_>>(),
            [("S1", Some("Pseudomonas extract"))]
        );
        assert_eq!(
            parsed
                .software
                .iter()
                .map(|record| (record.id.as_str(), record.version.as_deref()))
                .collect::<Vec<_>>(),
            [("pwiz", Some("3.0"))]
        );
        assert_eq!(
            parsed
                .data_processings
                .iter()
                .map(|record| (record.id.as_str(), record.software_ref.as_deref()))
                .collect::<Vec<_>>(),
            [("conversion", Some("pwiz"))]
        );
        assert_eq!(parsed.run.spectrum_count, Some(0));
        assert_eq!(parsed.run.chromatogram_count, Some(0));
        assert_eq!(parsed.ontologies.len(), 0);
    }

    #[test]
    fn self_closing_cv_is_recorded_once() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("cv.mzML");
        fs::write(
            &path,
            r#"<mzML version="1.1.0"><cvList count="1"><cv id="MS" URI="https://example.org/ms.obo"/></cvList></mzML>"#,
        )
        .unwrap();

        let parsed = super::parse_header(&path).unwrap();

        assert_eq!(
            parsed
                .ontologies
                .iter()
                .map(|record| record.cv_id.as_str())
                .collect::<Vec<_>>(),
            ["MS"]
        );
    }

    #[test]
    fn documents_without_an_mzml_element_are_rejected() {
        let dir = tempdir().unwrap();
        for (name, content) in [
            ("plain_text.mzML", "not an mzML document\n"),
            ("empty.mzML", ""),
            (
                "renamed.mzML",
                r#"<?xml version="1.0"?><mzXML><msRun scanCount="0"/></mzXML>"#,
            ),
        ] {
            let path = dir.path().join(name);
            fs::write(&path, content).unwrap();
            let error = super::parse_header(&path).unwrap_err();
            assert!(
                error.to_string().contains("no <mzML> element"),
                "{name}: {error:#}"
            );
        }
    }
}
