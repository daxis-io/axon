//! Browser admission policy for Delta metadata that Delta Kernel has already selected.
//!
//! `canonical_checkpoint` runs this classifier on the protocol, schema, partition and
//! configuration values Kernel selected for a snapshot. It was moved here from the
//! handwritten legacy resolver, and its logic is unchanged. The replay state is reduced to
//! the two inputs this entry point ever populates, so no active files exist and the
//! deletion-vector check that reads active file keys is unreachable here and omitted.

use std::collections::{BTreeMap, BTreeSet};

use query_contract::{
    delta_protocol_feature, CapabilityKey, CapabilityReport, CapabilityState,
    DeltaProtocolFeature as KnownDeltaFeature, DeltaProtocolFeatureClass as KnownFeatureClass,
    DeltaProtocolFeatureEnablement as KnownFeatureEnablement,
    DeltaProtocolFeatureKind as KnownFeatureKind, PartitionColumnType, QueryError, QueryErrorCode,
    KNOWN_DELTA_PROTOCOL_FEATURES as KNOWN_DELTA_FEATURES,
};
use serde::Deserialize;
use serde_json::Value as JsonValue;

/// Applies the browser admission policy to metadata already selected by Kernel.
pub(crate) fn classify_snapshot_metadata(
    protocol: serde_json::Value,
    schema_string: String,
    partition_columns: Vec<String>,
    configuration: BTreeMap<String, String>,
) -> Result<(BTreeMap<String, PartitionColumnType>, CapabilityReport), QueryError> {
    let protocol = serde_json::from_value(protocol)
        .map_err(|error| execution_error(format!("invalid selected Delta protocol: {error}")))?;
    let state = SnapshotReplayState {
        current_protocol: Some(protocol),
        current_metadata: Some(SnapshotMetadata {
            schema_string,
            partition_columns,
            configuration,
        }),
    };
    let schema = derive_schema_derivations(state.current_metadata.as_ref())?;
    let capabilities = classify_capabilities(&state, &schema)?;
    Ok((schema.partition_column_types, capabilities))
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct SnapshotReplayState {
    current_protocol: Option<SnapshotProtocol>,
    current_metadata: Option<SnapshotMetadata>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct SnapshotProtocol {
    min_reader_version: i32,
    min_writer_version: i32,
    #[serde(default)]
    reader_features: BTreeSet<String>,
    #[serde(default)]
    writer_features: BTreeSet<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct SnapshotMetadata {
    schema_string: String,
    partition_columns: Vec<String>,
    configuration: BTreeMap<String, String>,
}

#[derive(Default)]
struct SchemaDerivations {
    partition_column_types: BTreeMap<String, PartitionColumnType>,
    uses_column_mapping: bool,
    uses_generated_columns: bool,
    uses_identity_columns: bool,
    uses_invariants: bool,
    uses_timestamp_ntz: bool,
}

fn classify_capabilities(
    replay_state: &SnapshotReplayState,
    schema_derivations: &SchemaDerivations,
) -> Result<CapabilityReport, QueryError> {
    let terminally_unsupported = terminally_unsupported_features(replay_state, schema_derivations);
    if !terminally_unsupported.is_empty() {
        return Err(unsupported_feature(format!(
            "browser snapshot reconstruction classifies Delta feature(s) as terminal unsupported for browser routing: {}",
            terminally_unsupported.join(", ")
        )));
    }

    let unknown_protocol_features =
        unknown_protocol_features(replay_state.current_protocol.as_ref());
    if !unknown_protocol_features.is_empty() {
        return Err(unsupported_feature(format!(
            "browser snapshot reconstruction does not support unknown Delta protocol feature(s): {}",
            unknown_protocol_features.join(", ")
        )));
    }

    Ok(required_capabilities_from_replay_state(
        replay_state,
        schema_derivations,
    ))
}

fn execution_error(message: String) -> QueryError {
    QueryError::new(
        QueryErrorCode::ExecutionFailed,
        message,
        crate::runtime_target(),
    )
}

fn unsupported_feature(message: String) -> QueryError {
    QueryError::new(
        QueryErrorCode::UnsupportedFeature,
        message,
        crate::runtime_target(),
    )
}

fn derive_schema_derivations(
    metadata: Option<&SnapshotMetadata>,
) -> Result<SchemaDerivations, QueryError> {
    let Some(metadata) = metadata else {
        return Ok(SchemaDerivations::default());
    };
    let schema = parse_schema_json(&metadata.schema_string)?;
    let fields = schema_fields(schema.as_ref(), "Delta schema root")?;
    let mut partition_column_types = BTreeMap::new();
    for partition_column in &metadata.partition_columns {
        let field = schema_field_by_name(fields, partition_column).ok_or_else(|| {
            execution_error(format!(
                "partition column '{}' was absent from the Delta schema during browser snapshot reconstruction",
                partition_column
            ))
        })?;
        partition_column_types.insert(
            partition_column.clone(),
            partition_column_type_from_schema_field(field)?,
        );
    }

    Ok(SchemaDerivations {
        partition_column_types,
        uses_column_mapping: schema_fields_use_column_mapping(fields)?,
        uses_generated_columns: schema_fields_use_generated_columns(fields)?,
        uses_identity_columns: schema_fields_use_identity_columns(fields)?,
        uses_invariants: schema_fields_use_invariants(fields)?,
        uses_timestamp_ntz: schema_fields_use_timestamp_ntz(fields)?,
    })
}

fn required_capabilities_from_replay_state(
    replay_state: &SnapshotReplayState,
    schema_derivations: &SchemaDerivations,
) -> CapabilityReport {
    let mut report = CapabilityReport::default();

    if metadata_flag_enabled(
        replay_state.current_metadata.as_ref(),
        "delta.enableChangeDataFeed",
    ) && protocol_supports_change_data_feed(replay_state.current_protocol.as_ref())
    {
        report.insert(CapabilityKey::ChangeDataFeed, CapabilityState::NativeOnly);
    }

    if schema_derivations.uses_column_mapping {
        report.insert(CapabilityKey::ColumnMapping, CapabilityState::NativeOnly);
    }

    // The entry point never admits active files, so only the protocol/metadata branch applies.
    if metadata_flag_enabled(
        replay_state.current_metadata.as_ref(),
        "delta.enableDeletionVectors",
    ) && protocol_supports_deletion_vectors(replay_state.current_protocol.as_ref())
    {
        report.insert(CapabilityKey::DeletionVectors, CapabilityState::NativeOnly);
    }

    if schema_derivations.uses_timestamp_ntz {
        report.insert(CapabilityKey::TimestampNtz, CapabilityState::NativeOnly);
    }

    report
}

fn metadata_flag_enabled(metadata: Option<&SnapshotMetadata>, key: &str) -> bool {
    metadata
        .and_then(|metadata| metadata.configuration.get(key))
        .is_some_and(|value| value.eq_ignore_ascii_case("true"))
}

fn protocol_supports_change_data_feed(protocol: Option<&SnapshotProtocol>) -> bool {
    let Some(protocol) = protocol else {
        return false;
    };

    if protocol.min_writer_version == 7 {
        return protocol.writer_features.contains("changeDataFeed");
    }

    protocol.min_writer_version >= 4
}

fn protocol_supports_deletion_vectors(protocol: Option<&SnapshotProtocol>) -> bool {
    let Some(protocol) = protocol else {
        return false;
    };

    protocol.reader_features.contains("deletionVectors")
        || protocol.writer_features.contains("deletionVectors")
}

fn terminally_unsupported_features(
    replay_state: &SnapshotReplayState,
    schema_derivations: &SchemaDerivations,
) -> Vec<String> {
    enabled_delta_features(
        replay_state.current_protocol.as_ref(),
        replay_state.current_metadata.as_ref(),
        schema_derivations,
    )
    .into_iter()
    .filter(|feature| feature.class == KnownFeatureClass::TerminalUnsupported)
    .map(|feature| feature.name.to_string())
    .collect::<BTreeSet<_>>()
    .into_iter()
    .collect()
}

fn unknown_protocol_features(protocol: Option<&SnapshotProtocol>) -> Vec<String> {
    protocol_feature_set(protocol)
        .into_iter()
        .filter(|feature| !protocol_feature_is_known(feature))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

fn protocol_feature_set(protocol: Option<&SnapshotProtocol>) -> Vec<String> {
    let Some(protocol) = protocol else {
        return Vec::new();
    };

    protocol
        .reader_features
        .iter()
        .chain(protocol.writer_features.iter())
        .cloned()
        .collect()
}

fn enabled_delta_features(
    protocol: Option<&SnapshotProtocol>,
    metadata: Option<&SnapshotMetadata>,
    schema_derivations: &SchemaDerivations,
) -> Vec<&'static KnownDeltaFeature> {
    KNOWN_DELTA_FEATURES
        .iter()
        .filter(|feature| delta_feature_is_enabled(protocol, metadata, schema_derivations, feature))
        .collect()
}

fn delta_feature_is_enabled(
    protocol: Option<&SnapshotProtocol>,
    metadata: Option<&SnapshotMetadata>,
    schema_derivations: &SchemaDerivations,
    feature: &KnownDeltaFeature,
) -> bool {
    if !delta_feature_is_supported_in_protocol(protocol, feature) {
        return false;
    }

    match feature.enablement {
        KnownFeatureEnablement::AlwaysIfSupported => true,
        KnownFeatureEnablement::BoolFlag(key) => metadata_flag_enabled(metadata, key),
        KnownFeatureEnablement::ColumnMappingMode => metadata
            .and_then(|metadata| metadata.configuration.get("delta.columnMapping.mode"))
            .is_some_and(|value| !value.eq_ignore_ascii_case("none")),
        KnownFeatureEnablement::ConfigurationPrefix(prefix) => metadata.is_some_and(|metadata| {
            metadata
                .configuration
                .keys()
                .any(|key| key.starts_with(prefix))
        }),
        KnownFeatureEnablement::RowTracking => {
            metadata_flag_enabled(metadata, "delta.enableRowTracking")
                && !metadata_flag_enabled(metadata, "delta.rowTrackingSuspended")
        }
        KnownFeatureEnablement::SchemaGeneratedColumns => schema_derivations.uses_generated_columns,
        KnownFeatureEnablement::SchemaIdentityColumns => schema_derivations.uses_identity_columns,
        KnownFeatureEnablement::SchemaInvariants => schema_derivations.uses_invariants,
    }
}

fn delta_feature_is_supported_in_protocol(
    protocol: Option<&SnapshotProtocol>,
    feature: &KnownDeltaFeature,
) -> bool {
    let Some(protocol) = protocol else {
        return false;
    };

    match feature.kind {
        KnownFeatureKind::Writer => {
            if protocol.min_writer_version < 7 {
                protocol.min_writer_version >= feature.min_writer_version
            } else {
                protocol.writer_features.contains(feature.name)
            }
        }
        KnownFeatureKind::ReaderWriter => {
            let reader_supported = if protocol.min_reader_version < 3 {
                protocol.min_reader_version >= feature.min_reader_version
            } else {
                protocol.reader_features.contains(feature.name)
            };
            let writer_supported = if protocol.min_writer_version < 7 {
                protocol.min_writer_version >= feature.min_writer_version
            } else {
                protocol.writer_features.contains(feature.name)
            };

            reader_supported && writer_supported
        }
    }
}

fn protocol_feature_is_known(feature_name: &str) -> bool {
    delta_protocol_feature(feature_name).is_some()
}

fn parse_schema_json(schema_string: &str) -> Result<Box<JsonValue>, QueryError> {
    serde_json::from_str(schema_string).map_err(|error| {
        execution_error(format!(
            "Delta schemaString could not be parsed during browser snapshot reconstruction: {error}"
        ))
    })
}

fn schema_fields<'a>(schema: &'a JsonValue, context: &str) -> Result<&'a [JsonValue], QueryError> {
    let type_name = schema
        .get("type")
        .and_then(JsonValue::as_str)
        .ok_or_else(|| execution_error(format!("{context} was missing a string 'type' field")))?;
    if type_name != "struct" {
        return Err(execution_error(format!(
            "{context} expected 'type' == 'struct', found '{type_name}'"
        )));
    }

    schema
        .get("fields")
        .and_then(JsonValue::as_array)
        .map(Vec::as_slice)
        .ok_or_else(|| execution_error(format!("{context} was missing a 'fields' array")))
}

fn schema_field_by_name<'a>(fields: &'a [JsonValue], name: &str) -> Option<&'a JsonValue> {
    fields.iter().find(|field| {
        field
            .get("name")
            .and_then(JsonValue::as_str)
            .is_some_and(|field_name| field_name == name)
    })
}

fn partition_column_type_from_schema_field(
    field: &JsonValue,
) -> Result<PartitionColumnType, QueryError> {
    let data_type = field.get("type").ok_or_else(|| {
        execution_error("Delta schema field was missing a 'type' value".to_string())
    })?;
    Ok(partition_column_type_from_schema_type(data_type))
}

fn partition_column_type_from_schema_type(data_type: &JsonValue) -> PartitionColumnType {
    match data_type {
        JsonValue::String(value) => match value.as_str() {
            "string" => PartitionColumnType::String,
            "boolean" => PartitionColumnType::Boolean,
            "byte" | "short" | "integer" | "long" => PartitionColumnType::Int64,
            _ => PartitionColumnType::Unsupported,
        },
        JsonValue::Object(_) => PartitionColumnType::Unsupported,
        _ => PartitionColumnType::Unsupported,
    }
}

fn schema_fields_use_column_mapping(fields: &[JsonValue]) -> Result<bool, QueryError> {
    schema_fields_have_matching_metadata(fields, &|key| key.starts_with("delta.columnMapping."))
}

fn schema_fields_use_generated_columns(fields: &[JsonValue]) -> Result<bool, QueryError> {
    schema_fields_have_matching_metadata(fields, &|key| key == "delta.generationExpression")
}

fn schema_fields_use_identity_columns(fields: &[JsonValue]) -> Result<bool, QueryError> {
    schema_fields_have_matching_metadata(fields, &|key| key.starts_with("delta.identity."))
}

fn schema_fields_use_invariants(fields: &[JsonValue]) -> Result<bool, QueryError> {
    schema_fields_have_matching_metadata(fields, &|key| key == "delta.invariants")
}

fn schema_fields_have_matching_metadata(
    fields: &[JsonValue],
    predicate: &dyn Fn(&str) -> bool,
) -> Result<bool, QueryError> {
    for field in fields {
        if schema_field_has_matching_metadata(field, predicate)? {
            return Ok(true);
        }
    }
    Ok(false)
}

fn schema_field_has_matching_metadata(
    field: &JsonValue,
    predicate: &dyn Fn(&str) -> bool,
) -> Result<bool, QueryError> {
    if let Some(metadata) = field.get("metadata").and_then(JsonValue::as_object) {
        if metadata.keys().any(|key| predicate(key)) {
            return Ok(true);
        }
    }

    let data_type = field.get("type").ok_or_else(|| {
        execution_error("Delta schema field was missing a 'type' value".to_string())
    })?;
    schema_type_has_matching_metadata(data_type, predicate)
}

fn schema_type_has_matching_metadata(
    data_type: &JsonValue,
    predicate: &dyn Fn(&str) -> bool,
) -> Result<bool, QueryError> {
    match data_type {
        JsonValue::String(_) => Ok(false),
        JsonValue::Object(object) => match object.get("type").and_then(JsonValue::as_str) {
            Some("array") => schema_type_has_matching_metadata(
                object.get("elementType").ok_or_else(|| {
                    execution_error("Delta array type was missing elementType".to_string())
                })?,
                predicate,
            ),
            Some("map") => Ok(schema_type_has_matching_metadata(
                object.get("keyType").ok_or_else(|| {
                    execution_error("Delta map type was missing keyType".to_string())
                })?,
                predicate,
            )? || schema_type_has_matching_metadata(
                object.get("valueType").ok_or_else(|| {
                    execution_error("Delta map type was missing valueType".to_string())
                })?,
                predicate,
            )?),
            Some("struct") | Some("variant") => {
                let fields = object
                    .get("fields")
                    .and_then(JsonValue::as_array)
                    .map(Vec::as_slice)
                    .ok_or_else(|| {
                        execution_error("Delta nested struct type was missing fields".to_string())
                    })?;
                schema_fields_have_matching_metadata(fields, predicate)
            }
            Some(_) => Ok(false),
            None => Err(execution_error(
                "Delta complex type was missing a string 'type' field".to_string(),
            )),
        },
        _ => Err(execution_error(
            "Delta schema type was neither a string nor an object".to_string(),
        )),
    }
}

fn schema_fields_use_timestamp_ntz(fields: &[JsonValue]) -> Result<bool, QueryError> {
    for field in fields {
        if schema_field_uses_timestamp_ntz(field)? {
            return Ok(true);
        }
    }
    Ok(false)
}

fn schema_field_uses_timestamp_ntz(field: &JsonValue) -> Result<bool, QueryError> {
    let data_type = field.get("type").ok_or_else(|| {
        execution_error("Delta schema field was missing a 'type' value".to_string())
    })?;
    schema_type_uses_timestamp_ntz(data_type)
}

fn schema_type_uses_timestamp_ntz(data_type: &JsonValue) -> Result<bool, QueryError> {
    match data_type {
        JsonValue::String(value) => Ok(value == "timestamp_ntz"),
        JsonValue::Object(object) => match object.get("type").and_then(JsonValue::as_str) {
            Some("array") => {
                schema_type_uses_timestamp_ntz(object.get("elementType").ok_or_else(|| {
                    execution_error("Delta array type was missing elementType".to_string())
                })?)
            }
            Some("map") => Ok(
                schema_type_uses_timestamp_ntz(object.get("keyType").ok_or_else(|| {
                    execution_error("Delta map type was missing keyType".to_string())
                })?)?
                    || schema_type_uses_timestamp_ntz(object.get("valueType").ok_or_else(
                        || execution_error("Delta map type was missing valueType".to_string()),
                    )?)?,
            ),
            Some("struct") | Some("variant") => {
                let fields = object
                    .get("fields")
                    .and_then(JsonValue::as_array)
                    .map(Vec::as_slice)
                    .ok_or_else(|| {
                        execution_error("Delta nested struct type was missing fields".to_string())
                    })?;
                schema_fields_use_timestamp_ntz(fields)
            }
            Some(_) => Ok(false),
            None => Err(execution_error(
                "Delta complex type was missing a string 'type' field".to_string(),
            )),
        },
        _ => Err(execution_error(
            "Delta schema type was neither a string nor an object".to_string(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    type Admission = Result<(BTreeMap<String, PartitionColumnType>, CapabilityReport), QueryError>;

    const PLAIN_SCHEMA: &str = r#"{"type":"struct","fields":[
        {"name":"id","type":"long","nullable":true,"metadata":{}},
        {"name":"region","type":"string","nullable":true,"metadata":{}},
        {"name":"active","type":"boolean","nullable":true,"metadata":{}}]}"#;

    const TYPED_PARTITIONS_SCHEMA: &str = r#"{"type":"struct","fields":[
        {"name":"s","type":"string","nullable":true,"metadata":{}},
        {"name":"b","type":"byte","nullable":true,"metadata":{}},
        {"name":"sh","type":"short","nullable":true,"metadata":{}},
        {"name":"i","type":"integer","nullable":true,"metadata":{}},
        {"name":"l","type":"long","nullable":true,"metadata":{}},
        {"name":"f","type":"boolean","nullable":true,"metadata":{}},
        {"name":"d","type":"decimal(10,2)","nullable":true,"metadata":{}},
        {"name":"t","type":"timestamp","nullable":true,"metadata":{}},
        {"name":"st","type":{"type":"struct","fields":[]},"nullable":true,"metadata":{}}]}"#;

    fn v1() -> JsonValue {
        json!({"minReaderVersion": 1, "minWriterVersion": 2})
    }

    fn config(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
            .collect()
    }

    fn names(values: &[&str]) -> Vec<String> {
        values.iter().map(|value| (*value).to_owned()).collect()
    }

    /// Runs the shipped production classifier.
    fn admit(
        protocol: JsonValue,
        schema: &str,
        partition_columns: &[&str],
        pairs: &[(&str, &str)],
    ) -> Admission {
        classify_snapshot_metadata(
            protocol,
            schema.to_owned(),
            names(partition_columns),
            config(pairs),
        )
    }

    fn report(pairs: &[(CapabilityKey, CapabilityState)]) -> CapabilityReport {
        CapabilityReport::from_pairs(pairs.iter().copied())
    }

    /// The expected outcome of one admission case.
    enum Expected {
        /// Admitted with these partition types and native-only capabilities.
        Admitted(
            &'static [(&'static str, PartitionColumnType)],
            &'static [CapabilityKey],
        ),
        /// Malformed metadata: `ExecutionFailed` with a message that starts like this.
        Malformed(&'static str),
        /// Enabled features the browser never reads: `UnsupportedFeature` naming them.
        Terminal(&'static str),
        /// Features the protocol does not define: `UnsupportedFeature` naming them.
        Unknown(&'static str),
    }

    /// Expected outcomes follow the Delta protocol: a feature counts only when the protocol versions
    /// or feature lists support it and its table property or schema metadata turns it on.
    #[test]
    fn admission_corpus_has_literal_outcomes() {
        use Expected::{Admitted, Malformed, Terminal, Unknown};

        type Case<'a> = (
            &'a str,
            JsonValue,
            &'a str,
            &'a [&'a str],
            &'a [(&'a str, &'a str)],
            Expected,
        );
        let corpus: &[Case] = &[
            (
                "plain v1 table",
                v1(),
                PLAIN_SCHEMA,
                &["region"],
                &[],
                Admitted(&[("region", PartitionColumnType::String)], &[]),
            ),
            (
                "typed partitions",
                v1(),
                TYPED_PARTITIONS_SCHEMA,
                &["s", "b", "sh", "i", "l", "f", "d", "t", "st"],
                &[],
                Admitted(
                    &[
                        ("s", PartitionColumnType::String),
                        ("b", PartitionColumnType::Int64),
                        ("sh", PartitionColumnType::Int64),
                        ("i", PartitionColumnType::Int64),
                        ("l", PartitionColumnType::Int64),
                        ("f", PartitionColumnType::Boolean),
                        ("d", PartitionColumnType::Unsupported),
                        ("t", PartitionColumnType::Unsupported),
                        ("st", PartitionColumnType::Unsupported),
                    ],
                    &[],
                ),
            ),
            (
                "partition absent from schema",
                v1(),
                PLAIN_SCHEMA,
                &["missing"],
                &[],
                Malformed("partition column 'missing' was absent from the Delta schema"),
            ),
            (
                "schema is not json",
                v1(),
                "{not json",
                &[],
                &[],
                Malformed("Delta schemaString could not be parsed"),
            ),
            (
                "schema root is not a struct",
                v1(),
                r#"{"type":"array","fields":[]}"#,
                &[],
                &[],
                Malformed("Delta schema root expected 'type' == 'struct', found 'array'"),
            ),
            (
                "schema field lacks type",
                v1(),
                r#"{"type":"struct","fields":[{"name":"x"}]}"#,
                &[],
                &[],
                Malformed("Delta schema field was missing a 'type' value"),
            ),
            (
                "schema struct lacks fields",
                v1(),
                r#"{"type":"struct"}"#,
                &[],
                &[],
                Malformed("Delta schema root was missing a 'fields' array"),
            ),
            (
                "malformed protocol",
                json!({"minReaderVersion": "one", "minWriterVersion": 2}),
                PLAIN_SCHEMA,
                &[],
                &[],
                Malformed("invalid selected Delta protocol: "),
            ),
            (
                "change data feed at writer 4",
                json!({"minReaderVersion": 1, "minWriterVersion": 4}),
                PLAIN_SCHEMA,
                &[],
                &[("delta.enableChangeDataFeed", "TRUE")],
                Admitted(&[], &[CapabilityKey::ChangeDataFeed]),
            ),
            (
                "change data feed writer 7 without feature",
                json!({"minReaderVersion": 1, "minWriterVersion": 7, "writerFeatures": []}),
                PLAIN_SCHEMA,
                &[],
                &[("delta.enableChangeDataFeed", "true")],
                Admitted(&[], &[]),
            ),
            (
                "column mapping nested in array struct",
                v1(),
                r#"{"type":"struct","fields":[{"name":"a","type":{"type":"array","elementType":{"type":"struct","fields":[{"name":"m","type":"long","nullable":true,"metadata":{"delta.columnMapping.id":3}}]},"containsNull":true},"nullable":true,"metadata":{}}]}"#,
                &[],
                &[],
                Admitted(&[], &[CapabilityKey::ColumnMapping]),
            ),
            (
                "column mapping mode none",
                v1(),
                PLAIN_SCHEMA,
                &[],
                &[("delta.columnMapping.mode", "none")],
                Admitted(&[], &[]),
            ),
            (
                "deletion vectors by protocol and flag",
                json!({"minReaderVersion": 3, "minWriterVersion": 7, "readerFeatures": ["deletionVectors"], "writerFeatures": ["deletionVectors"]}),
                PLAIN_SCHEMA,
                &[],
                &[("delta.enableDeletionVectors", "true")],
                Admitted(&[], &[CapabilityKey::DeletionVectors]),
            ),
            (
                "deletion vectors feature without flag",
                json!({"minReaderVersion": 3, "minWriterVersion": 7, "readerFeatures": ["deletionVectors"], "writerFeatures": ["deletionVectors"]}),
                PLAIN_SCHEMA,
                &[],
                &[],
                Admitted(&[], &[]),
            ),
            (
                "timestamp_ntz column",
                v1(),
                r#"{"type":"struct","fields":[{"name":"ts","type":"timestamp_ntz","nullable":true,"metadata":{}}]}"#,
                &[],
                &[],
                Admitted(&[], &[CapabilityKey::TimestampNtz]),
            ),
            (
                "timestamp_ntz inside map",
                v1(),
                r#"{"type":"struct","fields":[{"name":"m","type":{"type":"map","keyType":"string","valueType":"timestamp_ntz","valueContainsNull":true},"nullable":true,"metadata":{}}]}"#,
                &[],
                &[],
                Admitted(&[], &[CapabilityKey::TimestampNtz]),
            ),
            (
                "malformed map type",
                v1(),
                r#"{"type":"struct","fields":[{"name":"m","type":{"type":"map","valueType":"string"},"nullable":true,"metadata":{}}]}"#,
                &[],
                &[],
                Malformed("Delta map type was missing keyType"),
            ),
            (
                "complex type lacks string type",
                v1(),
                r#"{"type":"struct","fields":[{"name":"m","type":{"foo":1},"nullable":true,"metadata":{}}]}"#,
                &[],
                &[],
                Malformed("Delta complex type was missing a string 'type' field"),
            ),
            (
                "append only flag is terminal",
                v1(),
                PLAIN_SCHEMA,
                &[],
                &[("delta.appendOnly", "true")],
                Terminal("appendOnly"),
            ),
            (
                "append only flag false is admitted",
                v1(),
                PLAIN_SCHEMA,
                &[],
                &[("delta.appendOnly", "false")],
                Admitted(&[], &[]),
            ),
            (
                "unknown reader feature",
                json!({"minReaderVersion": 3, "minWriterVersion": 7, "readerFeatures": ["fooBar"], "writerFeatures": []}),
                PLAIN_SCHEMA,
                &[],
                &[],
                Unknown("fooBar"),
            ),
            (
                "unknown writer feature",
                json!({"minReaderVersion": 1, "minWriterVersion": 7, "writerFeatures": ["zzzUnknown"]}),
                PLAIN_SCHEMA,
                &[],
                &[],
                Unknown("zzzUnknown"),
            ),
            (
                "generated columns are terminal",
                json!({"minReaderVersion": 1, "minWriterVersion": 4}),
                r#"{"type":"struct","fields":[{"name":"g","type":"long","nullable":true,"metadata":{"delta.generationExpression":"id + 1"}}]}"#,
                &[],
                &[],
                Terminal("generatedColumns"),
            ),
            (
                "invariants are terminal",
                v1(),
                r#"{"type":"struct","fields":[{"name":"c","type":"long","nullable":true,"metadata":{"delta.invariants":"{\"expression\":{\"expression\":\"c > 0\"}}"}}]}"#,
                &[],
                &[],
                Terminal("invariants"),
            ),
            (
                "identity columns are terminal",
                json!({"minReaderVersion": 1, "minWriterVersion": 6}),
                r#"{"type":"struct","fields":[{"name":"k","type":"long","nullable":true,"metadata":{"delta.identity.start":1}}]}"#,
                &[],
                &[],
                Terminal("identityColumns"),
            ),
            (
                "check constraints are terminal",
                json!({"minReaderVersion": 1, "minWriterVersion": 3}),
                PLAIN_SCHEMA,
                &[],
                &[("delta.constraints.positive", "c > 0")],
                Terminal("checkConstraints"),
            ),
            (
                "row tracking is terminal",
                json!({"minReaderVersion": 1, "minWriterVersion": 7, "writerFeatures": ["rowTracking"]}),
                PLAIN_SCHEMA,
                &[],
                &[("delta.enableRowTracking", "true")],
                Terminal("rowTracking"),
            ),
            (
                "in-commit timestamps are terminal",
                json!({"minReaderVersion": 1, "minWriterVersion": 7, "writerFeatures": ["inCommitTimestamp"]}),
                PLAIN_SCHEMA,
                &[],
                &[("delta.enableInCommitTimestamps", "true")],
                Terminal("inCommitTimestamp"),
            ),
            (
                "iceberg compat v2 is terminal",
                json!({"minReaderVersion": 1, "minWriterVersion": 7, "writerFeatures": ["icebergCompatV2"]}),
                PLAIN_SCHEMA,
                &[],
                &[("delta.enableIcebergCompatV2", "true")],
                Terminal("icebergCompatV2"),
            ),
            (
                "legacy writer version enables three features at once",
                json!({"minReaderVersion": 1, "minWriterVersion": 4}),
                r#"{"type":"struct","fields":[{"name":"g","type":"long","nullable":true,"metadata":{"delta.generationExpression":"id","delta.invariants":"{}"}}]}"#,
                &[],
                &[("delta.constraints.positive", "g > 0")],
                Terminal("checkConstraints, generatedColumns, invariants"),
            ),
            (
                "listed but disabled features are admitted",
                json!({"minReaderVersion": 3, "minWriterVersion": 7, "readerFeatures": ["typeWidening"], "writerFeatures": ["typeWidening", "rowTracking", "inCommitTimestamp", "icebergCompatV1"]}),
                PLAIN_SCHEMA,
                &[],
                &[],
                Admitted(&[], &[]),
            ),
            (
                "known feature without a switch is terminal, not unknown",
                json!({"minReaderVersion": 3, "minWriterVersion": 7, "readerFeatures": ["catalogManaged"], "writerFeatures": ["catalogManaged"]}),
                PLAIN_SCHEMA,
                &[],
                &[],
                Terminal("catalogManaged"),
            ),
        ];

        for (name, protocol, schema, partition_columns, pairs, expected) in corpus {
            let actual = admit(protocol.clone(), schema, partition_columns, pairs);
            let (code, message) = match expected {
                Admitted(partitions, capabilities) => {
                    let partitions = partitions
                        .iter()
                        .map(|(name, kind)| ((*name).to_owned(), *kind))
                        .collect();
                    let capabilities = CapabilityReport::from_pairs(
                        capabilities
                            .iter()
                            .map(|key| (*key, CapabilityState::NativeOnly)),
                    );
                    assert_eq!(actual, Ok((partitions, capabilities)), "case `{name}`");
                    continue;
                }
                Malformed(message) => (QueryErrorCode::ExecutionFailed, (*message).to_owned()),
                Terminal(features) => (
                    QueryErrorCode::UnsupportedFeature,
                    format!("browser snapshot reconstruction classifies Delta feature(s) as terminal unsupported for browser routing: {features}"),
                ),
                Unknown(features) => (
                    QueryErrorCode::UnsupportedFeature,
                    format!("browser snapshot reconstruction does not support unknown Delta protocol feature(s): {features}"),
                ),
            };
            let error = actual.expect_err(name);
            assert_eq!(error.code, code, "case `{name}`");
            match expected {
                Malformed(_) => assert!(
                    error.message.starts_with(&message),
                    "case `{name}`: {}",
                    error.message
                ),
                _ => assert_eq!(error.message, message, "case `{name}`"),
            }
        }
    }

    #[test]
    fn partition_columns_map_to_browser_partition_types() {
        let (partitions, capabilities) = admit(
            v1(),
            TYPED_PARTITIONS_SCHEMA,
            &["s", "b", "sh", "i", "l", "f", "d", "t", "st"],
            &[],
        )
        .expect("plain typed partitions are admitted");

        let expected: BTreeMap<String, PartitionColumnType> = [
            ("s", PartitionColumnType::String),
            ("b", PartitionColumnType::Int64),
            ("sh", PartitionColumnType::Int64),
            ("i", PartitionColumnType::Int64),
            ("l", PartitionColumnType::Int64),
            ("f", PartitionColumnType::Boolean),
            ("d", PartitionColumnType::Unsupported),
            ("t", PartitionColumnType::Unsupported),
            ("st", PartitionColumnType::Unsupported),
        ]
        .into_iter()
        .map(|(name, kind)| (name.to_owned(), kind))
        .collect();
        assert_eq!(partitions, expected);
        assert_eq!(capabilities, CapabilityReport::default());
    }

    #[test]
    fn partition_column_absent_from_schema_is_execution_failure() {
        let error = admit(v1(), PLAIN_SCHEMA, &["missing"], &[]).unwrap_err();
        assert_eq!(error.code, QueryErrorCode::ExecutionFailed);
        assert_eq!(
            error.message,
            "partition column 'missing' was absent from the Delta schema during browser snapshot reconstruction"
        );
    }

    #[test]
    fn malformed_schema_and_protocol_are_execution_failures() {
        let schema_error = admit(v1(), "{not json", &[], &[]).unwrap_err();
        assert_eq!(schema_error.code, QueryErrorCode::ExecutionFailed);
        assert!(schema_error.message.starts_with(
            "Delta schemaString could not be parsed during browser snapshot reconstruction: "
        ));

        let protocol_error = admit(
            json!({"minReaderVersion": "one", "minWriterVersion": 2}),
            PLAIN_SCHEMA,
            &[],
            &[],
        )
        .unwrap_err();
        assert_eq!(protocol_error.code, QueryErrorCode::ExecutionFailed);
        assert!(protocol_error
            .message
            .starts_with("invalid selected Delta protocol: "));
    }

    #[test]
    fn terminal_feature_flag_is_refused_as_unsupported() {
        let error = admit(v1(), PLAIN_SCHEMA, &[], &[("delta.appendOnly", "true")]).unwrap_err();
        assert_eq!(error.code, QueryErrorCode::UnsupportedFeature);
        assert_eq!(
            error.message,
            "browser snapshot reconstruction classifies Delta feature(s) as terminal unsupported for browser routing: appendOnly"
        );
    }

    #[test]
    fn unknown_protocol_feature_is_refused_as_unsupported() {
        let error = admit(
            json!({"minReaderVersion": 3, "minWriterVersion": 7, "readerFeatures": ["fooBar"], "writerFeatures": []}),
            PLAIN_SCHEMA,
            &[],
            &[],
        )
        .unwrap_err();
        assert_eq!(error.code, QueryErrorCode::UnsupportedFeature);
        assert_eq!(
            error.message,
            "browser snapshot reconstruction does not support unknown Delta protocol feature(s): fooBar"
        );
    }

    #[test]
    fn native_only_features_are_reported_not_refused() {
        let timestamp_ntz = admit(
            v1(),
            r#"{"type":"struct","fields":[{"name":"ts","type":"timestamp_ntz","nullable":true,"metadata":{}}]}"#,
            &[],
            &[],
        )
        .expect("native-only timestamp_ntz is reported");
        assert_eq!(
            timestamp_ntz.1,
            report(&[(CapabilityKey::TimestampNtz, CapabilityState::NativeOnly)])
        );

        let column_mapping = admit(
            v1(),
            r#"{"type":"struct","fields":[{"name":"a","type":{"type":"array","elementType":{"type":"struct","fields":[{"name":"m","type":"long","nullable":true,"metadata":{"delta.columnMapping.id":3}}]},"containsNull":true},"nullable":true,"metadata":{}}]}"#,
            &[],
            &[],
        )
        .expect("native-only column mapping is reported");
        assert_eq!(
            column_mapping.1,
            report(&[(CapabilityKey::ColumnMapping, CapabilityState::NativeOnly)])
        );

        let change_data_feed = admit(
            json!({"minReaderVersion": 1, "minWriterVersion": 4}),
            PLAIN_SCHEMA,
            &[],
            &[("delta.enableChangeDataFeed", "TRUE")],
        )
        .expect("native-only change data feed is reported");
        assert_eq!(
            change_data_feed.1,
            report(&[(CapabilityKey::ChangeDataFeed, CapabilityState::NativeOnly)])
        );

        let deletion_vectors = admit(
            json!({"minReaderVersion": 3, "minWriterVersion": 7, "readerFeatures": ["deletionVectors"], "writerFeatures": ["deletionVectors"]}),
            PLAIN_SCHEMA,
            &[],
            &[("delta.enableDeletionVectors", "true")],
        )
        .expect("native-only deletion vectors are reported");
        assert_eq!(
            deletion_vectors.1,
            report(&[(CapabilityKey::DeletionVectors, CapabilityState::NativeOnly)])
        );
    }

    #[test]
    fn change_data_feed_flag_without_writer_feature_is_not_reported() {
        let (_, capabilities) = admit(
            json!({"minReaderVersion": 1, "minWriterVersion": 7, "writerFeatures": []}),
            PLAIN_SCHEMA,
            &[],
            &[("delta.enableChangeDataFeed", "true")],
        )
        .expect("writer 7 without changeDataFeed is admitted");
        assert_eq!(capabilities, CapabilityReport::default());
    }

    #[test]
    fn column_mapping_mode_none_is_not_reported() {
        let (_, capabilities) = admit(
            v1(),
            PLAIN_SCHEMA,
            &[],
            &[("delta.columnMapping.mode", "none")],
        )
        .expect("mode none is admitted");
        assert_eq!(capabilities, CapabilityReport::default());
    }
}
