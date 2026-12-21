use std::collections::BTreeSet;
use std::error::Error as StdError;
use std::future::Future;
use std::path::PathBuf;

#[cfg(feature = "datafusion")]
use deltalake::datafusion::common::DataFusionError;
use deltalake::kernel::{DataType, PrimitiveType, StructField};
use deltalake::table::config::TablePropertiesExt;
use deltalake::table::normalize_table_url;
use deltalake::table::state::DeltaTableState;
use deltalake::{DeltaTableError, ObjectStoreError};
use query_contract::{
    delta_protocol_feature, CapabilityKey, CapabilityReport, CapabilityState,
    DeltaProtocolFeature as KnownDeltaFeature, DeltaProtocolFeatureClass as KnownFeatureClass,
    DeltaProtocolFeatureEnablement as KnownFeatureEnablement,
    DeltaProtocolFeatureKind as KnownFeatureKind, ExecutionTarget, QueryError, QueryErrorCode,
    KNOWN_DELTA_PROTOCOL_FEATURES as KNOWN_DELTA_FEATURES,
};
use url::Url;

pub fn run_on_runtime<F, T>(
    future: F,
    panic_message: &'static str,
    target: ExecutionTarget,
) -> Result<T, QueryError>
where
    F: Future<Output = Result<T, QueryError>> + Send + 'static,
    T: Send + 'static,
{
    if tokio::runtime::Handle::try_current().is_ok() {
        std::thread::spawn(move || {
            tokio::runtime::Runtime::new()
                .map_err(|error| map_runtime_creation_error(error, target))?
                .block_on(future)
        })
        .join()
        .map_err(|_| QueryError::new(QueryErrorCode::ExecutionFailed, panic_message, target))?
    } else {
        tokio::runtime::Runtime::new()
            .map_err(|error| map_runtime_creation_error(error, target))?
            .block_on(future)
    }
}

pub fn validate_snapshot_version(
    snapshot_version: Option<i64>,
    target: ExecutionTarget,
) -> Result<(), QueryError> {
    if let Some(snapshot_version) = snapshot_version {
        if snapshot_version < 0 {
            return Err(QueryError::new(
                QueryErrorCode::InvalidRequest,
                format!(
                    "snapshot_version must be greater than or equal to 0, got {snapshot_version}"
                ),
                target,
            ));
        }
    }

    Ok(())
}

pub fn snapshot_version_for_delta(
    snapshot_version: Option<i64>,
    target: ExecutionTarget,
) -> Result<Option<u64>, QueryError> {
    validate_snapshot_version(snapshot_version, target)?;
    Ok(snapshot_version.map(|snapshot_version| snapshot_version as u64))
}

pub fn snapshot_version_from_delta(
    snapshot_version: u64,
    target: ExecutionTarget,
) -> Result<i64, QueryError> {
    i64::try_from(snapshot_version).map_err(|_| {
        QueryError::new(
            QueryErrorCode::UnsupportedFeature,
            format!(
                "Delta snapshot version {snapshot_version} exceeds Axon's supported version range"
            ),
            target,
        )
    })
}

pub fn normalize_table_uri(table_uri: &str, target: ExecutionTarget) -> Result<Url, QueryError> {
    let table_uri = table_uri.trim();
    if table_uri.is_empty() {
        return Err(QueryError::new(
            QueryErrorCode::InvalidRequest,
            "table_uri must not be empty",
            target,
        ));
    }

    if table_uri.contains("://") {
        let url = Url::parse(table_uri).map_err(|error| {
            QueryError::new(
                QueryErrorCode::InvalidRequest,
                format!("invalid table location: {error}"),
                target,
            )
        })?;

        if url.scheme() == "file" {
            return normalize_local_path(
                url.to_file_path().map_err(|_| {
                    QueryError::new(
                        QueryErrorCode::InvalidRequest,
                        format!("invalid file table location: {table_uri}"),
                        target,
                    )
                })?,
                target,
            );
        }

        Ok(url)
    } else {
        normalize_local_path(PathBuf::from(table_uri), target)
    }
}

pub fn canonical_table_policy_key(
    table_uri: &str,
    target: ExecutionTarget,
) -> Result<String, QueryError> {
    let normalized = normalize_table_uri(table_uri, target)?;
    Ok(canonical_table_policy_key_from_url(&normalized))
}

pub fn canonical_table_policy_key_from_url(table_uri: &Url) -> String {
    normalize_table_url(table_uri).to_string()
}

pub fn required_table_capabilities(snapshot: &DeltaTableState) -> CapabilityReport {
    let schema = snapshot.schema();
    let mut report = CapabilityReport::default();

    if table_uses_change_data_feed(snapshot) {
        report.insert(CapabilityKey::ChangeDataFeed, CapabilityState::NativeOnly);
    }

    if schema.fields().any(field_uses_column_mapping) {
        report.insert(CapabilityKey::ColumnMapping, CapabilityState::NativeOnly);
    }

    if table_uses_deletion_vectors(snapshot) {
        report.insert(CapabilityKey::DeletionVectors, CapabilityState::NativeOnly);
    }

    if schema.fields().any(field_uses_timestamp_ntz) {
        report.insert(CapabilityKey::TimestampNtz, CapabilityState::NativeOnly);
    }

    report
}

pub fn terminally_unsupported_table_features(snapshot: &DeltaTableState) -> Vec<String> {
    enabled_delta_features(snapshot)
        .into_iter()
        .filter(|feature| feature.class == KnownFeatureClass::TerminalUnsupported)
        .map(|feature| feature.name.to_string())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

pub fn map_delta_error(error: DeltaTableError, target: ExecutionTarget) -> QueryError {
    match error {
        DeltaTableError::InvalidTableLocation(message) => QueryError::new(
            QueryErrorCode::InvalidRequest,
            format!("invalid table location: {message}"),
            target,
        ),
        DeltaTableError::NotATable(message) => QueryError::new(
            QueryErrorCode::InvalidRequest,
            format!("not a delta table: {message}"),
            target,
        ),
        DeltaTableError::NotInitialized => QueryError::new(
            QueryErrorCode::InvalidRequest,
            "table location is not initialized as a Delta table",
            target,
        ),
        DeltaTableError::InvalidVersion(version) => QueryError::new(
            QueryErrorCode::InvalidRequest,
            format!("snapshot version {version} is not available for this table"),
            target,
        ),
        DeltaTableError::MissingFeature { feature, url } => QueryError::new(
            QueryErrorCode::UnsupportedFeature,
            format!("missing runtime feature '{feature}' for table location {url}"),
            target,
        ),
        DeltaTableError::ObjectStore { source } => map_object_store_error(source, target),
        DeltaTableError::KernelError(source) => {
            if let Some(mapped) =
                query_error_from_unavailable_snapshot_message(&source.to_string(), target)
            {
                mapped
            } else if let Some(mapped) =
                query_error_from_unsupported_protocol_feature_message(&source.to_string(), target)
            {
                mapped
            } else {
                QueryError::new(
                    QueryErrorCode::ExecutionFailed,
                    format!("Kernel error: {source}"),
                    target,
                )
            }
        }
        DeltaTableError::Generic(message) => {
            if let Some(mapped) = query_error_from_unavailable_snapshot_message(&message, target) {
                mapped
            } else if let Some(mapped) =
                query_error_from_unsupported_protocol_feature_message(&message, target)
            {
                mapped
            } else {
                QueryError::new(
                    QueryErrorCode::ExecutionFailed,
                    format!("Generic DeltaTable error: {message}"),
                    target,
                )
            }
        }
        other => QueryError::new(QueryErrorCode::ExecutionFailed, other.to_string(), target),
    }
}

pub fn query_error_from_object_store_error(
    error: &ObjectStoreError,
    target: ExecutionTarget,
) -> QueryError {
    match error {
        ObjectStoreError::PermissionDenied { .. } | ObjectStoreError::Unauthenticated { .. } => {
            QueryError::new(QueryErrorCode::AccessDenied, error.to_string(), target)
        }
        ObjectStoreError::NotFound { source, .. }
            if error_chain_indicates_access_denied(source.as_ref()) =>
        {
            QueryError::new(QueryErrorCode::AccessDenied, error.to_string(), target)
        }
        ObjectStoreError::NotFound { .. } => QueryError::new(
            QueryErrorCode::ObjectStoreProtocol,
            error.to_string(),
            target,
        ),
        ObjectStoreError::InvalidPath { .. } | ObjectStoreError::UnknownConfigurationKey { .. } => {
            QueryError::new(QueryErrorCode::InvalidRequest, error.to_string(), target)
        }
        ObjectStoreError::NotSupported { .. } | ObjectStoreError::NotImplemented { .. } => {
            QueryError::new(
                QueryErrorCode::UnsupportedFeature,
                error.to_string(),
                target,
            )
        }
        _ => QueryError::new(QueryErrorCode::ExecutionFailed, error.to_string(), target),
    }
}

pub fn map_object_store_error(error: ObjectStoreError, target: ExecutionTarget) -> QueryError {
    query_error_from_object_store_error(&error, target)
}

fn error_chain_indicates_access_denied(error: &(dyn StdError + 'static)) -> bool {
    let mut current = Some(error);
    while let Some(candidate) = current {
        if candidate
            .downcast_ref::<std::io::Error>()
            .is_some_and(|io_error| io_error.kind() == std::io::ErrorKind::PermissionDenied)
            || message_indicates_filesystem_access_denied(&candidate.to_string())
        {
            return true;
        }
        current = candidate.source();
    }
    false
}

fn message_indicates_filesystem_access_denied(message: &str) -> bool {
    let normalized = message.to_ascii_lowercase();
    normalized.contains("permission denied")
        || normalized.contains("access denied")
        || normalized.contains("operation not permitted")
        || normalized.contains("(os error 1)")
        || normalized.contains("(os error 13)")
}

#[cfg(feature = "datafusion")]
pub fn map_datafusion_error(error: DataFusionError, target: ExecutionTarget) -> QueryError {
    if let Some(object_store_error) = find_object_store_error(&error) {
        return query_error_from_object_store_error(object_store_error, target);
    }

    query_error_from_datafusion_error(&error, target).unwrap_or_else(|| {
        QueryError::new(QueryErrorCode::ExecutionFailed, error.to_string(), target)
    })
}

pub fn query_error_from_unavailable_snapshot_message(
    message: &str,
    target: ExecutionTarget,
) -> Option<QueryError> {
    let normalized = message.to_ascii_lowercase();
    let snapshot_unavailable = normalized.contains("specified end version")
        || normalized.contains("provided snapshot version does not match the requested version")
        || normalized.contains("snapshot version is not available");

    snapshot_unavailable.then(|| {
        QueryError::new(
            QueryErrorCode::InvalidRequest,
            format!("requested snapshot version is not available: {message}"),
            target,
        )
    })
}

fn query_error_from_unsupported_protocol_feature_message(
    message: &str,
    target: ExecutionTarget,
) -> Option<QueryError> {
    let normalized = message.to_ascii_lowercase();
    let unsupported_protocol_feature = normalized.contains("unknown feature")
        || normalized.contains("unsupported feature")
        || (normalized.contains("feature '") && normalized.contains("is not supported"))
        || normalized.contains("catalog-managed table requires max_catalog_version")
        || normalized.contains("unsupported minimum reader version")
        || normalized.contains("unsupported minimum writer version");

    unsupported_protocol_feature.then(|| {
        let message = if normalized.contains("catalog-managed table requires max_catalog_version") {
            format!(
                "Delta protocol feature is not supported safely: catalogManaged requires catalog version support: {message}"
            )
        } else {
            format!("Delta protocol feature is not supported safely: {message}")
        };
        QueryError::new(
            QueryErrorCode::UnsupportedFeature,
            message,
            target,
        )
    })
}

#[cfg(feature = "datafusion")]
fn find_object_store_error<'a>(
    error: &'a (dyn StdError + 'static),
) -> Option<&'a ObjectStoreError> {
    let mut current = Some(error);
    while let Some(candidate) = current {
        if let Some(object_store_error) = candidate.downcast_ref::<ObjectStoreError>() {
            return Some(object_store_error);
        }
        current = candidate.source();
    }
    None
}

fn table_uses_change_data_feed(snapshot: &DeltaTableState) -> bool {
    if !snapshot.table_config().enable_change_data_feed() {
        return false;
    }

    let protocol = snapshot.protocol();
    if protocol.min_writer_version() == 7 {
        return protocol_has_writer_feature(protocol, "changeDataFeed");
    }

    protocol.min_writer_version() >= 4
}

fn table_uses_deletion_vectors(snapshot: &DeltaTableState) -> bool {
    if snapshot
        .log_data()
        .iter()
        .any(|file| file.deletion_vector_descriptor().is_some())
    {
        return true;
    }

    snapshot.table_config().enable_deletion_vectors == Some(true)
        && (protocol_has_reader_feature(snapshot.protocol(), "deletionVectors")
            || protocol_has_writer_feature(snapshot.protocol(), "deletionVectors"))
}

pub fn unknown_table_protocol_features(snapshot: &DeltaTableState) -> Vec<String> {
    unknown_protocol_features(snapshot.protocol())
}

pub fn table_uses_unknown_protocol_features(snapshot: &DeltaTableState) -> bool {
    !unknown_table_protocol_features(snapshot).is_empty()
}

fn unknown_protocol_features(protocol: &deltalake::kernel::Protocol) -> Vec<String> {
    protocol_feature_set(protocol)
        .into_iter()
        .filter(|feature| !protocol_feature_is_known(feature))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

fn protocol_feature_set(protocol: &deltalake::kernel::Protocol) -> Vec<String> {
    protocol
        .reader_features()
        .into_iter()
        .flat_map(|features| features.iter())
        .chain(
            protocol
                .writer_features()
                .into_iter()
                .flat_map(|features| features.iter()),
        )
        .map(ToString::to_string)
        .collect()
}

fn enabled_delta_features(snapshot: &DeltaTableState) -> Vec<&'static KnownDeltaFeature> {
    KNOWN_DELTA_FEATURES
        .iter()
        .filter(|feature| delta_feature_is_enabled(snapshot, feature))
        .collect()
}

fn delta_feature_is_enabled(snapshot: &DeltaTableState, feature: &KnownDeltaFeature) -> bool {
    if !delta_feature_is_supported_in_protocol(snapshot.protocol(), feature) {
        return false;
    }

    let configuration = snapshot.metadata().configuration();

    match feature.enablement {
        KnownFeatureEnablement::AlwaysIfSupported => true,
        KnownFeatureEnablement::BoolFlag(key) => configuration_value_is_true(configuration, key),
        KnownFeatureEnablement::ColumnMappingMode => configuration
            .get("delta.columnMapping.mode")
            .is_some_and(|value| !value.eq_ignore_ascii_case("none")),
        KnownFeatureEnablement::ConfigurationPrefix(prefix) => {
            configuration.keys().any(|key| key.starts_with(prefix))
        }
        KnownFeatureEnablement::RowTracking => {
            configuration_value_is_true(configuration, "delta.enableRowTracking")
                && !configuration_value_is_true(configuration, "delta.rowTrackingSuspended")
        }
        KnownFeatureEnablement::SchemaGeneratedColumns => {
            snapshot.schema().fields().any(field_uses_generated_columns)
        }
        KnownFeatureEnablement::SchemaIdentityColumns => {
            snapshot.schema().fields().any(field_uses_identity_columns)
        }
        KnownFeatureEnablement::SchemaInvariants => {
            snapshot.schema().fields().any(field_uses_invariants)
        }
    }
}

fn delta_feature_is_supported_in_protocol(
    protocol: &deltalake::kernel::Protocol,
    feature: &KnownDeltaFeature,
) -> bool {
    match feature.kind {
        KnownFeatureKind::Writer => {
            if protocol.min_writer_version() < 7 {
                protocol.min_writer_version() >= feature.min_writer_version
            } else {
                protocol_has_writer_feature(protocol, feature.name)
            }
        }
        KnownFeatureKind::ReaderWriter => {
            let reader_supported = if protocol.min_reader_version() < 3 {
                protocol.min_reader_version() >= feature.min_reader_version
            } else {
                protocol_has_reader_feature(protocol, feature.name)
            };
            let writer_supported = if protocol.min_writer_version() < 7 {
                protocol.min_writer_version() >= feature.min_writer_version
            } else {
                protocol_has_writer_feature(protocol, feature.name)
            };

            reader_supported && writer_supported
        }
    }
}

fn configuration_value_is_true(
    configuration: &std::collections::HashMap<String, String>,
    key: &str,
) -> bool {
    configuration
        .get(key)
        .is_some_and(|value| value.eq_ignore_ascii_case("true"))
}

fn protocol_has_reader_feature(protocol: &deltalake::kernel::Protocol, feature_name: &str) -> bool {
    protocol.reader_features().is_some_and(|features| {
        features
            .iter()
            .any(|feature| feature.to_string() == feature_name)
    })
}

fn protocol_has_writer_feature(protocol: &deltalake::kernel::Protocol, feature_name: &str) -> bool {
    protocol.writer_features().is_some_and(|features| {
        features
            .iter()
            .any(|feature| feature.to_string() == feature_name)
    })
}

fn protocol_feature_is_known(feature_name: &str) -> bool {
    delta_protocol_feature(feature_name).is_some()
}

fn field_uses_timestamp_ntz(field: &StructField) -> bool {
    data_type_uses_timestamp_ntz(&field.data_type)
}

fn data_type_uses_timestamp_ntz(data_type: &DataType) -> bool {
    match data_type {
        DataType::Primitive(PrimitiveType::TimestampNtz) => true,
        DataType::Array(array_type) => data_type_uses_timestamp_ntz(array_type.element_type()),
        DataType::Struct(struct_type) | DataType::Variant(struct_type) => {
            struct_type.fields().any(field_uses_timestamp_ntz)
        }
        DataType::Map(map_type) => {
            data_type_uses_timestamp_ntz(map_type.key_type())
                || data_type_uses_timestamp_ntz(map_type.value_type())
        }
        DataType::Primitive(_) => false,
    }
}

fn field_uses_column_mapping(field: &StructField) -> bool {
    field_has_matching_metadata(field, &|key| key.starts_with("delta.columnMapping."))
}

fn field_uses_generated_columns(field: &StructField) -> bool {
    field_has_matching_metadata(field, &|key| key == "delta.generationExpression")
}

fn field_uses_identity_columns(field: &StructField) -> bool {
    field_has_matching_metadata(field, &|key| key.starts_with("delta.identity."))
}

fn field_uses_invariants(field: &StructField) -> bool {
    field_has_matching_metadata(field, &|key| key == "delta.invariants")
}

fn field_has_matching_metadata(field: &StructField, predicate: &dyn Fn(&str) -> bool) -> bool {
    field.metadata.keys().any(|key| predicate(key))
        || data_type_has_matching_metadata(&field.data_type, predicate)
}

fn data_type_has_matching_metadata(data_type: &DataType, predicate: &dyn Fn(&str) -> bool) -> bool {
    match data_type {
        DataType::Array(array_type) => {
            data_type_has_matching_metadata(array_type.element_type(), predicate)
        }
        DataType::Struct(struct_type) | DataType::Variant(struct_type) => struct_type
            .fields()
            .any(|field| field_has_matching_metadata(field, predicate)),
        DataType::Map(map_type) => {
            data_type_has_matching_metadata(map_type.key_type(), predicate)
                || data_type_has_matching_metadata(map_type.value_type(), predicate)
        }
        DataType::Primitive(_) => false,
    }
}

#[cfg(feature = "datafusion")]
fn query_error_from_datafusion_error(
    error: &DataFusionError,
    target: ExecutionTarget,
) -> Option<QueryError> {
    match error {
        DataFusionError::ObjectStore(source) => {
            Some(query_error_from_object_store_error(source.as_ref(), target))
        }
        DataFusionError::SQL(..)
        | DataFusionError::Plan(_)
        | DataFusionError::SchemaError(..)
        | DataFusionError::Configuration(_) => Some(QueryError::new(
            QueryErrorCode::InvalidRequest,
            error.to_string(),
            target,
        )),
        DataFusionError::NotImplemented(_) => Some(QueryError::new(
            QueryErrorCode::UnsupportedFeature,
            error.to_string(),
            target,
        )),
        DataFusionError::Execution(message) => query_error_from_execution_message(message, target),
        DataFusionError::ParquetError(error) => {
            query_error_from_execution_message(&error.to_string(), target)
        }
        DataFusionError::IoError(error) => query_error_from_io_error(error, target),
        DataFusionError::Context(_, inner) => query_error_from_datafusion_error(inner, target),
        DataFusionError::Diagnostic(_, inner) => query_error_from_datafusion_error(inner, target),
        DataFusionError::Shared(inner) => query_error_from_datafusion_error(inner, target),
        DataFusionError::Collection(errors) => errors
            .iter()
            .find_map(|error| query_error_from_datafusion_error(error, target)),
        _ => None,
    }
}

#[cfg(feature = "datafusion")]
fn query_error_from_io_error(
    error: &std::io::Error,
    target: ExecutionTarget,
) -> Option<QueryError> {
    match error.kind() {
        std::io::ErrorKind::NotFound => Some(QueryError::new(
            QueryErrorCode::ObjectStoreProtocol,
            error.to_string(),
            target,
        )),
        std::io::ErrorKind::PermissionDenied => Some(QueryError::new(
            QueryErrorCode::AccessDenied,
            error.to_string(),
            target,
        )),
        _ => query_error_from_execution_message(&error.to_string(), target),
    }
}

#[cfg(feature = "datafusion")]
fn query_error_from_execution_message(
    message: &str,
    target: ExecutionTarget,
) -> Option<QueryError> {
    let normalized = message.to_ascii_lowercase();

    let code = if normalized.contains("not found")
        || normalized.contains("no such file or directory")
        || normalized.contains("os error 2")
    {
        QueryErrorCode::ObjectStoreProtocol
    } else if message_indicates_filesystem_access_denied(message) {
        // DataFusion may flatten the file path and OS error into one message.
        // A status-like substring of the path must not override an explicit denial.
        QueryErrorCode::AccessDenied
    } else if normalized.contains("404") {
        QueryErrorCode::ObjectStoreProtocol
    } else if normalized.contains("unauthenticated")
        || normalized.contains("unauthorized")
        || normalized.contains("401")
        || normalized.contains("403")
    {
        QueryErrorCode::AccessDenied
    } else {
        return None;
    };

    Some(QueryError::new(code, message.to_string(), target))
}

fn normalize_local_path(path: PathBuf, target: ExecutionTarget) -> Result<Url, QueryError> {
    let canonical_path = std::fs::canonicalize(&path).map_err(|error| {
        QueryError::new(
            QueryErrorCode::InvalidRequest,
            format!("invalid table location '{}': {error}", path.display()),
            target,
        )
    })?;

    Url::from_directory_path(canonical_path).map_err(|_| {
        QueryError::new(
            QueryErrorCode::InvalidRequest,
            format!("table location '{}' must be a directory", path.display()),
            target,
        )
    })
}

fn map_runtime_creation_error(error: std::io::Error, target: ExecutionTarget) -> QueryError {
    QueryError::new(
        QueryErrorCode::ExecutionFailed,
        format!("failed to create tokio runtime: {error}"),
        target,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "datafusion")]
    use deltalake::datafusion::common::{Column, DataFusionError, SchemaError};
    use deltalake::kernel::Protocol;
    use serde_json::json;
    use tempfile::TempDir;

    #[test]
    fn canonical_table_policy_key_treats_equivalent_local_locators_as_same_table() {
        let tempdir = TempDir::new().expect("tempdir should be created");
        let raw_path = tempdir.path().display().to_string();
        let raw_path_with_trailing_slash = format!("{raw_path}/");
        let file_url = Url::from_directory_path(tempdir.path())
            .expect("tempdir should be representable as a file url")
            .to_string();
        let trimmed_file_url = format!("  {}  ", file_url.trim_end_matches('/'));

        let expected = canonical_table_policy_key(&raw_path, ExecutionTarget::Native)
            .expect("raw path should normalize into a policy key");

        assert_eq!(
            canonical_table_policy_key(
                &format!("  {raw_path_with_trailing_slash}  "),
                ExecutionTarget::Native
            )
            .expect("whitespace and trailing slashes should not change the key"),
            expected
        );
        assert_eq!(
            canonical_table_policy_key(&file_url, ExecutionTarget::Native)
                .expect("file url should normalize into a policy key"),
            expected
        );
        assert_eq!(
            canonical_table_policy_key(&trimmed_file_url, ExecutionTarget::Native)
                .expect("trimmed file url should normalize into a policy key"),
            expected
        );
    }

    #[test]
    fn canonical_table_policy_key_treats_equivalent_remote_locators_as_same_table() {
        let expected = canonical_table_policy_key("gs://bucket/prefix", ExecutionTarget::Native)
            .expect("remote table uri should normalize into a policy key");

        assert_eq!(
            canonical_table_policy_key("gs://bucket/prefix/", ExecutionTarget::Native)
                .expect("trailing slash variants should share the same key"),
            expected
        );
        assert_eq!(
            canonical_table_policy_key("gs://bucket//prefix", ExecutionTarget::Native)
                .expect("redundant slash variants should share the same key"),
            expected
        );
    }

    #[test]
    fn canonical_table_policy_key_treats_remote_bucket_root_variants_as_same_table() {
        let expected = canonical_table_policy_key("gs://bucket", ExecutionTarget::Native)
            .expect("bucket-root table uri should normalize into a policy key");

        assert_eq!(
            canonical_table_policy_key("gs://bucket/", ExecutionTarget::Native)
                .expect("bucket-root trailing slash variants should share the same key"),
            expected
        );
    }

    #[test]
    fn canonical_table_policy_key_rejects_invalid_table_locations() {
        let tempdir = TempDir::new().expect("tempdir should be created");
        let missing_path = tempdir.path().join("missing-table");

        let error = canonical_table_policy_key(
            &missing_path.display().to_string(),
            ExecutionTarget::Native,
        )
        .expect_err("missing local paths should still be rejected");

        assert_eq!(error.code, QueryErrorCode::InvalidRequest);
        assert!(error.message.contains("table"));
    }

    #[test]
    fn normalize_table_uri_accepts_trimmed_raw_paths_and_file_urls() {
        let tempdir = TempDir::new().expect("tempdir should be created");
        let expected = Url::from_directory_path(
            std::fs::canonicalize(tempdir.path()).expect("tempdir should canonicalize"),
        )
        .expect("canonical tempdir should be a directory")
        .to_string();

        let raw_path = format!("  {}  ", tempdir.path().display());
        let file_url = format!("  {}  ", Url::from_directory_path(tempdir.path()).unwrap());

        assert_eq!(
            normalize_table_uri(&raw_path, ExecutionTarget::Native)
                .expect("raw path should normalize")
                .to_string(),
            expected
        );
        assert_eq!(
            normalize_table_uri(&file_url, ExecutionTarget::Native)
                .expect("file url should normalize")
                .to_string(),
            expected
        );
    }

    #[test]
    fn validate_snapshot_version_rejects_negative_versions() {
        let error = validate_snapshot_version(Some(-1), ExecutionTarget::Native)
            .expect_err("negative versions should be rejected");

        assert_eq!(error.code, QueryErrorCode::InvalidRequest);
        assert_eq!(error.target, ExecutionTarget::Native);
        assert!(error.message.contains("snapshot_version"));
    }

    #[test]
    fn snapshot_version_for_delta_converts_valid_signed_versions() {
        assert_eq!(
            snapshot_version_for_delta(Some(42), ExecutionTarget::Native)
                .expect("valid version should convert"),
            Some(42)
        );
        assert_eq!(
            snapshot_version_for_delta(None, ExecutionTarget::Native)
                .expect("missing version should pass through"),
            None
        );
    }

    #[test]
    fn snapshot_version_from_delta_rejects_versions_outside_contract_range() {
        let error = snapshot_version_from_delta(i64::MAX as u64 + 1, ExecutionTarget::Native)
            .expect_err("overflowing versions should be rejected");

        assert_eq!(error.code, QueryErrorCode::UnsupportedFeature);
        assert_eq!(error.target, ExecutionTarget::Native);
        assert!(error.message.contains("Delta snapshot version"));
    }

    #[test]
    fn invalid_snapshot_versions_map_to_invalid_request() {
        let error = map_delta_error(DeltaTableError::InvalidVersion(42), ExecutionTarget::Native);

        assert_eq!(error.code, QueryErrorCode::InvalidRequest);
        assert_eq!(error.target, ExecutionTarget::Native);
    }

    #[test]
    fn permission_denied_object_store_errors_map_to_access_denied() {
        let error = map_object_store_error(
            ObjectStoreError::PermissionDenied {
                path: "_delta_log/00000000000000000000.json".to_string(),
                source: Box::new(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "permission denied",
                )),
            },
            ExecutionTarget::Native,
        );

        assert_eq!(error.code, QueryErrorCode::AccessDenied);
        assert_eq!(error.target, ExecutionTarget::Native);
    }

    #[test]
    fn object_store_not_found_wrapping_permission_denied_maps_to_access_denied() {
        let error = map_object_store_error(
            ObjectStoreError::NotFound {
                path: "part-00000.parquet".to_string(),
                source: Box::new(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "permission denied",
                )),
            },
            ExecutionTarget::Native,
        );

        assert_eq!(error.code, QueryErrorCode::AccessDenied);
        assert_eq!(error.target, ExecutionTarget::Native);
    }

    #[test]
    fn object_store_not_found_with_lossy_permission_message_maps_to_access_denied() {
        let error = map_object_store_error(
            ObjectStoreError::NotFound {
                path: "part-00000.parquet".to_string(),
                source: Box::new(std::io::Error::other(
                    "Unable to open file: Permission denied (os error 13)",
                )),
            },
            ExecutionTarget::Native,
        );

        assert_eq!(error.code, QueryErrorCode::AccessDenied);
        assert_eq!(error.target, ExecutionTarget::Native);
    }

    #[test]
    fn object_store_not_found_paths_with_status_like_text_stay_protocol_errors() {
        let error = map_object_store_error(
            ObjectStoreError::NotFound {
                path: "401.parquet".to_string(),
                source: Box::new(std::io::Error::new(
                    std::io::ErrorKind::NotFound,
                    "object 401.parquet was not found",
                )),
            },
            ExecutionTarget::Native,
        );

        assert_eq!(error.code, QueryErrorCode::ObjectStoreProtocol);
        assert_eq!(error.target, ExecutionTarget::Native);
    }

    #[cfg(feature = "datafusion")]
    #[test]
    fn datafusion_execution_errors_with_os_error_13_map_to_access_denied() {
        let error = map_datafusion_error(
            DataFusionError::Execution(
                "Parquet error: Failed to fetch metadata for file /tmp/part-404c.parquet: \
                 Unable to open file /tmp/part-404c.parquet: Permission denied (os error 13)"
                    .to_string(),
            ),
            ExecutionTarget::Native,
        );

        assert_eq!(error.code, QueryErrorCode::AccessDenied);
        assert_eq!(error.target, ExecutionTarget::Native);
    }

    #[cfg(feature = "datafusion")]
    #[test]
    fn datafusion_execution_errors_with_operation_not_permitted_map_to_access_denied() {
        let error = map_datafusion_error(
            DataFusionError::Execution("read failed: Operation not permitted (os error 1)".into()),
            ExecutionTarget::Native,
        );

        assert_eq!(error.code, QueryErrorCode::AccessDenied);
        assert_eq!(error.target, ExecutionTarget::Native);
    }

    #[cfg(feature = "datafusion")]
    #[test]
    fn datafusion_execution_errors_with_other_os_error_codes_stay_execution_failures() {
        let error = map_datafusion_error(
            DataFusionError::Execution(
                "read failed: Resource deadlock avoided (os error 11)".into(),
            ),
            ExecutionTarget::Native,
        );

        assert_eq!(error.code, QueryErrorCode::ExecutionFailed);
        assert_eq!(error.target, ExecutionTarget::Native);
    }

    #[cfg(feature = "datafusion")]
    #[test]
    fn datafusion_execution_errors_with_missing_file_messages_map_to_object_store_protocol() {
        let error = map_datafusion_error(
            DataFusionError::Execution(
                "failed to open parquet file: No such file or directory (os error 2)".into(),
            ),
            ExecutionTarget::Native,
        );

        assert_eq!(error.code, QueryErrorCode::ObjectStoreProtocol);
        assert_eq!(error.target, ExecutionTarget::Native);
    }

    #[cfg(feature = "datafusion")]
    #[test]
    fn nested_datafusion_execution_errors_preserve_access_denied_classification() {
        let error = map_datafusion_error(
            DataFusionError::Context(
                "while scanning parquet".into(),
                Box::new(DataFusionError::Execution(
                    "failed to open parquet file: Permission denied (os error 13)".into(),
                )),
            ),
            ExecutionTarget::Native,
        );

        assert_eq!(error.code, QueryErrorCode::AccessDenied);
        assert_eq!(error.target, ExecutionTarget::Native);
    }

    #[cfg(feature = "datafusion")]
    #[test]
    fn nested_datafusion_schema_errors_stay_invalid_request() {
        let error = map_datafusion_error(
            DataFusionError::Context(
                "while resolving projection".into(),
                Box::new(DataFusionError::SchemaError(
                    Box::new(SchemaError::FieldNotFound {
                        field: Box::new(Column::from_name("unauthorized")),
                        valid_fields: vec![],
                    }),
                    Box::new(None),
                )),
            ),
            ExecutionTarget::Native,
        );

        assert_eq!(error.code, QueryErrorCode::InvalidRequest);
        assert_eq!(error.target, ExecutionTarget::Native);
    }

    #[cfg(feature = "datafusion")]
    #[test]
    fn nested_datafusion_not_implemented_errors_stay_unsupported_feature() {
        let error = map_datafusion_error(
            DataFusionError::Context(
                "while planning query".into(),
                Box::new(DataFusionError::NotImplemented(
                    "window frame exclusion".into(),
                )),
            ),
            ExecutionTarget::Native,
        );

        assert_eq!(error.code, QueryErrorCode::UnsupportedFeature);
        assert_eq!(error.target, ExecutionTarget::Native);
    }

    #[cfg(feature = "datafusion")]
    #[test]
    fn nested_datafusion_object_store_errors_preserve_access_denied_classification() {
        let error = map_datafusion_error(
            DataFusionError::Context(
                "while scanning parquet".into(),
                Box::new(DataFusionError::ObjectStore(Box::new(
                    ObjectStoreError::PermissionDenied {
                        path: "_delta_log/00000000000000000000.json".to_string(),
                        source: Box::new(std::io::Error::new(
                            std::io::ErrorKind::PermissionDenied,
                            "permission denied",
                        )),
                    },
                ))),
            ),
            ExecutionTarget::Native,
        );

        assert_eq!(error.code, QueryErrorCode::AccessDenied);
        assert_eq!(error.target, ExecutionTarget::Native);
    }

    #[cfg(feature = "datafusion")]
    #[test]
    fn schema_errors_containing_status_like_field_names_stay_invalid_request() {
        let error = map_datafusion_error(
            DataFusionError::SchemaError(
                Box::new(SchemaError::FieldNotFound {
                    field: Box::new(Column::from_name("unauthorized")),
                    valid_fields: vec![],
                }),
                Box::new(None),
            ),
            ExecutionTarget::Native,
        );

        assert_eq!(error.code, QueryErrorCode::InvalidRequest);
        assert_eq!(error.target, ExecutionTarget::Native);
    }

    #[test]
    fn unavailable_snapshot_messages_map_to_invalid_request() {
        let error = query_error_from_unavailable_snapshot_message(
            "Generic delta kernel error: LogSegment end version 2 not the same as the specified end version 99",
            ExecutionTarget::Native,
        )
        .expect("snapshot-version mismatch should be recognized");

        assert_eq!(error.code, QueryErrorCode::InvalidRequest);
        assert_eq!(error.target, ExecutionTarget::Native);
        assert!(error.message.contains("requested snapshot version"));
    }

    #[test]
    fn catalog_managed_kernel_messages_map_to_unsupported_feature() {
        let error = query_error_from_unsupported_protocol_feature_message(
            "Generic delta kernel error: Catalog-managed table requires max_catalog_version to be set. Use with_max_catalog_version() when loading a catalog-managed table.",
            ExecutionTarget::Native,
        )
        .expect("catalog-managed kernel errors should be recognized");

        assert_eq!(error.code, QueryErrorCode::UnsupportedFeature);
        assert_eq!(error.target, ExecutionTarget::Native);
        assert!(error.message.contains("catalogManaged"));
    }

    #[test]
    fn unknown_protocol_features_reports_unclassified_features() {
        let protocol = serde_json::from_value::<Protocol>(json!({
            "minReaderVersion": 3,
            "minWriterVersion": 7,
            "readerFeatures": ["mysteryFeature"],
            "writerFeatures": ["mysteryFeature"],
        }))
        .expect("protocol should deserialize");

        assert_eq!(
            unknown_protocol_features(&protocol),
            vec!["mysteryFeature".to_string()]
        );
    }

    #[test]
    fn run_on_runtime_is_safe_inside_existing_runtime() {
        let value = tokio::runtime::Runtime::new()
            .expect("runtime should be created")
            .block_on(async {
                run_on_runtime(
                    async { Ok::<u64, QueryError>(7) },
                    "shared runtime helper thread panicked",
                    ExecutionTarget::Native,
                )
            })
            .expect("runtime helper should work inside an existing runtime");

        assert_eq!(value, 7);
    }
}
