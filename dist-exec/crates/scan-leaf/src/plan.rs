//! Compiles a validated scan task into an executable plan before any I/O. Every rejection of the task's
//! shape happens here, so a bad task never costs a range read.
//!
//! Logical reconstruction (the per-file `transform`): the kernel emits a top-level
//! `Expression::StructPatch` over the physical schema — pass-through physical columns plus
//! literal partition values inserted after named columns — whose output, matched to the logical
//! schema by position, renames physical to logical names under column mapping. The leaf
//! evaluates exactly that shape (and `Expression::Struct`), with field expressions limited to
//! literals, top-level physical column references and nested `Struct`s without a nullability
//! predicate. Everything else is `UnsupportedFeature`. With no transform, logical columns map to
//! physical columns by (physical) name, and logical columns absent from the physical schema are
//! taken from the file's `partition_values`, parsed per the Delta protocol.
use std::collections::BTreeSet;
use std::sync::Arc;

use arrow_schema::{Schema, SchemaRef};
use axon_scan_task::{ColumnMappingModeV1, FileTaskV1, ScanTaskV2};
use delta_kernel::expressions::{Expression, Scalar};
use delta_kernel::schema::{DataType, MetadataColumnSpec, PrimitiveType, StructType};

use crate::agg::{AggPlan, Semantics};
use crate::dv::{self, DvSource};
use crate::error::{LeafError, Result};
use crate::filter::{self, Pred};
use crate::schema::{arrow_field, parse_partition_value, physical_name};
use axon_scan_task::location::TableRoot;

/// Reader features this leaf honours: the list the coordinator plans with, shared through
/// [`axon_scan_task::delta`]. Any other reader feature fails closed, including `typeWidening`.
/// Log-only features (handled by the coordinator) are accepted because they do not change data
/// files.
///
/// Kernel's own read-support check (`TableConfiguration::ensure_operation_supported`) needs the
/// snapshot's protocol and metadata, which a leaf never sees, and kernel 0.30.1 exposes it only
/// under `internal-api` (not built for wasm32 leaves); the coordinator runs it before planning.
pub use axon_scan_task::delta::SUPPORTED_READER_FEATURES;

/// Where a logical column's values come from.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Source {
    /// Index into the physical schema.
    Physical(usize),
    Literal(Scalar),
    Struct(Vec<Source>),
}

impl Source {
    fn physical(&self, out: &mut BTreeSet<usize>) {
        match self {
            Source::Physical(i) => {
                out.insert(*i);
            }
            Source::Literal(_) => {}
            Source::Struct(children) => children.iter().for_each(|c| c.physical(out)),
        }
    }
}

pub(crate) struct FilePlan {
    pub location: String,
    pub dv: Option<DvSource>,
    /// One source per working column.
    pub sources: Vec<Source>,
    /// Physical-schema fields this file must read, ascending.
    pub physical: Vec<usize>,
}

pub(crate) enum Output {
    /// Working-column indices emitted as Arrow IPC, in projection order.
    Rows {
        columns: Vec<usize>,
        schema: SchemaRef,
    },
    Aggregate(AggPlan),
}

pub(crate) struct Plan {
    pub mode: ColumnMappingModeV1,
    pub physical: StructType,
    pub logical: StructType,
    /// Logical-schema indices of the working columns, ascending.
    pub work: Vec<usize>,
    pub work_schema: SchemaRef,
    pub filter: Option<Pred>,
    pub output: Output,
    pub files: Vec<FilePlan>,
}

fn parse_schema(json: &serde_json::Value, what: &str) -> Result<StructType> {
    serde_json::from_value(json.clone())
        .map_err(|e| LeafError::invalid(format!("{what} is not a Delta schema: {e}")))
}

/// Compiles a task the caller has already validated against its own contract version (a
/// version 1 task arrives upcast to the version 2 shape; `semantics` keeps its state types).
pub(crate) fn compile(task: &ScanTaskV2, semantics: Semantics) -> Result<Plan> {
    axon_scan_task::delta::check_reader_features(&task.table.reader_features)
        .map_err(|e| LeafError::unsupported(format!("reader feature {}", e.feature)))?;
    let mode = task.table.column_mapping_mode.clone();
    let physical = parse_schema(&task.physical_schema, "physical_schema")?;
    let logical = parse_schema(&task.logical_schema, "logical_schema")?;
    if mode == ColumnMappingModeV1::Id {
        crate::schema::check_physical_field_ids(&physical)?;
    }
    let filter = task
        .residual_filter
        .as_ref()
        .map(filter::parse)
        .transpose()?;

    // Working columns: projection, residual-filter references, group keys and agg inputs.
    let mut names: BTreeSet<String> = task.projection.iter().cloned().collect();
    if let Some(f) = &filter {
        f.columns(&mut names);
    }
    if let Some(agg) = &task.aggregate {
        names.extend(agg.group_by.iter().cloned());
        names.extend(agg.aggs.iter().filter_map(|a| a.column.clone()));
    }
    let logical_index = |name: &str| -> Result<usize> {
        logical
            .fields()
            .position(|f| f.name() == name)
            .ok_or_else(|| LeafError::invalid(format!("column {name} is not in logical_schema")))
    };
    let mut work = names
        .iter()
        .map(|n| logical_index(n))
        .collect::<Result<Vec<_>>>()?;
    work.sort_unstable();
    work.dedup();
    let work_fields = work
        .iter()
        .map(|i| arrow_field(logical.field_at_index(*i).expect("index from logical")))
        .collect::<Result<Vec<_>>>()?;
    let work_schema = Arc::new(Schema::new(work_fields));
    let work_pos = |name: &str| -> Result<usize> {
        let li = logical_index(name)?;
        Ok(work.iter().position(|w| *w == li).expect("working column"))
    };

    let output = match &task.aggregate {
        Some(spec) => Output::Aggregate(AggPlan::compile(spec, semantics, |name| {
            let p = work_pos(name)?;
            Ok((p, work_schema.field(p).data_type().clone()))
        })?),
        None => {
            let columns = task
                .projection
                .iter()
                .map(|n| work_pos(n))
                .collect::<Result<Vec<_>>>()?;
            let schema = Arc::new(Schema::new(
                columns
                    .iter()
                    .map(|c| work_schema.field(*c).clone())
                    .collect::<Vec<_>>(),
            ));
            Output::Rows { columns, schema }
        }
    };

    // Locations follow the shared contract (`axon_scan_task::location`); `validate()` above has
    // already applied it to every file and deletion vector, so these cannot fail here.
    let root = TableRoot::parse(&task.table.root_uri)
        .map_err(|e| LeafError::invalid(format!("table root_uri: {e}")))?;
    let files = task
        .files
        .iter()
        .map(|f| {
            compile_file(
                &root,
                task.limits.max_buffered_bytes,
                f,
                &physical,
                &logical,
                &mode,
                &work,
            )
        })
        .collect::<Result<Vec<_>>>()?;

    Ok(Plan {
        mode,
        physical,
        logical,
        work,
        work_schema,
        filter,
        output,
        files,
    })
}

fn compile_file(
    root: &TableRoot,
    max_buffered: u64,
    file: &FileTaskV1,
    physical: &StructType,
    logical: &StructType,
    mode: &ColumnMappingModeV1,
    work: &[usize],
) -> Result<FilePlan> {
    // The canonical absolute URL is what the RangeReader receives.
    let location = root
        .resolve_file(&file.path)
        .map_err(|e| LeafError::invalid(format!("file location {:?}: {e}", file.path)))?
        .url;
    let dv = file
        .deletion_vector
        .as_ref()
        .map(|d| dv::source(d, root, max_buffered))
        .transpose()?;
    let all = logical_sources(file, physical, logical, mode)?;
    let sources: Vec<Source> = work.iter().map(|i| all[*i].clone()).collect();
    let mut needed = BTreeSet::new();
    sources.iter().for_each(|s| s.physical(&mut needed));
    for i in &needed {
        let f = physical.field_at_index(*i).expect("physical index");
        match f.get_metadata_column_spec() {
            None | Some(MetadataColumnSpec::RowIndex) => {}
            Some(other) => {
                return Err(LeafError::unsupported(format!(
                    "metadata column {} ({other:?})",
                    f.name()
                )))
            }
        }
    }
    Ok(FilePlan {
        location,
        dv,
        sources,
        physical: needed.into_iter().collect(),
    })
}

/// Sources for every logical field, in logical-schema order.
fn logical_sources(
    file: &FileTaskV1,
    physical: &StructType,
    logical: &StructType,
    mode: &ColumnMappingModeV1,
) -> Result<Vec<Source>> {
    // Per transform output column: the type of a literal kernel's JSON lost to NaN or infinity.
    let mut lost = Vec::new();
    let mut sources = match &file.transform {
        None | Some(serde_json::Value::Null) if !file.non_finite_partitions.is_empty() => {
            return Err(LeafError::invalid(
                "non_finite_partitions requires a transform with lost partition literals",
            ));
        }
        None | Some(serde_json::Value::Null) => logical
            .fields()
            .map(|lf| {
                let name = physical_name(lf, mode);
                if let Some(i) = physical.fields().position(|pf| *pf.name() == name) {
                    Ok(Source::Physical(i))
                } else if let Some(raw) = file.partition_values.get(&name) {
                    Ok(Source::Literal(parse_partition_value(
                        raw.as_deref(),
                        lf.data_type(),
                    )?))
                } else {
                    Err(LeafError::invalid(format!(
                        "logical column {} has no physical column or partition value",
                        lf.name()
                    )))
                }
            })
            .collect::<Result<Vec<_>>>()?,
        Some(json) => {
            lost = surviving_lost_literals(json, physical)?;
            // Lost literals arrive as `{"Float": null}`, which kernel cannot read back; decode
            // them as typed nulls. Which columns they belong to comes from `lost` (their positions
            // in the transform) and from the task's `non_finite_partitions`, never from content.
            let mut decodable = json.clone();
            axon_scan_task::kernel_json::null_non_finite_floats(&mut decodable);
            let expr: Expression =
                axon_scan_task::kernel_json::from_value(&decodable).map_err(|e| {
                    LeafError::invalid(format!("transform is not a kernel expression: {e}"))
                })?;
            let sources = transform_sources(&expr, physical)?;
            if sources.len() != lost.len() {
                return Err(LeafError::invalid(format!(
                    "transform yields {} columns but its JSON describes {}",
                    sources.len(),
                    lost.len()
                )));
            }
            sources
        }
    };
    if sources.len() != logical.num_fields() {
        return Err(LeafError::invalid(format!(
            "transform yields {} columns, logical_schema has {}",
            sources.len(),
            logical.num_fields()
        )));
    }
    restore_non_finite_partitions(&mut sources, &lost, file, logical, mode)?;
    for (src, lf) in sources.iter().zip(logical.fields()) {
        if let Source::Literal(s) = src {
            // A null literal must carry the column's own type, as kernel writes it.
            let literal_type = s.data_type();
            if literal_type != *lf.data_type() {
                return Err(LeafError::invalid(format!(
                    "literal for column {} has type {literal_type:?}, expected {:?}",
                    lf.name(),
                    lf.data_type()
                )));
            }
        }
    }
    Ok(sources)
}

/// The type of kernel's JSON for a literal lost to NaN or infinity, `{"Literal": {"Float": null}}`
/// or `{"Literal": {"Double": null}}`.
fn lost_literal(expr: &serde_json::Value) -> Option<PrimitiveType> {
    match axon_scan_task::kernel_json::lost_float(expr.get("Literal")?)? {
        "float" => Some(PrimitiveType::Float),
        _ => Some(PrimitiveType::Double),
    }
}

/// For each column the transform yields, in [`transform_sources`] order, the type of a literal
/// that kernel's JSON lost to NaN or infinity at that position (`None` elsewhere). Only what the
/// transform emits for this physical schema is visited: a field patch for a column the file does
/// not have (an optional patch) emits nothing, so a literal lost inside it neither needs nor
/// grants a restoration. A lost literal nested inside an emitted expression is `InvalidTask`.
fn surviving_lost_literals(
    json: &serde_json::Value,
    physical: &StructType,
) -> Result<Vec<Option<PrimitiveType>>> {
    use serde_json::Value;
    fn visit(expr: &Value, out: &mut Vec<Option<PrimitiveType>>) -> Result<()> {
        match lost_literal(expr) {
            Some(lost) => out.push(Some(lost)),
            None if axon_scan_task::kernel_json::has_non_finite_floats(expr) => {
                return Err(LeafError::invalid(
                    "transform loses a non-finite literal inside a nested expression",
                ))
            }
            None => out.push(None),
        }
        Ok(())
    }
    // Serde decodes kernel patch structs from objects or sequences in declaration order.
    fn patch_field<'a>(body: &'a Value, name: &str, index: usize) -> Option<&'a Value> {
        body.get(name).or_else(|| body.get(index))
    }
    let list = |v: Option<&Value>| -> Vec<Value> {
        v.and_then(Value::as_array).cloned().unwrap_or_default()
    };
    let mut out = Vec::new();
    if let Some(patch) = json.get("StructPatch") {
        for expr in list(patch_field(patch, "prepended_fields", 2)) {
            visit(&expr, &mut out)?;
        }
        for pf in physical.fields() {
            let fp = patch_field(patch, "field_patches", 1)
                .and_then(|patches| patches.get(pf.name().as_str()));
            if fp.is_none_or(|fp| patch_field(fp, "keep_input", 0) == Some(&Value::Bool(true))) {
                out.push(None);
            }
            if let Some(fp) = fp {
                for expr in list(patch_field(fp, "insertions", 1)) {
                    visit(&expr, &mut out)?;
                }
            }
        }
        for expr in list(patch_field(patch, "appended_fields", 3)) {
            visit(&expr, &mut out)?;
        }
    } else if let Some(fields) = json.get("Struct").and_then(|s| s.get(0)) {
        for expr in list(Some(fields)) {
            visit(&expr, &mut out)?;
        }
    }
    Ok(out)
}

/// Restores the partition literals kernel's JSON lost to NaN or infinity. The coordinator lists
/// those columns in `FileTaskV1::non_finite_partitions`; kernel built each literal by parsing that
/// column's raw partition value (`parse_scalar`, which [`parse_partition_value`] also uses). Every
/// lost literal at an emitted position (`lost`) must belong to a listed column of the literal's
/// type, whose **own** raw value parses as NaN or ±infinity; it then becomes that value. Every
/// listed column must be restored exactly once. Anything else, including a raw value that does
/// not parse, is `InvalidTask`: the task contradicts itself.
fn restore_non_finite_partitions(
    sources: &mut [Source],
    lost: &[Option<PrimitiveType>],
    file: &FileTaskV1,
    logical: &StructType,
    mode: &ColumnMappingModeV1,
) -> Result<()> {
    let listed: BTreeSet<&str> = file
        .non_finite_partitions
        .iter()
        .map(String::as_str)
        .collect();
    let mut restored = BTreeSet::new();
    for ((src, lf), lost) in sources.iter_mut().zip(logical.fields()).zip(lost) {
        let Some(lost) = lost else {
            continue;
        };
        let name = physical_name(lf, mode);
        let refuse = |why: String| {
            LeafError::invalid(format!(
                "transform loses a non-finite literal for column {}, but {why}",
                lf.name()
            ))
        };
        if !listed.contains(name.as_str()) {
            return Err(refuse(
                "the task does not list it in non_finite_partitions".into(),
            ));
        }
        if *lf.data_type() != DataType::Primitive(lost.clone()) {
            return Err(refuse(format!("the column is {:?}", lf.data_type())));
        }
        let Some(Some(raw)) = file.partition_values.get(&name) else {
            return Err(refuse("it has no raw partition value".into()));
        };
        let parsed = parse_partition_value(Some(raw), lf.data_type()).map_err(|e| {
            refuse(format!(
                "its raw value {raw:?} does not parse: {}",
                e.message
            ))
        })?;
        if !(matches!(parsed, Scalar::Float(v) if !v.is_finite())
            || matches!(parsed, Scalar::Double(v) if !v.is_finite()))
        {
            return Err(refuse(format!(
                "its raw value {raw:?} is not NaN or infinite"
            )));
        }
        if !restored.insert(name) {
            return Err(refuse("it is lost twice".into()));
        }
        *src = Source::Literal(parsed);
    }
    if restored.len() != listed.len() {
        return Err(LeafError::invalid(format!(
            "the task lists non-finite partitions {listed:?}, the transform loses literals for \
             {restored:?}"
        )));
    }
    Ok(())
}

fn transform_sources(expr: &Expression, physical: &StructType) -> Result<Vec<Source>> {
    match expr {
        Expression::StructPatch(patch) => {
            if patch.input_path.is_some() {
                return Err(LeafError::unsupported("nested struct patch transform"));
            }
            let mut out = Vec::new();
            for e in &patch.prepended_fields {
                out.push(field_source(e, physical)?);
            }
            // Every non-optional patch must name a physical column. Only required patches are
            // counted: counting every matched patch would let a present optional patch stand in
            // for an absent required one. (Kernel's documented contract: an optional patch "is
            // silently ignored when the input field does not exist. Otherwise, a missing input
            // field produces an error.")
            if let Some(missing) = patch.field_patches.iter().find_map(|(name, fp)| {
                (!fp.optional && !physical.fields().any(|pf| pf.name() == name)).then_some(name)
            }) {
                return Err(LeafError::invalid(format!(
                    "transform patches column {missing}, which is missing from physical_schema"
                )));
            }
            for (i, pf) in physical.fields().enumerate() {
                let fp = patch.field_patches.get(pf.name().as_str());
                if fp.is_none_or(|fp| fp.keep_input) {
                    out.push(Source::Physical(i));
                }
                if let Some(fp) = fp {
                    for e in &fp.insertions {
                        out.push(field_source(e, physical)?);
                    }
                }
            }
            for e in &patch.appended_fields {
                out.push(field_source(e, physical)?);
            }
            Ok(out)
        }
        Expression::Struct(fields, None) => {
            fields.iter().map(|e| field_source(e, physical)).collect()
        }
        other => Err(LeafError::unsupported(format!("transform {other}"))),
    }
}

fn field_source(e: &Expression, physical: &StructType) -> Result<Source> {
    match e {
        Expression::Literal(s) => match s {
            // Kernel's null literals carry a primitive column type; nothing else is a valid
            // transform literal (and no literal can claim a lost value).
            Scalar::Null(t) if !matches!(t, DataType::Primitive(_)) => Err(LeafError::invalid(
                format!("transform carries a null literal of type {t:?}"),
            )),
            Scalar::Struct(_) | Scalar::Array(_) | Scalar::Map(_) => {
                Err(LeafError::unsupported("nested literal in transform"))
            }
            s => {
                crate::schema::scalar_array(s, 1)?; // validates the literal before any I/O
                Ok(Source::Literal(s.clone()))
            }
        },
        Expression::Column(c) if c.path().is_empty() => Err(LeafError::invalid(
            "transform references an empty column path",
        )),
        Expression::Column(c) if c.path().len() == 1 => physical
            .fields()
            .position(|pf| *pf.name() == c.path()[0])
            .map(Source::Physical)
            .ok_or_else(|| LeafError::invalid(format!("transform references unknown column {c}"))),
        Expression::Struct(fields, None) => Ok(Source::Struct(
            fields
                .iter()
                .map(|f| field_source(f, physical))
                .collect::<Result<_>>()?,
        )),
        other => Err(LeafError::unsupported(format!(
            "transform expression {other}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn physical() -> StructType {
        serde_json::from_value(json!({"type": "struct", "fields": [
            {"name": "a", "type": "long", "nullable": true, "metadata": {}},
            {"name": "b", "type": "long", "nullable": true, "metadata": {}},
        ]}))
        .unwrap()
    }

    fn patch(field_patches: serde_json::Value) -> Expression {
        serde_json::from_value(json!({"StructPatch": {
            "input_path": null,
            "field_patches": field_patches,
            "prepended_fields": [],
            "appended_fields": [],
        }}))
        .unwrap()
    }

    fn field_patch(optional: bool) -> serde_json::Value {
        json!({"keep_input": true, "insertions": [], "optional": optional})
    }

    /// A present optional patch must not stand in for an absent required one.
    #[test]
    fn optional_patch_cannot_mask_a_missing_required_patch() {
        let masked = patch(json!({"a": field_patch(true), "ghost": field_patch(false)}));
        let e = transform_sources(&masked, &physical()).unwrap_err();
        assert!(e.message.contains("ghost"), "{}", e.message);
        // The required patch alone, and with a present required companion, fail the same way.
        for patches in [
            json!({"ghost": field_patch(false)}),
            json!({"a": field_patch(false), "ghost": field_patch(false)}),
        ] {
            assert!(transform_sources(&patch(patches), &physical()).is_err());
        }
    }

    /// A file of `physical()` (`a`, `b`) partitioned by doubles `pa` and `pb`, whose transform
    /// is a StructPatch with `field_patches` and `appended_fields`, raw partition values `raw`, and
    /// `listed` as its `non_finite_partitions`.
    fn partitioned(
        field_patches: serde_json::Value,
        appended: Vec<serde_json::Value>,
        raw: [Option<&str>; 2],
        listed: &[&str],
    ) -> Result<Vec<Source>> {
        let logical: StructType = serde_json::from_value(json!({"type": "struct", "fields": [
            {"name": "a", "type": "long", "nullable": true, "metadata": {}},
            {"name": "b", "type": "long", "nullable": true, "metadata": {}},
            {"name": "pa", "type": "double", "nullable": true, "metadata": {}},
            {"name": "pb", "type": "double", "nullable": true, "metadata": {}},
        ]}))
        .unwrap();
        let file = partition_file(
            Some(json!({"StructPatch": {
                "input_path": null,
                "field_patches": field_patches,
                "prepended_fields": [],
                "appended_fields": appended,
            }})),
            raw,
            listed,
        );
        logical_sources(&file, &physical(), &logical, &ColumnMappingModeV1::None)
    }

    fn partition_file(
        transform: Option<serde_json::Value>,
        raw: [Option<&str>; 2],
        listed: &[&str],
    ) -> FileTaskV1 {
        FileTaskV1 {
            path: "f.parquet".into(),
            size: 1,
            modification_time: 0,
            num_records: None,
            partition_values: [
                ("pa".to_string(), raw[0].map(str::to_string)),
                ("pb".to_string(), raw[1].map(str::to_string)),
            ]
            .into(),
            deletion_vector: None,
            transform,
            row_groups: vec![],
            non_finite_partitions: listed.iter().map(|s| s.to_string()).collect(),
        }
    }

    fn lit(scalar: serde_json::Value) -> serde_json::Value {
        json!({ "Literal": scalar })
    }

    fn invalid(result: Result<Vec<Source>>) -> String {
        let e = result.unwrap_err();
        assert_eq!(
            e.kind,
            axon_scan_task::LeafErrorKindV1::InvalidTask,
            "{}",
            e.message
        );
        e.message
    }

    /// Kernel's JSON writes a NaN or infinite partition literal as `{"Double": null}`; the leaf
    /// restores exactly the columns the task lists, each from its own raw value.
    #[test]
    fn listed_non_finite_partition_literals_are_restored_from_their_raw_values() {
        for (raw, expected) in [
            ("NaN", f64::NAN),
            ("Infinity", f64::INFINITY),
            ("-Infinity", f64::NEG_INFINITY),
        ] {
            let sources = partitioned(
                json!({}),
                vec![lit(json!({"Double": null})), lit(json!({"Null": "double"}))],
                [Some(raw), None],
                &["pa"],
            )
            .unwrap();
            match &sources[2] {
                Source::Literal(Scalar::Double(v)) => {
                    assert_eq!(v.to_bits(), expected.to_bits(), "{raw}")
                }
                other => panic!("{raw}: {other:?}"),
            }
            assert_eq!(sources[3], Source::Literal(Scalar::Null(DataType::DOUBLE)));
        }
        // Nothing lost, nothing listed: finite literals and genuine nulls pass through.
        let sources = partitioned(
            json!({}),
            vec![lit(json!({"Double": 1.5})), lit(json!({"Null": "double"}))],
            [Some("1.5"), None],
            &[],
        )
        .unwrap();
        assert_eq!(sources[2], Source::Literal(Scalar::Double(1.5)));
    }

    /// A lost literal is restored only from its own column: `pa` lost its literal but its raw
    /// value is 1.5, while `pb` is a genuine null whose raw value is NaN.
    #[test]
    fn a_non_finite_literal_is_restored_only_from_its_own_column() {
        let appended = || vec![lit(json!({"Double": null})), lit(json!({"Null": "double"}))];
        for listed in [&["pa"][..], &["pb"], &["pa", "pb"], &[]] {
            let message = invalid(partitioned(
                json!({}),
                appended(),
                [Some("1.5"), Some("NaN")],
                listed,
            ));
            assert!(
                message.contains("pa") || message.contains("pb"),
                "{listed:?}: {message}"
            );
        }
    }

    /// Provenance is the task's explicit list and the transform's emitted positions, never JSON
    /// content: a literal lost inside an optional patch for a column the file lacks is not
    /// emitted, so it grants no allowance, and a caller-supplied marker-shaped literal on
    /// another NaN column is refused, listed or not.
    #[test]
    fn forged_markers_and_absent_optional_patches_grant_no_allowance() {
        let ghost_loss = json!({"ghost": {
            "keep_input": true, "insertions": [lit(json!({"Double": null}))], "optional": true
        }});
        let marker = lit(json!({"Null": {"type": "struct", "fields": [{
            "name": "__axon_non_finite_float_literal__", "type": "double",
            "nullable": true, "metadata": {}}]}}));
        for listed in [&[][..], &["pa"]] {
            invalid(partitioned(
                ghost_loss.clone(),
                vec![marker.clone(), lit(json!({"Null": "double"}))],
                [Some("NaN"), None],
                listed,
            ));
        }
        // The absent optional patch's loss alone grants nothing: a listed column whose emitted
        // literal is a genuine null is refused.
        invalid(partitioned(
            ghost_loss.clone(),
            vec![
                lit(json!({"Null": "double"})),
                lit(json!({"Null": "double"})),
            ],
            [Some("NaN"), None],
            &["pa"],
        ));
        // And it requires nothing: the same transform with an emitted, listed loss reads.
        let sources = partitioned(
            ghost_loss,
            vec![lit(json!({"Double": null})), lit(json!({"Null": "double"}))],
            [Some("NaN"), None],
            &["pa"],
        )
        .unwrap();
        assert!(matches!(sources[2], Source::Literal(Scalar::Double(v)) if v.is_nan()));
        // A loss nested inside an emitted expression is refused.
        invalid(partitioned(
            json!({}),
            vec![
                json!({"Struct": [[lit(json!({"Double": null}))], null]}),
                lit(json!({"Null": "double"})),
            ],
            [Some("NaN"), None],
            &["pa"],
        ));
    }

    /// A top-level `Expression::Struct` transform, serialized by kernel itself, is walked in the
    /// same positions as `transform_sources`, lost literal included.
    #[test]
    fn struct_transforms_are_walked_like_their_sources() {
        let transform = Expression::struct_from([
            Expression::column(["a"]),
            Expression::column(["b"]),
            Expression::literal(Scalar::Double(f64::NAN)),
            Expression::literal(Scalar::Null(DataType::DOUBLE)),
        ]);
        let json = serde_json::to_value(&transform).unwrap();
        assert_eq!(
            json["Struct"][0][2],
            json!({"Literal": {"Double": null}}),
            "{json}"
        );
        let lost = surviving_lost_literals(&json, &physical()).unwrap();
        assert_eq!(lost, vec![None, None, Some(PrimitiveType::Double), None]);
        let logical: StructType = serde_json::from_value(json!({"type": "struct", "fields": [
            {"name": "a", "type": "long", "nullable": true, "metadata": {}},
            {"name": "b", "type": "long", "nullable": true, "metadata": {}},
            {"name": "pa", "type": "double", "nullable": true, "metadata": {}},
            {"name": "pb", "type": "double", "nullable": true, "metadata": {}},
        ]}))
        .unwrap();
        let file = partition_file(Some(json), [Some("NaN"), None], &["pa"]);
        let sources =
            logical_sources(&file, &physical(), &logical, &ColumnMappingModeV1::None).unwrap();
        assert!(matches!(sources[2], Source::Literal(Scalar::Double(v)) if v.is_nan()));
    }

    fn replaced_column_sources(file: &FileTaskV1) -> Result<Vec<Source>> {
        use delta_kernel::schema::StructField;
        let logical = StructType::try_new([
            StructField::nullable("pa", DataType::DOUBLE),
            StructField::nullable("b", DataType::LONG),
        ])
        .unwrap();
        logical_sources(file, &physical(), &logical, &ColumnMappingModeV1::None)
    }

    #[test]
    fn same_width_patch_replacements_preserve_non_finite_provenance() {
        // Replace physical a with partition pa. The two output columns still match the input width.
        let insertions = [lit(json!({"Double": null}))];
        for field in [
            json!({"keep_input": false, "insertions": insertions, "optional": false}),
            json!([false, insertions, false]),
        ] {
            let fields = json!({"a": field});
            for patch in [
                json!({"input_path": null, "field_patches": fields,
                    "prepended_fields": [], "appended_fields": []}),
                json!([null, fields, [], []]),
            ] {
                let mut file = partition_file(
                    Some(json!({"StructPatch": patch})),
                    [Some("NaN"), None],
                    &[],
                );
                invalid(replaced_column_sources(&file));
                file.non_finite_partitions.push("pa".into());
                let sources = replaced_column_sources(&file).unwrap();
                assert!(
                    matches!(&sources[..], [Source::Literal(Scalar::Double(v)), Source::Physical(1)] if v.is_nan())
                );
            }
        }
    }

    #[test]
    fn non_finite_provenance_requires_a_transform_before_parsing_raw_values() {
        for transform in [None, Some(serde_json::Value::Null)] {
            let mut file = partition_file(transform, [Some("abc"), None], &["pa"]);
            invalid(replaced_column_sources(&file));
            file.non_finite_partitions.clear();
            assert_eq!(
                replaced_column_sources(&file).unwrap_err().kind,
                axon_scan_task::LeafErrorKindV1::Corrupt
            );
            file.partition_values
                .insert("pa".into(), Some("1.5".into()));
            assert_eq!(
                replaced_column_sources(&file).unwrap(),
                [Source::Literal(Scalar::Double(1.5)), Source::Physical(1)]
            );
        }
    }

    /// A listed column whose raw value does not parse is an invalid task, not a corrupt file.
    #[test]
    fn an_unparseable_raw_value_for_a_lost_literal_is_an_invalid_task() {
        let message = invalid(partitioned(
            json!({}),
            vec![lit(json!({"Double": null})), lit(json!({"Null": "double"}))],
            [Some("abc"), None],
            &["pa"],
        ));
        assert!(message.contains("does not parse"), "{message}");
    }

    #[test]
    fn optional_patches_on_absent_columns_are_ignored() {
        let sources = transform_sources(
            &patch(json!({"a": field_patch(false), "ghost": field_patch(true)})),
            &physical(),
        )
        .unwrap();
        assert_eq!(sources, vec![Source::Physical(0), Source::Physical(1)]);
        // Dropping a column with a required patch (keep nothing, insert nothing).
        let sources = transform_sources(
            &patch(json!({"b": {"keep_input": false, "insertions": [], "optional": false}})),
            &physical(),
        )
        .unwrap();
        assert_eq!(sources, vec![Source::Physical(0)]);
    }
}
