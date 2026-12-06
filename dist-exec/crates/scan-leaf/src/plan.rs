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
    let mut non_finite = 0;
    let mut sources = match &file.transform {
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
            let mut json = json.clone();
            // Non-finite literals arrive as `{"Float": null}`; each becomes a marker literal at its
            // own position (see `kernel_json`), restored below from its own column's raw value.
            non_finite = axon_scan_task::kernel_json::mark_non_finite_floats(&mut json);
            let expr: Expression = axon_scan_task::kernel_json::from_value(&json).map_err(|e| {
                LeafError::invalid(format!("transform is not a kernel expression: {e}"))
            })?;
            transform_sources(&expr, physical)?
        }
    };
    if sources.len() != logical.num_fields() {
        return Err(LeafError::invalid(format!(
            "transform yields {} columns, logical_schema has {}",
            sources.len(),
            logical.num_fields()
        )));
    }
    // Always: a marker the leaf did not create (one sent in the task) must fail too.
    resolve_non_finite_partition_literals(&mut sources, non_finite, file, logical, mode)?;
    for (src, lf) in sources.iter().zip(logical.fields()) {
        if let Source::Literal(s) = src {
            let literal_type = s.data_type();
            if !matches!(s, Scalar::Null(_)) && literal_type != *lf.data_type() {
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

/// The float type of a non-finite marker literal (`axon_scan_task::kernel_json::NON_FINITE_MARKER`).
fn non_finite_marker(scalar: &Scalar) -> Option<PrimitiveType> {
    let Scalar::Null(DataType::Struct(marker)) = scalar else {
        return None;
    };
    let mut fields = marker.fields();
    let field = fields.next()?;
    if fields.next().is_some() || field.name() != axon_scan_task::kernel_json::NON_FINITE_MARKER {
        return None;
    }
    match field.data_type() {
        DataType::Primitive(p @ (PrimitiveType::Float | PrimitiveType::Double)) => Some(p.clone()),
        _ => None,
    }
}

/// Restores the `count` non-finite literals that kernel's serde JSON wrote as `null`, each at the
/// position `mark_non_finite_floats` marked. Kernel builds a partition column's literal by parsing
/// that column's raw partition value (`parse_scalar`, which [`parse_partition_value`] also uses),
/// so each marker must sit at the top level, in the position of a float or double partition
/// column of the marker's type, and that column's **own** raw value must parse as NaN or
/// ±infinity; the marker then becomes that value. Anything else (a marker elsewhere, another
/// type, a finite or null raw value, a marker the leaf did not create) is `InvalidTask`. Genuine
/// null literals are never touched.
fn resolve_non_finite_partition_literals(
    sources: &mut [Source],
    count: usize,
    file: &FileTaskV1,
    logical: &StructType,
    mode: &ColumnMappingModeV1,
) -> Result<()> {
    fn nested_markers(source: &Source) -> usize {
        match source {
            Source::Struct(children) => children
                .iter()
                .map(|c| match c {
                    Source::Literal(s) if non_finite_marker(s).is_some() => 1,
                    other => nested_markers(other),
                })
                .sum(),
            _ => 0,
        }
    }
    let mut resolved = 0;
    for (src, lf) in sources.iter_mut().zip(logical.fields()) {
        if nested_markers(src) > 0 {
            return Err(LeafError::invalid(format!(
                "transform carries a non-finite literal inside column {}",
                lf.name()
            )));
        }
        let Source::Literal(scalar) = src else {
            continue;
        };
        let Some(marker_type) = non_finite_marker(scalar) else {
            continue;
        };
        let lost = |why: &str| {
            LeafError::invalid(format!(
                "transform carries a non-finite literal for column {}, but {why}",
                lf.name()
            ))
        };
        if *lf.data_type() != DataType::Primitive(marker_type) {
            return Err(lost("the column's type differs"));
        }
        let Some(raw) = file.partition_values.get(&physical_name(lf, mode)) else {
            return Err(lost("it is not a partition column"));
        };
        let parsed = parse_partition_value(raw.as_deref(), lf.data_type())?;
        if !(matches!(parsed, Scalar::Float(v) if !v.is_finite())
            || matches!(parsed, Scalar::Double(v) if !v.is_finite()))
        {
            return Err(lost(&format!(
                "its raw partition value {raw:?} is not NaN or infinite"
            )));
        }
        *src = Source::Literal(parsed);
        resolved += 1;
    }
    if resolved != count {
        return Err(LeafError::invalid(format!(
            "transform carries {resolved} non-finite markers, {count} non-finite literals"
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
        // A lost non-finite literal; resolved by `resolve_non_finite_partition_literals`.
        Expression::Literal(s) if non_finite_marker(s).is_some() => Ok(Source::Literal(s.clone())),
        Expression::Literal(s) => match s {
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

    /// A file of `physical()` partitioned by double `p`, with kernel's transform appending `p`'s
    /// literal (`literal` JSON) and the raw partition value `raw`.
    fn partitioned_file(literal: serde_json::Value, raw: Option<&str>) -> (FileTaskV1, StructType) {
        let logical: StructType = serde_json::from_value(json!({"type": "struct", "fields": [
            {"name": "a", "type": "long", "nullable": true, "metadata": {}},
            {"name": "b", "type": "long", "nullable": true, "metadata": {}},
            {"name": "p", "type": "double", "nullable": true, "metadata": {}},
        ]}))
        .unwrap();
        let file = FileTaskV1 {
            path: "f.parquet".into(),
            size: 1,
            modification_time: 0,
            num_records: None,
            partition_values: [("p".to_string(), raw.map(str::to_string))].into(),
            deletion_vector: None,
            transform: Some(json!({"StructPatch": {
                "input_path": null,
                "field_patches": {},
                "prepended_fields": [],
                "appended_fields": [{"Literal": literal}],
            }})),
            row_groups: vec![],
        };
        (file, logical)
    }

    fn partition_literal(literal: serde_json::Value, raw: Option<&str>) -> Result<Source> {
        let (file, logical) = partitioned_file(literal, raw);
        logical_sources(&file, &physical(), &logical, &ColumnMappingModeV1::None)
            .map(|mut sources| sources.pop().unwrap())
    }

    /// Kernel's serde JSON writes a NaN or infinite partition literal as `{"Double": null}`; the
    /// leaf restores it from the raw partition value kernel parsed it from.
    #[test]
    fn non_finite_partition_literals_are_restored_from_the_raw_value() {
        for (raw, expected) in [
            ("NaN", f64::NAN),
            ("Infinity", f64::INFINITY),
            ("-Infinity", f64::NEG_INFINITY),
        ] {
            match partition_literal(json!({"Double": null}), Some(raw)).unwrap() {
                Source::Literal(Scalar::Double(v)) => {
                    assert_eq!(v.to_bits(), expected.to_bits(), "{raw}")
                }
                other => panic!("{raw}: {other:?}"),
            }
        }
        // A genuine null partition stays null; a finite literal is untouched.
        assert_eq!(
            partition_literal(json!({"Null": "double"}), None).unwrap(),
            Source::Literal(Scalar::Null(DataType::DOUBLE))
        );
        assert_eq!(
            partition_literal(json!({"Double": 1.5}), Some("1.5")).unwrap(),
            Source::Literal(Scalar::Double(1.5))
        );
        // A lost literal whose raw value is finite, or null, disagrees with kernel: fail closed.
        for raw in [Some("1.5"), None] {
            let e = partition_literal(json!({"Double": null}), raw).unwrap_err();
            assert_eq!(
                e.kind,
                axon_scan_task::LeafErrorKindV1::InvalidTask,
                "{raw:?}"
            );
        }
    }

    /// Two double partition columns `pa` and `pb`, whose literals kernel's transform appends.
    fn two_partitions(
        literals: [serde_json::Value; 2],
        raw: [Option<&str>; 2],
    ) -> Result<Vec<Source>> {
        let logical: StructType = serde_json::from_value(json!({"type": "struct", "fields": [
            {"name": "a", "type": "long", "nullable": true, "metadata": {}},
            {"name": "b", "type": "long", "nullable": true, "metadata": {}},
            {"name": "pa", "type": "double", "nullable": true, "metadata": {}},
            {"name": "pb", "type": "double", "nullable": true, "metadata": {}},
        ]}))
        .unwrap();
        let (mut file, _) = partitioned_file(json!({"Double": 0.0}), None);
        file.partition_values = [
            ("pa".to_string(), raw[0].map(str::to_string)),
            ("pb".to_string(), raw[1].map(str::to_string)),
        ]
        .into();
        let [la, lb] = literals;
        file.transform = Some(json!({"StructPatch": {
            "input_path": null,
            "field_patches": {},
            "prepended_fields": [],
            "appended_fields": [{"Literal": la}, {"Literal": lb}],
        }}));
        logical_sources(&file, &physical(), &logical, &ColumnMappingModeV1::None)
    }

    /// A lost non-finite literal is restored only from its own column's raw value: `pa` lost its
    /// literal but its raw value is 1.5, while `pb` is a genuine null whose raw value is NaN.
    /// Matching by count alone restored `pb` instead and accepted the task.
    #[test]
    fn a_non_finite_literal_is_restored_only_from_its_own_column() {
        let e = two_partitions(
            [json!({"Double": null}), json!({"Null": "double"})],
            [Some("1.5"), Some("NaN")],
        )
        .unwrap_err();
        assert_eq!(e.kind, axon_scan_task::LeafErrorKindV1::InvalidTask);
        assert!(e.message.contains("column pa"), "{}", e.message);

        // The consistent pair: pa's lost NaN from its raw NaN, pb's genuine null.
        let sources = two_partitions(
            [json!({"Double": null}), json!({"Null": "double"})],
            [Some("NaN"), None],
        )
        .unwrap();
        assert!(matches!(sources[2], Source::Literal(Scalar::Double(v)) if v.is_nan()));
        assert_eq!(sources[3], Source::Literal(Scalar::Null(DataType::DOUBLE)));

        // A marker sent in the task (not created by the leaf), or on a non-partition column.
        let marker = json!({"Null": {"type": "struct", "fields": [{
            "name": axon_scan_task::kernel_json::NON_FINITE_MARKER,
            "type": "double", "nullable": true, "metadata": {}}]}});
        let e =
            two_partitions([marker, json!({"Null": "double"})], [Some("NaN"), None]).unwrap_err();
        assert_eq!(e.kind, axon_scan_task::LeafErrorKindV1::InvalidTask);
        let (file, logical) = partitioned_file(json!({"Double": null}), Some("NaN"));
        let mut file = file;
        file.partition_values.clear();
        let e =
            logical_sources(&file, &physical(), &logical, &ColumnMappingModeV1::None).unwrap_err();
        assert_eq!(e.kind, axon_scan_task::LeafErrorKindV1::InvalidTask);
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
