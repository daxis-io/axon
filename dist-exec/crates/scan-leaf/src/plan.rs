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
use delta_kernel::schema::{MetadataColumnSpec, StructType};

use crate::agg::{AggPlan, Semantics};
use crate::dv::{self, DvSource};
use crate::error::{LeafError, Result};
use crate::filter::{self, Pred};
use crate::schema::{arrow_field, parse_partition_value, physical_name};
use axon_scan_task::location::TableRoot;

/// Reader features this leaf honours. Any other reader feature fails closed, including
/// `typeWidening` (Milestone 1 reads no widened files). Log-only features (handled by the
/// coordinator) are accepted because they do not change data files.
pub const SUPPORTED_READER_FEATURES: &[&str] = &[
    "deletionVectors",
    "columnMapping",
    "timestampNtz",
    "v2Checkpoint",
    "vacuumProtocolCheck",
];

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
    for feature in &task.table.reader_features {
        if !SUPPORTED_READER_FEATURES.contains(&feature.as_str()) {
            return Err(LeafError::unsupported(format!("reader feature {feature}")));
        }
    }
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
    let sources = match &file.transform {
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
            let expr: Expression = serde_json::from_value(json.clone()).map_err(|e| {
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
            let mut used = 0;
            for (i, pf) in physical.fields().enumerate() {
                let fp = patch.field_patches.get(pf.name().as_str());
                if fp.is_none_or(|fp| fp.keep_input) {
                    out.push(Source::Physical(i));
                }
                if let Some(fp) = fp {
                    for e in &fp.insertions {
                        out.push(field_source(e, physical)?);
                    }
                    used += 1;
                }
            }
            let required = patch.field_patches.values().filter(|p| !p.optional).count();
            if used < required {
                return Err(LeafError::invalid(
                    "transform patches a column missing from physical_schema",
                ));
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
