//! Compiles a validated scan task into an executable plan before any I/O. Every rejection of the task's
//! shape happens here, so a bad task never costs a range read.
//!
//! Logical reconstruction is kernel's. Per file, the executor reads the task's physical schema
//! (restricted to the columns the working set needs) with kernel's `ParquetReadPlan`, then
//! evaluates the file's transform with kernel's `ArrowEvaluationHandler`
//! (`transform_to_logical_with_handler`): partition literals, physical-to-logical renames,
//! nested structs, whatever expression kernel emitted. The plan prepares that per file:
//!
//! - the transform as kernel serialized it, with its non-finite partition literals restored
//!   ([`restore_non_finite_partition_literals`]): kernel's serde JSON writes NaN and infinity as
//!   `null`, so each is restored out of band from its own column's raw partition value;
//! - for a task without a transform (an old task), a struct of physical column references and
//!   partition literals parsed from the raw partition map, evaluated by kernel the same way;
//! - both checked against a zero-row physical batch before any read.
use std::collections::BTreeSet;
use std::sync::Arc;

use arrow_array::{new_empty_array, ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::{DataType as ArrowType, Field, Schema, SchemaRef};
use axon_scan_task::location::TableRoot;
use axon_scan_task::{ColumnMappingModeV1, FileTaskV1, ScanTaskV2};
use delta_kernel::engine::arrow_conversion::TryFromKernel;
use delta_kernel::engine::arrow_data::{ArrowEngineData, EngineDataArrowExt};
use delta_kernel::engine::arrow_expression::ArrowEvaluationHandler;
use delta_kernel::engine::parquet_read_plan::ParquetFieldMatching;
use delta_kernel::expressions::{
    Expression, ExpressionFieldPatch, ExpressionRef, ExpressionStructPatch, Scalar,
};
use delta_kernel::scan::state::transform_to_logical_with_handler;
use delta_kernel::schema::{
    DataType, MetadataColumnSpec, SchemaRef as KernelSchemaRef, StructType,
};

use crate::agg::{AggPlan, Semantics};
use crate::dv::{self, DvPlan};
use crate::error::{LeafError, Result};
use crate::filter::{self, Pred};
use crate::schema::{arrow_field, parse_partition_value, physical_name, same_transform_values};

/// Reader features this leaf honours: the list the coordinator plans with, shared through
/// [`axon_scan_task::delta`]. Any other reader feature fails closed, including `typeWidening`.
/// Log-only features (handled by the coordinator) are accepted because they do not change data
/// files.
///
/// Kernel's own read-support check (`TableConfiguration::ensure_operation_supported`) needs the
/// snapshot's protocol and metadata, which a leaf never sees, and kernel exposes it only under
/// `internal-api` (not built for wasm32 leaves); the coordinator runs it before planning.
pub use axon_scan_task::delta::SUPPORTED_READER_FEATURES;

pub(crate) struct FilePlan {
    pub location: String,
    pub dv: Option<DvPlan>,
    /// The transform kernel evaluates over the physical batch to produce the logical schema.
    pub transform: Transform,
    /// Bytes per row the transform's literals take once materialized (export admission).
    pub literal_row_bytes: u64,
}

pub(crate) enum Output {
    /// Working-column indices emitted as Arrow IPC, in projection order.
    Rows {
        columns: Vec<usize>,
        schema: SchemaRef,
    },
    Aggregate(AggPlan),
}

/// Where the transform's input column for one physical field comes from.
pub(crate) enum Slot {
    /// A fixed-up field of [`Plan::read`] and its expected Arrow value type.
    Read { index: usize, expected: ArrowType },
    /// Not needed by the working columns: all nulls of this (kernel's) Arrow type.
    Null(ArrowType),
}

pub(crate) struct Plan {
    pub mode: ColumnMappingModeV1,
    /// Kernel's strict field matching for the mode: `Id` for id mode, `Name` otherwise.
    pub matching: ParquetFieldMatching,
    pub logical: KernelSchemaRef,
    /// The physical fields read from files: those the working columns need, in physical order.
    pub read: KernelSchemaRef,
    /// Every physical field, in order, by name: where its column comes from.
    pub layout: Vec<(String, Slot)>,
    /// `read` includes a row index metadata column.
    pub row_index: bool,
    /// Logical-schema indices of the working columns, ascending.
    pub work: Vec<usize>,
    pub work_schema: SchemaRef,
    pub filter: Option<Pred>,
    pub output: Output,
    pub files: Vec<FilePlan>,
}

impl Plan {
    pub(crate) fn working_batch(&self, logical: &RecordBatch, rows: usize) -> Result<RecordBatch> {
        if logical.num_rows() != rows || logical.num_columns() != self.logical.num_fields() {
            return Err(LeafError::corrupt(format!(
                "transform returned {} rows and {} columns, expected {rows} rows and {} columns",
                logical.num_rows(),
                logical.num_columns(),
                self.logical.num_fields()
            )));
        }
        let columns = self
            .work
            .iter()
            .zip(self.work_schema.fields())
            .map(|(i, field)| crate::schema::logical_column(logical.column(*i), field))
            .collect::<Result<Vec<_>>>()?;
        RecordBatch::try_new_with_options(
            self.work_schema.clone(),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(rows)),
        )
        .map_err(|e| LeafError::internal(format!("logical batch: {e}")))
    }

    /// Bytes per row the physical batch gains beyond the decoded columns: null columns for the
    /// physical fields not read, and the row index.
    pub(crate) fn unread_row_bytes(&self) -> u64 {
        self.layout
            .iter()
            .filter_map(|(_, slot)| match slot {
                Slot::Null(t) => Some(t),
                Slot::Read { .. } => None,
            })
            .map(crate::dictionary::null_row_bytes)
            .sum::<u64>()
            + if self.row_index { 8 } else { 0 }
    }

    /// The full physical batch the transform reads: `read` (fixed up by kernel, aligned to
    /// [`Self::read`]) plus an all-null column for every physical field not read.
    pub(crate) fn physical_batch(&self, read: &RecordBatch) -> Result<PhysicalBatch> {
        PhysicalBatch::from_read(read, &self.layout)
    }
}

/// Only checked Arrow arrays and typed null placeholders may reach the transform evaluator.
#[derive(Debug)]
pub(crate) struct PhysicalBatch(RecordBatch);

impl PhysicalBatch {
    fn from_read(read: &RecordBatch, layout: &[(String, Slot)]) -> Result<Self> {
        let n = read.num_rows();
        let mut fields = Vec::with_capacity(layout.len());
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(layout.len());
        for (name, slot) in layout {
            let column = match slot {
                Slot::Read { index, expected } => {
                    let column = read.columns().get(*index).ok_or_else(|| {
                        LeafError::corrupt(format!("fixed-up batch has no physical column {name}"))
                    })?;
                    if !same_transform_values(expected, column.data_type()) {
                        return Err(LeafError::corrupt(format!(
                            "physical column {name} has Arrow type {}, expected {expected} before transform",
                            column.data_type()
                        )));
                    }
                    column.clone()
                }
                Slot::Null(t) => arrow_array::new_null_array(t, n),
            };
            fields.push(Field::new(name, column.data_type().clone(), true));
            columns.push(column);
        }
        RecordBatch::try_new_with_options(
            Arc::new(Schema::new(fields)),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(n)),
        )
        .map(Self)
        .map_err(|e| LeafError::internal(format!("physical batch: {e}")))
    }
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
    let physical = Arc::new(parse_schema(&task.physical_schema, "physical_schema")?);
    let logical = parse_schema(&task.logical_schema, "logical_schema")?;
    let matching = match mode {
        ColumnMappingModeV1::Id => {
            crate::schema::check_physical_field_ids(&physical)?;
            ParquetFieldMatching::Id
        }
        ColumnMappingModeV1::None | ColumnMappingModeV1::Name => ParquetFieldMatching::Name,
    };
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
    let work_fields: Vec<_> = work
        .iter()
        .map(|i| {
            logical
                .field_at_index(*i)
                .expect("index from logical")
                .clone()
        })
        .collect();
    let work_schema = Arc::new(Schema::new(
        work_fields
            .iter()
            .map(arrow_field)
            .collect::<Result<Vec<_>>>()?,
    ));
    let work_struct = StructType::try_new(work_fields.iter().cloned())
        .map_err(|e| LeafError::invalid(format!("working columns: {e}")))?;
    let filter = filter.map(|f| f.bind(&work_struct)).transpose()?;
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

    let transforms = task
        .files
        .iter()
        .map(|file| transform(file, &physical, &logical, &mode))
        .collect::<Result<Vec<_>>>()?;
    let mut needed = BTreeSet::new();
    for t in &transforms {
        read_columns(&t.expr, &t.input, &work, &mut needed);
    }
    let mut read_fields = Vec::new();
    let mut layout = Vec::with_capacity(physical.num_fields());
    let mut row_index = false;
    for pf in physical.fields() {
        let expected = ArrowType::try_from_kernel(pf.data_type())
            .map_err(|e| LeafError::unsupported(format!("physical column {}: {e}", pf.name())))?;
        if needed.contains(pf.name()) {
            match pf.get_metadata_column_spec() {
                None => {}
                Some(MetadataColumnSpec::RowIndex) => row_index = true,
                Some(other) => {
                    return Err(LeafError::unsupported(format!(
                        "metadata column {} ({other:?})",
                        pf.name()
                    )))
                }
            }
            layout.push((
                pf.name().clone(),
                Slot::Read {
                    index: read_fields.len(),
                    expected,
                },
            ));
            read_fields.push(pf.clone());
        } else {
            layout.push((pf.name().clone(), Slot::Null(expected)));
        }
    }
    let read = Arc::new(
        StructType::try_new(read_fields)
            .map_err(|e| LeafError::invalid(format!("physical_schema: {e}")))?,
    );
    let logical = Arc::new(logical);

    // Locations follow the shared contract (`axon_scan_task::location`); `validate()` above has
    // already applied it to every file and deletion vector, so these cannot fail here.
    let root = TableRoot::parse(&task.table.root_uri)
        .map_err(|e| LeafError::invalid(format!("table root_uri: {e}")))?;
    let mut plan = Plan {
        mode,
        matching,
        logical,
        read,
        layout,
        row_index,
        work,
        work_schema,
        filter,
        output,
        files: Vec::new(),
    };
    let empty = plan.physical_batch(&empty_batch(&plan.read)?)?;
    plan.files = task
        .files
        .iter()
        .zip(transforms)
        .map(|(f, expr)| {
            compile_file(
                &root,
                task.limits.max_buffered_bytes,
                f,
                &plan,
                &empty,
                expr,
            )
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(plan)
}

/// Collect the physical inputs of the selected logical outputs, including references whose
/// names differ from the logical output. Kernel evaluates the transform after projection.
fn read_columns(
    expr: &Expression,
    physical: &StructType,
    work: &[usize],
    needed: &mut BTreeSet<String>,
) {
    let mut position = 0;
    let mut emit = |field: Option<&Expression>, passthrough: Option<&String>| {
        if work.binary_search(&position).is_ok() {
            if let Some(field) = field {
                needed.extend(
                    field
                        .references()
                        .iter()
                        .filter_map(|c| c.path().first().cloned()),
                );
            } else if let Some(name) = passthrough {
                needed.insert(name.clone());
            }
        }
        position += 1;
    };
    match expr {
        Expression::Struct(fields, None) => fields.iter().for_each(|e| emit(Some(e), None)),
        Expression::StructPatch(patch) => {
            for e in &patch.prepended_fields {
                emit(Some(e), None);
            }
            for pf in physical.fields() {
                let fp = patch.field_patches.get(pf.name());
                if fp.is_none_or(|fp| fp.keep_input) {
                    emit(None, Some(pf.name()));
                }
                if let Some(fp) = fp {
                    for e in &fp.insertions {
                        emit(Some(e), None);
                    }
                }
            }
            for e in &patch.appended_fields {
                emit(Some(e), None);
            }
        }
        _ => unreachable!("validated scan transform"),
    }
}

/// A zero-row batch of `schema`'s Arrow types.
fn empty_batch(schema: &StructType) -> Result<RecordBatch> {
    let arrow = Schema::try_from_kernel(schema)
        .map_err(|e| LeafError::unsupported(format!("physical_schema: {e}")))?;
    let columns = arrow
        .fields()
        .iter()
        .map(|f| new_empty_array(f.data_type()))
        .collect();
    RecordBatch::try_new_with_options(
        Arc::new(arrow),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(0)),
    )
    .map_err(|e| LeafError::internal(format!("empty physical batch: {e}")))
}

fn compile_file(
    root: &TableRoot,
    max_buffered: u64,
    file: &FileTaskV1,
    plan: &Plan,
    empty: &PhysicalBatch,
    transform: Transform,
) -> Result<FilePlan> {
    // The canonical absolute URL is what the RangeReader receives.
    let location = root
        .resolve_file(&file.path)
        .map_err(|e| LeafError::invalid(format!("file location {:?}: {e}", file.path)))?
        .url;
    let dv = file
        .deletion_vector
        .as_ref()
        .map(|d| dv::plan(d, root, max_buffered))
        .transpose()?;
    // Validate the same transform and input order used at execution, before any I/O.
    let logical = transform
        .evaluate(empty, &plan.logical)
        .map_err(|e| LeafError::invalid(format!("transform of {}: {e}", file.path)))?;
    plan.working_batch(&logical, 0)
        .map_err(|e| LeafError::invalid(format!("transform of {}: {}", file.path, e.message)))?;
    Ok(FilePlan {
        location,
        dv,
        literal_row_bytes: literal_row_bytes(&transform.expr, true),
        transform,
    })
}

#[derive(Debug)]
pub(crate) struct Transform {
    expr: ExpressionRef,
    input: KernelSchemaRef,
    // Old tasks can request physical columns in a different order from the file schema.
    projection: Option<Vec<usize>>,
}

impl Transform {
    pub(crate) fn evaluate(
        &self,
        batch: &PhysicalBatch,
        logical: &StructType,
    ) -> delta_kernel::error::KernelResult<RecordBatch> {
        let batch = match &self.projection {
            Some(indices) => batch.0.project(indices)?,
            None => batch.0.clone(),
        };
        transform_to_logical_with_handler(
            &ArrowEvaluationHandler,
            Box::new(ArrowEngineData::new(batch)),
            &self.input,
            logical,
            Some(self.expr.clone()),
        )?
        .try_into_record_batch()
    }
}

/// The file's kernel transform (non-finite literals restored) or, for a task without one, the
/// partition-map fallback.
fn transform(
    file: &FileTaskV1,
    physical: &KernelSchemaRef,
    logical: &StructType,
    mode: &ColumnMappingModeV1,
) -> Result<Transform> {
    let Some(json) = file.transform.as_ref().filter(|json| !json.is_null()) else {
        if !file.non_finite_partitions.is_empty() {
            return Err(LeafError::invalid(
                "non_finite_partitions requires a transform",
            ));
        }
        return fallback_transform(file, physical, logical, mode);
    };
    let mut decodable = json.clone();
    axon_scan_task::kernel_json::null_non_finite_floats(&mut decodable);
    let mut expr: Expression = axon_scan_task::kernel_json::from_value(&decodable)
        .map_err(|e| LeafError::invalid(format!("transform is not a kernel expression: {e}")))?;
    restore_non_finite_partition_literals(&mut expr, json, file, physical, logical, mode)?;
    Ok(Transform {
        expr: Arc::new(expr),
        input: physical.clone(),
        projection: None,
    })
}

/// For tasks without a transform: every logical field is the physical column of its physical
/// name, else a partition value parsed from the file's raw partition map (Delta's partition value
/// serialization, kernel's `parse_scalar`).
///
/// Keep physical columns as patch inputs. Kernel then applies the logical schema's nested
/// names by position, including under lists and maps, and keeps nested null masks.
fn fallback_transform(
    file: &FileTaskV1,
    physical: &StructType,
    logical: &StructType,
    mode: &ColumnMappingModeV1,
) -> Result<Transform> {
    let mut patch = ExpressionStructPatch::default();
    let mut names = Vec::new();
    let mut indices = Vec::new();
    for lf in logical.fields() {
        let name = physical_name(lf, mode);
        if let Some(index) = physical.index_of(&name) {
            check_column(physical, &name, lf.data_type())?;
            names.push(name);
            indices.push(index);
        } else if let Some(raw) = file.partition_values.get(&name) {
            let literal = Arc::new(Expression::literal(parse_partition_value(
                raw.as_deref(),
                lf.data_type(),
            )?));
            match names.last() {
                Some(previous) => patch
                    .field_patches
                    .entry(previous.clone())
                    .or_insert_with(|| ExpressionFieldPatch {
                        keep_input: true,
                        insertions: Vec::new(),
                        optional: false,
                    })
                    .insertions
                    .push(literal),
                None => patch.prepended_fields.push(literal),
            }
        } else {
            return Err(LeafError::invalid(format!(
                "logical column {} has no physical column or partition value",
                lf.name()
            )));
        }
    }
    let input = physical
        .project(&names)
        .map_err(|e| LeafError::invalid(format!("legacy physical projection: {e}")))?;
    Ok(Transform {
        expr: Arc::new(Expression::StructPatch(patch)),
        input,
        projection: Some(indices),
    })
}

/// Pair each emitted kernel expression with its original wire literal before kernel evaluates
/// it. A genuine typed null and a lost float become indistinguishable after deserialization.
/// Serde accepts struct fields by name or by position, including in old task envelopes.
fn restore_non_finite_partition_literals(
    expr: &mut Expression,
    json: &serde_json::Value,
    file: &FileTaskV1,
    physical: &StructType,
    logical: &StructType,
    mode: &ColumnMappingModeV1,
) -> Result<()> {
    use axon_scan_task::kernel_json::{has_non_finite_floats, lost_float};
    use serde_json::Value;
    fn member<'a>(value: &'a Value, name: &str, index: usize) -> &'a Value {
        value.get(name).unwrap_or(&value[index])
    }
    let mut restored = BTreeSet::new();
    let mut visit = |fields: &mut [ExpressionRef], raw: &Value, pos: &mut usize| -> Result<()> {
        for (index, field) in fields.iter_mut().enumerate() {
            let wire = raw
                .get(index)
                .ok_or_else(|| LeafError::invalid("missing transform expression"))?;
            let lf = logical
                .field_at_index(*pos)
                .ok_or_else(|| LeafError::invalid("transform exceeds logical schema"))?;
            *pos += 1;
            if let Some(ty) = wire.get("Literal").and_then(lost_float) {
                let name = physical_name(lf, mode);
                let lost_type = if ty == "float" {
                    DataType::FLOAT
                } else {
                    DataType::DOUBLE
                };
                if !file.non_finite_partitions.contains(&name) || *lf.data_type() != lost_type {
                    return Err(LeafError::invalid(format!("lost {ty} literal for column {name} disagrees with non_finite_partitions or logical schema")));
                }
                let value = file.partition_values.get(&name).and_then(Option::as_deref);
                let scalar = parse_partition_value(value, lf.data_type()).map_err(|e| {
                    LeafError::invalid(format!("partition {name} does not parse: {}", e.message))
                })?;
                if !(matches!(scalar, Scalar::Float(v) if !v.is_finite())
                    || matches!(scalar, Scalar::Double(v) if !v.is_finite()))
                    || !restored.insert(name.clone())
                {
                    return Err(LeafError::invalid(format!("lost literal for column {name} requires its own non-finite partition value")));
                }
                *field = Arc::new(Expression::Literal(scalar));
            } else if has_non_finite_floats(wire) {
                return Err(LeafError::invalid(
                    "non-finite literal inside a nested transform expression",
                ));
            }
            check_field(field, lf.data_type(), physical)?;
        }
        Ok(())
    };
    let mut pos = 0;
    match expr {
        Expression::Struct(fields, None) => visit(fields, &json["Struct"][0], &mut pos)?,
        Expression::StructPatch(patch) if patch.input_path.is_none() => {
            let raw = &json["StructPatch"];
            visit(
                &mut patch.prepended_fields,
                member(raw, "prepended_fields", 2),
                &mut pos,
            )?;
            for pf in physical.fields() {
                let fp = patch.field_patches.get_mut(pf.name());
                if fp.as_ref().is_none_or(|fp| fp.keep_input) {
                    let lf = logical
                        .field_at_index(pos)
                        .ok_or_else(|| LeafError::invalid("transform exceeds logical schema"))?;
                    check_column(physical, pf.name(), lf.data_type())?;
                    pos += 1;
                }
                if let Some(fp) = fp {
                    let raw_field = &member(raw, "field_patches", 1)[pf.name().as_str()];
                    visit(
                        &mut fp.insertions,
                        member(raw_field, "insertions", 1),
                        &mut pos,
                    )?;
                }
            }
            visit(
                &mut patch.appended_fields,
                member(raw, "appended_fields", 3),
                &mut pos,
            )?;
        }
        other => return Err(LeafError::unsupported(format!("transform {other}"))),
    }
    if pos != logical.num_fields() || restored.len() != file.non_finite_partitions.len() {
        return Err(LeafError::invalid(
            "transform outputs disagree with logical schema or non_finite_partitions",
        ));
    }
    Ok(())
}

/// Kernel applies the logical schema by position and can cast compatible leaf types. Delta
/// scan transforms may relabel an input but its value types must already match.
fn check_column(physical: &StructType, name: &str, expected: &DataType) -> Result<()> {
    fn same_values(input: &DataType, output: &DataType) -> bool {
        match (input, output) {
            (DataType::Struct(input), DataType::Struct(output)) => {
                input.num_fields() == output.num_fields()
                    && input
                        .fields()
                        .zip(output.fields())
                        .all(|(a, b)| same_values(a.data_type(), b.data_type()))
            }
            (DataType::Array(input), DataType::Array(output)) => {
                same_values(input.element_type(), output.element_type())
            }
            (DataType::Map(input), DataType::Map(output)) => {
                same_values(input.key_type(), output.key_type())
                    && same_values(input.value_type(), output.value_type())
            }
            _ => input == output,
        }
    }
    let input = physical
        .field(name)
        .ok_or_else(|| LeafError::invalid(format!("unknown transform column {name}")))?;
    if !same_values(input.data_type(), expected) {
        return Err(LeafError::invalid(format!(
            "transform column {name} has type {}, expected {expected}",
            input.data_type()
        )));
    }
    Ok(())
}

/// Admit the scan transform subset for which reconstruction charges allocations. Kernel checks
/// the column references and evaluates the expression on a zero-row batch before any I/O.
fn check_field(expr: &Expression, expected: &DataType, physical: &StructType) -> Result<()> {
    match expr {
        Expression::Literal(s) if s.data_type() != *expected => Err(LeafError::invalid(format!(
            "transform literal has type {:?}, expected {expected:?}",
            s.data_type()
        ))),
        Expression::Literal(Scalar::Null(t)) if !matches!(t, DataType::Primitive(_)) => Err(
            LeafError::invalid("non-primitive null literal in transform"),
        ),
        Expression::Literal(Scalar::Struct(_) | Scalar::Array(_) | Scalar::Map(_)) => {
            Err(LeafError::unsupported("nested literal in transform"))
        }
        Expression::Literal(s) => crate::schema::check_literal(s),
        Expression::Column(c) if c.path().is_empty() => {
            Err(LeafError::invalid("empty transform column"))
        }
        Expression::Column(c) if c.path().len() == 1 => {
            check_column(physical, &c.path()[0], expected)
        }
        Expression::Struct(fields, None) => {
            let DataType::Struct(s) = expected else {
                return Err(LeafError::invalid("expected a struct transform output"));
            };
            if fields.len() != s.num_fields() {
                return Err(LeafError::invalid("struct transform field count"));
            }
            fields
                .iter()
                .zip(s.fields())
                .try_for_each(|(e, f)| check_field(e, f.data_type(), physical))
        }
        other => Err(LeafError::unsupported(format!(
            "transform expression {other}"
        ))),
    }
}

/// Bytes per row the literals of a transform take once kernel materializes them: string and
/// binary values with their offsets, fixed widths otherwise, one more byte per nested struct.
fn literal_row_bytes(e: &Expression, top: bool) -> u64 {
    match e {
        Expression::Literal(s) => match s {
            // The value, its offset, and the builder's iteration of it.
            Scalar::String(v) => v.len() as u64 + 4,
            Scalar::Binary(v) => v.len() as u64 + 4,
            Scalar::Boolean(_) | Scalar::Byte(_) => 1,
            Scalar::Short(_) => 2,
            Scalar::Integer(_) | Scalar::Float(_) | Scalar::Date(_) => 4,
            Scalar::Decimal(_) => 16,
            // Long, double, timestamps; nulls (zeroed values or offsets).
            _ => 8,
        },
        Expression::Struct(fields, _) => {
            u64::from(!top)
                + fields
                    .iter()
                    .map(|f| literal_row_bytes(f, false))
                    .sum::<u64>()
        }
        Expression::StructPatch(patch) => patch
            .prepended_fields
            .iter()
            .chain(patch.appended_fields.iter())
            .chain(
                patch
                    .field_patches
                    .values()
                    .flat_map(|fp| fp.insertions.iter()),
            )
            .map(|f| literal_row_bytes(f, false))
            .sum(),
        _ => 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::cast::AsArray;
    use arrow_array::{
        Array, Int16Array, Int32Array, Int64Array, MapArray, StringArray, StructArray,
    };
    use arrow_buffer::{NullBuffer, OffsetBuffer};
    use serde_json::json;

    fn read_input(schema: &StructType, batch: &RecordBatch) -> Result<PhysicalBatch> {
        let layout: Vec<_> = schema
            .fields()
            .enumerate()
            .map(|(index, field)| {
                (
                    field.name().clone(),
                    Slot::Read {
                        index,
                        expected: ArrowType::try_from_kernel(field.data_type()).unwrap(),
                    },
                )
            })
            .collect();
        PhysicalBatch::from_read(batch, &layout)
    }

    #[test]
    fn physical_nested_value_type_mismatch_cannot_reach_transform() {
        let expected: StructType = serde_json::from_value(json!({"type": "struct", "fields": [
            {"name": "data", "nullable": true, "type": {"type": "struct", "fields": [
                {"name": "value", "nullable": true, "type": "integer"},
            ]}},
        ]}))
        .unwrap();
        let batch = |values: ArrayRef| {
            let field = Arc::new(Field::new("value", values.data_type().clone(), true));
            let nested = Arc::new(StructArray::from(vec![(field, values)]));
            RecordBatch::try_from_iter([("data", nested as ArrayRef)]).unwrap()
        };
        // The top-level struct matches in both cases. Kernel accepts widening the actual
        // Int16 child to Int32, but storage normalization must finish before this boundary.
        read_input(&expected, &batch(Arc::new(Int32Array::from(vec![7])))).unwrap();
        let error = read_input(&expected, &batch(Arc::new(Int16Array::from(vec![7])))).unwrap_err();
        assert_eq!(error.kind, axon_scan_task::LeafErrorKindV1::Corrupt);
        assert!(error.message.contains("physical column data"));
        assert!(error.message.contains("before transform"));
    }

    #[test]
    fn transform_preserves_mapped_map_struct_values_offsets_and_nulls() {
        let schema = |root: &str, child: &str| {
            serde_json::from_value::<StructType>(json!({"type": "struct", "fields": [
                {"name": root, "nullable": true,
                 "metadata": {"delta.columnMapping.physicalName": "physical_map"},
                 "type": {"type": "map", "keyType": "string", "valueContainsNull": true,
                    "valueType": {"type": "struct", "fields": [
                        {"name": child, "nullable": true, "type": "long"}
                    ]}}}
            ]}))
            .unwrap()
        };
        let physical = Arc::new(schema("physical_map", "physical_value"));
        let logical = schema("map", "value");
        let integers = Arc::new(Int64Array::from(vec![
            Some(9_007_199_254_740_993),
            None,
            Some(-11),
        ]));
        let struct_nulls = NullBuffer::from(vec![true, false, true]);
        let structs = StructArray::new(
            vec![Field::new("physical_value", ArrowType::Int64, true)].into(),
            vec![integers.clone()],
            Some(struct_nulls.clone()),
        );
        let keys = Arc::new(StringArray::from(vec!["a", "b", "c"]));
        let entries = StructArray::from(vec![
            (
                Arc::new(Field::new("writer_key", ArrowType::Utf8, false)),
                keys.clone() as ArrayRef,
            ),
            (
                Arc::new(Field::new(
                    "writer_value",
                    structs.data_type().clone(),
                    true,
                )),
                Arc::new(structs) as ArrayRef,
            ),
        ]);
        let offsets = OffsetBuffer::new(vec![0, 2, 2, 3].into());
        let map_nulls = NullBuffer::from(vec![true, false, true]);
        let map = MapArray::new(
            Arc::new(Field::new(
                "writer_entries",
                entries.data_type().clone(),
                false,
            )),
            offsets.clone(),
            entries,
            Some(map_nulls.clone()),
            false,
        );
        let read =
            RecordBatch::try_from_iter([("physical_map", Arc::new(map) as ArrayRef)]).unwrap();
        let batch = read_input(&physical, &read).unwrap();
        let field = arrow_field(logical.field("map").unwrap()).unwrap();
        let patch = Expression::StructPatch(ExpressionStructPatch::default());
        for wire in [Some(serde_json::to_value(patch).unwrap()), None] {
            let file = partition_file(wire, [None, None], &[]);
            let transform =
                transform(&file, &physical, &logical, &ColumnMappingModeV1::Name).unwrap();
            let logical_batch = transform.evaluate(&batch, &logical).unwrap();
            let output = crate::schema::logical_column(logical_batch.column(0), &field).unwrap();
            assert_eq!(output.data_type(), field.data_type());
            let output = output.as_map();
            assert_eq!(output.offsets(), &offsets);
            assert_eq!(output.nulls(), Some(&map_nulls));
            assert_eq!(output.keys().as_ref(), keys.as_ref() as &dyn Array);
            let values = output.values().as_struct();
            assert_eq!(values.fields()[0].name(), "value");
            assert_eq!(values.nulls(), Some(&struct_nulls));
            assert_eq!(values.column(0).as_ref(), integers.as_ref() as &dyn Array);
        }
    }

    fn physical() -> KernelSchemaRef {
        Arc::new(
            serde_json::from_value(json!({"type": "struct", "fields": [
                {"name": "a", "type": "long", "nullable": true, "metadata": {}},
                {"name": "b", "type": "long", "nullable": true, "metadata": {}},
            ]}))
            .unwrap(),
        )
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
            non_finite_partitions: vec![],
        };
        (file, logical)
    }

    /// A file of `physical()` (`a`, `b`) partitioned by doubles `pa` and `pb`, whose transform
    /// is a StructPatch with `field_patches` and `appended_fields`, raw partition values `raw`, and
    /// `listed` as its `non_finite_partitions`.
    fn partitioned(
        field_patches: serde_json::Value,
        appended: Vec<serde_json::Value>,
        raw: [Option<&str>; 2],
        listed: &[&str],
    ) -> Result<Vec<ExpressionRef>> {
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
        match super::transform(&file, &physical(), &logical, &ColumnMappingModeV1::None)?
            .expr
            .as_ref()
        {
            Expression::StructPatch(p) => Ok(p.appended_fields.clone()),
            _ => unreachable!(),
        }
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

    fn invalid<T: std::fmt::Debug>(result: Result<T>) -> String {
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
            match sources[0].as_ref() {
                Expression::Literal(Scalar::Double(v)) => {
                    assert_eq!(v.to_bits(), expected.to_bits(), "{raw}")
                }
                other => panic!("{raw}: {other:?}"),
            }
            assert_eq!(
                *sources[1],
                Expression::Literal(Scalar::Null(DataType::DOUBLE))
            );
        }
        // Nothing lost, nothing listed: finite literals and genuine nulls pass through.
        let sources = partitioned(
            json!({}),
            vec![lit(json!({"Double": 1.5})), lit(json!({"Null": "double"}))],
            [Some("1.5"), None],
            &[],
        )
        .unwrap();
        assert_eq!(*sources[0], Expression::Literal(Scalar::Double(1.5)));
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
        assert!(matches!(*sources[0], Expression::Literal(Scalar::Double(v)) if v.is_nan()));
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
        let logical: StructType = serde_json::from_value(json!({"type": "struct", "fields": [
            {"name": "a", "type": "long", "nullable": true, "metadata": {}},
            {"name": "b", "type": "long", "nullable": true, "metadata": {}},
            {"name": "pa", "type": "double", "nullable": true, "metadata": {}},
            {"name": "pb", "type": "double", "nullable": true, "metadata": {}},
        ]}))
        .unwrap();
        let file = partition_file(Some(json), [Some("NaN"), None], &["pa"]);
        let compiled =
            super::transform(&file, &physical(), &logical, &ColumnMappingModeV1::None).unwrap();
        let Expression::Struct(sources, None) = compiled.expr.as_ref() else {
            panic!()
        };
        assert!(matches!(*sources[2], Expression::Literal(Scalar::Double(v)) if v.is_nan()));
    }

    fn replaced_columns(file: &FileTaskV1) -> Result<(f64, i64)> {
        use delta_kernel::schema::StructField;
        let logical = StructType::try_new([
            StructField::nullable("pa", DataType::DOUBLE),
            StructField::nullable("b", DataType::LONG),
        ])
        .unwrap();
        use arrow_array::{Float64Array, Int64Array};
        let physical = physical();
        let expr = transform(file, &physical, &logical, &ColumnMappingModeV1::None)?;
        let batch = RecordBatch::try_from_iter([
            ("a", Arc::new(Int64Array::from(vec![1])) as ArrayRef),
            ("b", Arc::new(Int64Array::from(vec![2])) as ArrayRef),
        ])
        .unwrap();
        let batch = read_input(&physical, &batch)?;
        let rows = expr.evaluate(&batch, &logical).unwrap();
        Ok((
            rows.column(0)
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .value(0),
            rows.column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
        ))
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
                invalid(replaced_columns(&file));
                file.non_finite_partitions.push("pa".into());
                let (pa, b) = replaced_columns(&file).unwrap();
                assert!(pa.is_nan());
                assert_eq!(b, 2);
            }
        }
    }

    #[test]
    fn non_finite_provenance_requires_a_transform_before_parsing_raw_values() {
        for transform in [None, Some(serde_json::Value::Null)] {
            let mut file = partition_file(transform, [Some("abc"), None], &["pa"]);
            invalid(replaced_columns(&file));
            file.non_finite_partitions.clear();
            assert_eq!(
                replaced_columns(&file).unwrap_err().kind,
                axon_scan_task::LeafErrorKindV1::Corrupt
            );
            file.partition_values
                .insert("pa".into(), Some("1.5".into()));
            assert_eq!(replaced_columns(&file).unwrap(), (1.5, 2));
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
    fn tasks_without_a_transform_use_the_raw_partition_values() {
        let (mut file, logical) = partitioned_file(json!({"Double": 0.0}), Some("2.5"));
        file.transform = None;
        let expr = transform(&file, &physical(), &logical, &ColumnMappingModeV1::None).unwrap();
        assert_eq!(appended_or_inserted(&expr.expr), Scalar::Double(2.5));
        // Logical `b, p` of physical `a, b`: `a` is dropped, `p` follows `b`.
        let narrow: StructType = serde_json::from_value(json!({"type": "struct", "fields": [
            {"name": "b", "type": "long", "nullable": true, "metadata": {}},
            {"name": "p", "type": "double", "nullable": true, "metadata": {}},
        ]}))
        .unwrap();
        let expr = transform(&file, &physical(), &narrow, &ColumnMappingModeV1::None).unwrap();
        let Expression::StructPatch(patch) = expr.expr.as_ref() else {
            panic!("{expr:?}")
        };
        assert_eq!(expr.projection.as_deref(), Some(&[1][..]));
        assert!(patch.field_patches["b"].keep_input);
        // Legacy logical schemas can reorder the physical inputs.
        let reversed: StructType = serde_json::from_value(json!({"type": "struct", "fields": [
            {"name": "b", "type": "long", "nullable": true, "metadata": {}},
            {"name": "a", "type": "long", "nullable": true, "metadata": {}},
        ]}))
        .unwrap();
        let expr = transform(&file, &physical(), &reversed, &ColumnMappingModeV1::None).unwrap();
        let mut needed = BTreeSet::new();
        read_columns(&expr.expr, &expr.input, &[0], &mut needed);
        assert_eq!(needed, BTreeSet::from(["b".to_string()]));
        file.partition_values.clear();
        let e = transform(&file, &physical(), &logical, &ColumnMappingModeV1::None).unwrap_err();
        assert!(e.message.contains("no physical column"), "{}", e.message);
    }

    /// The partition literal the fallback inserts after the last physical field.
    fn appended_or_inserted(expr: &Expression) -> Scalar {
        let Expression::StructPatch(patch) = expr else {
            panic!("{expr:?}")
        };
        match patch.field_patches["b"].insertions.last().unwrap().as_ref() {
            Expression::Literal(s) => s.clone(),
            other => panic!("{other:?}"),
        }
    }
}
