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
use delta_kernel::engine::arrow_data::ArrowEngineData;
use delta_kernel::engine::arrow_expression::ArrowEvaluationHandler;
use delta_kernel::engine::parquet_read_plan::ParquetFieldMatching;
use delta_kernel::expressions::{
    Expression, ExpressionFieldPatch, ExpressionRef, ExpressionStructPatch, Scalar,
};
use delta_kernel::scan::state::transform_to_logical_with_handler;
use delta_kernel::schema::{
    DataType, MetadataColumnSpec, PrimitiveType, SchemaRef as KernelSchemaRef, StructType,
};

use crate::agg::{AggPlan, Semantics};
use crate::dv::{self, DvPlan};
use crate::error::{LeafError, Result};
use crate::filter::{self, Pred};
use crate::schema::{arrow_field, parse_partition_value, physical_name};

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
    pub transform: ExpressionRef,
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
    /// Field `i` of [`Plan::read`].
    Read(usize),
    /// Not needed by the working columns: all nulls of this (kernel's) Arrow type.
    Null(ArrowType),
}

pub(crate) struct Plan {
    pub mode: ColumnMappingModeV1,
    /// Kernel's strict field matching for the mode: `Id` for id mode, `Name` otherwise.
    pub matching: ParquetFieldMatching,
    pub physical: KernelSchemaRef,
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
    /// Bytes per row the physical batch gains beyond the decoded columns: null columns for the
    /// physical fields not read, and the row index.
    pub(crate) fn unread_row_bytes(&self) -> u64 {
        self.layout
            .iter()
            .filter_map(|(_, slot)| match slot {
                Slot::Null(t) => Some(t),
                Slot::Read(_) => None,
            })
            .map(crate::dictionary::null_row_bytes)
            .sum::<u64>()
            + if self.row_index { 8 } else { 0 }
    }

    /// The full physical batch the transform reads: `read` (fixed up by kernel, aligned to
    /// [`Self::read`]) plus an all-null column for every physical field not read.
    pub(crate) fn physical_batch(&self, read: &RecordBatch) -> Result<RecordBatch> {
        let n = read.num_rows();
        let mut fields = Vec::with_capacity(self.layout.len());
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(self.layout.len());
        for (name, slot) in &self.layout {
            let column = match slot {
                Slot::Read(i) => read.column(*i).clone(),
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
    let physical = parse_schema(&task.physical_schema, "physical_schema")?;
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

    // The physical fields the working columns read: a logical field reads the physical field of
    // its physical name (kernel's physical schema names every field that way); the others
    // (partition columns) are the transform's literals.
    let needed: BTreeSet<String> = work_fields
        .iter()
        .map(|lf| physical_name(lf, &mode))
        .collect();
    let mut read_fields = Vec::new();
    let mut layout = Vec::with_capacity(physical.num_fields());
    let mut row_index = false;
    for pf in physical.fields() {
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
            layout.push((pf.name().clone(), Slot::Read(read_fields.len())));
            read_fields.push(pf.clone());
        } else {
            let t = ArrowType::try_from_kernel(pf.data_type()).map_err(|e| {
                LeafError::unsupported(format!("physical column {}: {e}", pf.name()))
            })?;
            layout.push((pf.name().clone(), Slot::Null(t)));
        }
    }
    let read = Arc::new(
        StructType::try_new(read_fields)
            .map_err(|e| LeafError::invalid(format!("physical_schema: {e}")))?,
    );
    let physical = Arc::new(physical);
    let logical = Arc::new(logical);

    // Locations follow the shared contract (`axon_scan_task::location`); `validate()` above has
    // already applied it to every file and deletion vector, so these cannot fail here.
    let root = TableRoot::parse(&task.table.root_uri)
        .map_err(|e| LeafError::invalid(format!("table root_uri: {e}")))?;
    let mut plan = Plan {
        mode,
        matching,
        physical,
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
        .map(|f| compile_file(&root, task.limits.max_buffered_bytes, f, &plan, &empty))
        .collect::<Result<Vec<_>>>()?;
    Ok(plan)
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
    empty: &RecordBatch,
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
    let transform = Arc::new(transform(file, &plan.physical, &plan.logical, &plan.mode)?);
    // Kernel's evaluator checks the transform against the schemas; on zero rows, before I/O.
    transform_to_logical_with_handler(
        &ArrowEvaluationHandler,
        Box::new(ArrowEngineData::new(empty.clone())),
        &plan.physical,
        &plan.logical,
        Some(transform.clone()),
    )
    .map_err(|e| LeafError::invalid(format!("transform of {}: {e}", file.path)))?;
    Ok(FilePlan {
        location,
        dv,
        literal_row_bytes: literal_row_bytes(&transform, true),
        transform,
    })
}

/// The file's kernel transform (non-finite literals restored) or, for a task without one, the
/// partition-map fallback.
fn transform(
    file: &FileTaskV1,
    physical: &StructType,
    logical: &StructType,
    mode: &ColumnMappingModeV1,
) -> Result<Expression> {
    match &file.transform {
        None | Some(serde_json::Value::Null) => fallback_transform(file, physical, logical, mode),
        Some(json) => {
            let mut json = json.clone();
            // Non-finite literals arrive as `{"Float": null}`; each becomes a marker literal at its
            // own position (see `kernel_json`), restored below from its own column's raw value.
            let non_finite = axon_scan_task::kernel_json::mark_non_finite_floats(&mut json);
            let expr: Expression = axon_scan_task::kernel_json::from_value(&json).map_err(|e| {
                LeafError::invalid(format!("transform is not a kernel expression: {e}"))
            })?;
            // Kernel's scan transforms build the logical struct; any other top-level shape is not
            // a transform this leaf has qualified.
            if !matches!(expr, Expression::StructPatch(_) | Expression::Struct(..)) {
                return Err(LeafError::unsupported(format!("transform {expr}")));
            }
            check_literals(&expr)?;
            // Always: a marker the leaf did not create (one sent in the task) must fail too.
            restore_non_finite_partition_literals(expr, non_finite, file, physical, logical, mode)
        }
    }
}

/// For tasks without a transform: every logical field is the physical column of its physical
/// name, else a partition value parsed from the file's raw partition map (Delta's partition value
/// serialization, kernel's `parse_scalar`).
///
/// It is built in kernel's own transform shape, a top-level `StructPatch`, so kernel's evaluator
/// renames nested fields to the logical schema by position exactly as for kernel's transforms:
/// physical fields are kept in order, a literal is inserted after the physical field before it
/// (or prepended), and physical fields no logical field reads are dropped. Logical columns must
/// therefore read physical columns in physical-schema order, as kernel's physical schema has them.
fn fallback_transform(
    file: &FileTaskV1,
    physical: &StructType,
    logical: &StructType,
    mode: &ColumnMappingModeV1,
) -> Result<Expression> {
    let names: Vec<&String> = physical.fields().map(|f| f.name()).collect();
    let mut patch = ExpressionStructPatch::default();
    let drop = |patch: &mut ExpressionStructPatch, range: std::ops::Range<usize>| {
        for name in &names[range] {
            patch.field_patches.insert(
                (*name).clone(),
                ExpressionFieldPatch {
                    keep_input: false,
                    insertions: Vec::new(),
                    optional: false,
                },
            );
        }
    };
    // The last physical field kept so far.
    let mut last: Option<usize> = None;
    for lf in logical.fields() {
        let name = physical_name(lf, mode);
        if let Some(i) = names.iter().position(|n| **n == name) {
            let next = last.map_or(0, |l| l + 1);
            if i < next {
                return Err(LeafError::invalid(format!(
                    "logical column {} reads physical column {name} out of physical order",
                    lf.name()
                )));
            }
            drop(&mut patch, next..i);
            last = Some(i);
        } else if let Some(raw) = file.partition_values.get(&name) {
            let literal = Arc::new(Expression::literal(parse_partition_value(
                raw.as_deref(),
                lf.data_type(),
            )?));
            match last {
                None => patch.prepended_fields.push(literal),
                Some(l) => patch
                    .field_patches
                    .entry(names[l].clone())
                    .or_insert_with(|| ExpressionFieldPatch {
                        keep_input: true,
                        insertions: Vec::new(),
                        optional: false,
                    })
                    .insertions
                    .push(literal),
            }
        } else {
            return Err(LeafError::invalid(format!(
                "logical column {} has no physical column or partition value",
                lf.name()
            )));
        }
    }
    drop(&mut patch, last.map_or(0, |l| l + 1)..names.len());
    Ok(Expression::StructPatch(patch))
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
/// so each marker must be one of the transform's top-level outputs, in the position of a float or
/// double logical column of the marker's type, and that column's **own** raw value must parse as
/// NaN or ±infinity; the marker then becomes that value. Anything else (a marker nested in another
/// expression, another type, a finite or null raw value, a marker the leaf did not create) is
/// `InvalidTask`. Genuine null literals are never touched.
///
/// The output position of a top-level `StructPatch` entry is where kernel's evaluator emits it:
/// prepended fields, then each physical field in order (the field itself unless its patch drops
/// it, then the patch's insertions), then appended fields. A top-level `Struct` emits its fields
/// in order. This walk only locates markers; kernel evaluates the transform.
fn restore_non_finite_partition_literals(
    expr: Expression,
    count: usize,
    file: &FileTaskV1,
    physical: &StructType,
    logical: &StructType,
    mode: &ColumnMappingModeV1,
) -> Result<Expression> {
    let mut resolved = 0;
    let mut restore = |e: &ExpressionRef, position: usize| -> Result<ExpressionRef> {
        let Expression::Literal(scalar) = e.as_ref() else {
            return Ok(e.clone());
        };
        let Some(marker_type) = non_finite_marker(scalar) else {
            return Ok(e.clone());
        };
        let lf = logical.field_at_index(position).ok_or_else(|| {
            LeafError::invalid(format!(
                "transform carries a non-finite literal at output {position}, past the logical \
                 schema"
            ))
        })?;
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
        resolved += 1;
        Ok(Arc::new(Expression::Literal(parsed)))
    };
    let expr = match expr {
        Expression::StructPatch(mut patch) if patch.input_path.is_none() => {
            let mut position = 0;
            let mut each = |list: &mut Vec<ExpressionRef>, position: &mut usize| -> Result<()> {
                for e in list.iter_mut() {
                    *e = restore(e, *position)?;
                    *position += 1;
                }
                Ok(())
            };
            each(&mut patch.prepended_fields, &mut position)?;
            for pf in physical.fields() {
                match patch.field_patches.get_mut(pf.name().as_str()) {
                    None => position += 1,
                    Some(fp) => {
                        if fp.keep_input {
                            position += 1;
                        }
                        each(&mut fp.insertions, &mut position)?;
                    }
                }
            }
            each(&mut patch.appended_fields, &mut position)?;
            Expression::StructPatch(patch)
        }
        Expression::Struct(fields, None) => Expression::Struct(
            fields
                .iter()
                .enumerate()
                .map(|(i, e)| restore(e, i))
                .collect::<Result<_>>()?,
            None,
        ),
        other => other,
    };
    if resolved != count {
        return Err(LeafError::invalid(format!(
            "transform carries {resolved} non-finite markers at top-level partition positions, \
             {count} non-finite literals"
        )));
    }
    Ok(expr)
}

/// Checks every literal of a transform's struct shapes ([`crate::schema::check_literal`]).
fn check_literals(e: &Expression) -> Result<()> {
    match e {
        Expression::Literal(s) => crate::schema::check_literal(s),
        Expression::Struct(fields, _) => fields.iter().try_for_each(|f| check_literals(f)),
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
            .try_for_each(|f| check_literals(f)),
        _ => Ok(()),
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
    use serde_json::json;

    fn physical() -> StructType {
        serde_json::from_value(json!({"type": "struct", "fields": [
            {"name": "a", "type": "long", "nullable": true, "metadata": {}},
            {"name": "b", "type": "long", "nullable": true, "metadata": {}},
        ]}))
        .unwrap()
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

    /// The literal at the transform's last appended position.
    fn appended(expr: &Expression) -> Scalar {
        let Expression::StructPatch(patch) = expr else {
            panic!("{expr:?}")
        };
        match patch.appended_fields.last().map(|e| e.as_ref()) {
            Some(Expression::Literal(s)) => s.clone(),
            other => panic!("{other:?}"),
        }
    }

    fn partition_literal(literal: serde_json::Value, raw: Option<&str>) -> Result<Scalar> {
        let (file, logical) = partitioned_file(literal, raw);
        transform(&file, &physical(), &logical, &ColumnMappingModeV1::None).map(|e| appended(&e))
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
                Scalar::Double(v) => assert_eq!(v.to_bits(), expected.to_bits(), "{raw}"),
                other => panic!("{raw}: {other:?}"),
            }
        }
        // A genuine null partition stays null; a finite literal is untouched.
        assert_eq!(
            partition_literal(json!({"Null": "double"}), None).unwrap(),
            Scalar::Null(DataType::DOUBLE)
        );
        assert_eq!(
            partition_literal(json!({"Double": 1.5}), Some("1.5")).unwrap(),
            Scalar::Double(1.5)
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
    ) -> Result<(Scalar, Scalar)> {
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
        let expr = transform(&file, &physical(), &logical, &ColumnMappingModeV1::None)?;
        let Expression::StructPatch(patch) = &expr else {
            panic!("{expr:?}")
        };
        let lit = |i: usize| match patch.appended_fields[i].as_ref() {
            Expression::Literal(s) => s.clone(),
            other => panic!("{other:?}"),
        };
        Ok((lit(0), lit(1)))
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
        let (pa, pb) = two_partitions(
            [json!({"Double": null}), json!({"Null": "double"})],
            [Some("NaN"), None],
        )
        .unwrap();
        assert!(matches!(pa, Scalar::Double(v) if v.is_nan()));
        assert_eq!(pb, Scalar::Null(DataType::DOUBLE));

        // A marker sent in the task (not created by the leaf), or on a non-partition column.
        let marker = json!({"Null": {"type": "struct", "fields": [{
            "name": axon_scan_task::kernel_json::NON_FINITE_MARKER,
            "type": "double", "nullable": true, "metadata": {}}]}});
        let e =
            two_partitions([marker, json!({"Null": "double"})], [Some("NaN"), None]).unwrap_err();
        assert_eq!(e.kind, axon_scan_task::LeafErrorKindV1::InvalidTask);
        let (mut file, logical) = partitioned_file(json!({"Double": null}), Some("NaN"));
        file.partition_values.clear();
        let e = transform(&file, &physical(), &logical, &ColumnMappingModeV1::None).unwrap_err();
        assert_eq!(e.kind, axon_scan_task::LeafErrorKindV1::InvalidTask);
    }

    /// Markers are located where kernel's evaluator emits them: after a kept field's own
    /// position, in the position of a dropped field, and nowhere nested.
    #[test]
    fn markers_are_located_at_kernels_output_positions() {
        let logical: StructType = serde_json::from_value(json!({"type": "struct", "fields": [
            {"name": "a", "type": "long", "nullable": true, "metadata": {}},
            {"name": "p", "type": "double", "nullable": true, "metadata": {}},
            {"name": "b", "type": "long", "nullable": true, "metadata": {}},
        ]}))
        .unwrap();
        let (mut file, _) = partitioned_file(json!({"Double": 0.0}), Some("NaN"));
        file.transform = Some(json!({"StructPatch": {
            "input_path": null,
            "field_patches": {"a": {"keep_input": true, "insertions": [{"Literal": {"Double": null}}],
                "optional": false}},
            "prepended_fields": [],
            "appended_fields": [],
        }}));
        let expr = transform(&file, &physical(), &logical, &ColumnMappingModeV1::None).unwrap();
        let Expression::StructPatch(patch) = &expr else {
            panic!()
        };
        assert!(matches!(
            patch.field_patches["a"].insertions[0].as_ref(),
            Expression::Literal(Scalar::Double(v)) if v.is_nan()
        ));
        // The same literal nested in a struct is refused.
        file.transform = Some(json!({"Struct": [[{"Column": {"path": ["a"]}},
            {"Struct": [[{"Literal": {"Double": null}}], null]}, {"Column": {"path": ["b"]}}],
            null]}));
        let e = transform(&file, &physical(), &logical, &ColumnMappingModeV1::None).unwrap_err();
        assert_eq!(e.kind, axon_scan_task::LeafErrorKindV1::InvalidTask);
    }

    #[test]
    fn tasks_without_a_transform_use_the_raw_partition_values() {
        let (mut file, logical) = partitioned_file(json!({"Double": 0.0}), Some("2.5"));
        file.transform = None;
        let expr = transform(&file, &physical(), &logical, &ColumnMappingModeV1::None).unwrap();
        assert_eq!(appended_or_inserted(&expr), Scalar::Double(2.5));
        // Logical `b, p` of physical `a, b`: `a` is dropped, `p` follows `b`.
        let narrow: StructType = serde_json::from_value(json!({"type": "struct", "fields": [
            {"name": "b", "type": "long", "nullable": true, "metadata": {}},
            {"name": "p", "type": "double", "nullable": true, "metadata": {}},
        ]}))
        .unwrap();
        let expr = transform(&file, &physical(), &narrow, &ColumnMappingModeV1::None).unwrap();
        let Expression::StructPatch(patch) = &expr else {
            panic!("{expr:?}")
        };
        assert!(!patch.field_patches["a"].keep_input);
        assert!(patch.field_patches["b"].keep_input);
        // Out of physical order, or with no source, the task is invalid.
        let reversed: StructType = serde_json::from_value(json!({"type": "struct", "fields": [
            {"name": "b", "type": "long", "nullable": true, "metadata": {}},
            {"name": "a", "type": "long", "nullable": true, "metadata": {}},
        ]}))
        .unwrap();
        let e = transform(&file, &physical(), &reversed, &ColumnMappingModeV1::None).unwrap_err();
        assert!(e.message.contains("out of physical order"), "{}", e.message);
        file.partition_values.clear();
        let e = transform(&file, &physical(), &logical, &ColumnMappingModeV1::None).unwrap_err();
        assert!(e.message.contains("no physical column"), "{}", e.message);
    }

    /// The partition literal the fallback inserts after the last physical field.
    fn appended_or_inserted(expr: &Expression) -> Scalar {
        let Expression::StructPatch(patch) = expr else {
            panic!("{expr:?}")
        };
        match patch.field_patches["b"].insertions[0].as_ref() {
            Expression::Literal(s) => s.clone(),
            other => panic!("{other:?}"),
        }
    }
}
