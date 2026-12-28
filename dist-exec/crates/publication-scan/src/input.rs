//! Closed v1 wire contract for a host-approved publication. Neither member can select
//! a path, schema, projection, table version, query or reader independently.
use arrow_schema::DataType;
use axon_object_commit::checksum::sha256_hex;
use axon_scan_leaf::Bytes;
use base64::{engine::general_purpose::STANDARD, Engine};
use parquet::{arrow::arrow_reader::ParquetRecordBatchReaderBuilder, basic::Type};
use serde::{Deserialize, Serialize};

use crate::{canonical, Refusal};

pub const MAX_FILE: usize = 1 << 20;
pub const MAX_WIRE: usize = 2 * (MAX_FILE.div_ceil(3) * 4) + 16 * 1024;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub invocation: String,
    pub deadline_ms: u64,
    pub scope: String,
    pub branch: String,
    pub publication_sha256: String,
    pub publication: Publication,
    objects: Pair<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Pair<T> {
    pub orders: T,
    pub refunds: T,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Publication {
    version: u8,
    scope: String,
    branch: String,
    cut_sha256: String,
    pub expires_ms: u64,
    tables: Pair<Member>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Member {
    table_id: String,
    name: String,
    schema: String,
    rows: u64,
    bytes: usize,
    sha256: String,
    cut_sha256: String,
}

pub struct Input {
    pub name: &'static str,
    pub rows: u64,
    pub data: Bytes,
}

pub fn digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

impl Request {
    pub fn parse(raw: &[u8], approved_sha256: &str) -> Result<Self, Refusal> {
        if raw.len() > MAX_WIRE {
            return Err(Refusal::Limit);
        }
        if !digest(approved_sha256) || sha256_hex(raw) != approved_sha256 {
            return Err(Refusal::Integrity);
        }
        let request: Self = serde_json::from_slice(raw).map_err(|_| Refusal::Invalid)?;
        if canonical(&request)? != raw {
            return Err(Refusal::Invalid);
        }
        let p = &request.publication;
        if p.version != 1
            || !digest(&request.invocation)
            || !digest(&p.scope)
            || !digest(&p.branch)
            || !digest(&p.cut_sha256)
            || request.scope != p.scope
            || request.branch != p.branch
            || request.publication_sha256 != sha256_hex(&canonical(p)?)
        {
            return Err(Refusal::Integrity);
        }
        Ok(request)
    }

    pub fn inputs(&self) -> Result<Pair<Input>, Refusal> {
        let p = &self.publication;
        Ok(Pair {
            orders: p.input("orders", &p.tables.orders, &self.objects.orders)?,
            refunds: p.input("refunds", &p.tables.refunds, &self.objects.refunds)?,
        })
    }
}

impl Publication {
    fn input(&self, name: &'static str, member: &Member, encoded: &str) -> Result<Input, Refusal> {
        let id = canonical(&[self.scope.as_str(), self.branch.as_str(), name])?;
        if member.name != name
            || member.table_id != sha256_hex(&id)
            || member.cut_sha256 != self.cut_sha256
            || member.schema != "amount_cents:int64:required:v1"
        {
            return Err(Refusal::Integrity);
        }
        if !(1..=4096).contains(&member.rows)
            || !(1..=MAX_FILE).contains(&member.bytes)
            || encoded.len() != member.bytes.div_ceil(3) * 4
        {
            return Err(Refusal::Limit);
        }
        let data = Bytes::from(STANDARD.decode(encoded).map_err(|_| Refusal::Invalid)?);
        if data.len() != member.bytes || sha256_hex(&data) != member.sha256 {
            return Err(Refusal::Integrity);
        }
        check_footer(&data, member.rows as i64)?;
        Ok(Input {
            name,
            rows: member.rows,
            data,
        })
    }
}

// Check the physical column and the Arrow interpretation before either scan. A matching
// manifest for a nullable field, a second group or an incompatible type cannot redefine v1.
fn check_footer(data: &Bytes, rows: i64) -> Result<(), Refusal> {
    let reader =
        ParquetRecordBatchReaderBuilder::try_new(data.clone()).map_err(|_| Refusal::Parquet)?;
    let [field] = reader.schema().fields().as_ref() else {
        return Err(Refusal::Parquet);
    };
    let [group] = reader.metadata().row_groups() else {
        return Err(Refusal::Parquet);
    };
    let [column] = group.columns() else {
        return Err(Refusal::Parquet);
    };
    let physical = column.column_descr();
    if field.name() != "amount_cents"
        || field.data_type() != &DataType::Int64
        || field.is_nullable()
        || physical.path().parts() != ["amount_cents"]
        || column.file_path().is_some()
        || physical.physical_type() != Type::INT64
        || physical.max_def_level() != 0
        || physical.max_rep_level() != 0
        || reader.metadata().file_metadata().num_rows() != rows
        || group.num_rows() != rows
        || column.num_values() != rows
        || !(1..=4_194_304).contains(&column.uncompressed_size())
        || !(1..=data.len() as i64).contains(&column.compressed_size())
    {
        return Err(Refusal::Parquet);
    }
    Ok(())
}
