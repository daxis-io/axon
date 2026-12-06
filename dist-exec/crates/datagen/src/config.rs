use clap::ValueEnum;
use serde::{Deserialize, Serialize};

use crate::Result;

pub(crate) const MIB: u64 = 1 << 20;
pub(crate) const GIB: u64 = 1 << 30;
pub(crate) const MAX_FILE_BYTES: u64 = 256 * MIB;

#[derive(Clone, Copy, Debug, ValueEnum)]
pub enum Preset {
    #[value(name = "smoke-1g")]
    Smoke1g,
    #[value(name = "q-10g")]
    Q10g,
    #[value(name = "q-100g")]
    Q100g,
    #[value(name = "q-1t")]
    Q1t,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, ValueEnum)]
#[serde(rename_all = "snake_case")]
pub enum Shape {
    Narrow,
    Wide,
    Nested,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, ValueEnum)]
#[serde(rename_all = "snake_case")]
pub enum Mapping {
    None,
    Name,
    Id,
}

impl Mapping {
    pub(crate) fn property(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Name => "name",
            Self::Id => "id",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, ValueEnum)]
#[serde(rename_all = "snake_case")]
pub enum Partition {
    Bucket,
    Region,
}

impl Partition {
    pub(crate) fn column(self) -> &'static str {
        match self {
            Self::Bucket => "bucket",
            Self::Region => "region",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, ValueEnum)]
#[serde(rename_all = "snake_case")]
pub enum Skew {
    Uniform,
    Zipf,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, ValueEnum)]
#[serde(rename_all = "snake_case")]
pub enum Encoding {
    #[default]
    Uncompressed,
    Snappy,
}

fn default_payload_bytes() -> usize {
    256
}

/// The resolved generation knobs. Either rows or target_bytes is required. If both
/// are set, rows is exact and target_bytes helps choose the file count.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Config {
    pub seed: u64,
    pub rows: Option<u64>,
    pub target_bytes: Option<u64>,
    pub files: Option<u64>,
    pub target_file_bytes: u64,
    pub row_group_rows: usize,
    pub shape: Shape,
    #[serde(default)]
    pub encoding: Encoding,
    #[serde(default = "default_payload_bytes")]
    pub payload_bytes: usize,
    pub partition_by: Vec<Partition>,
    pub mapping: Mapping,
    pub delete_percent: u8,
    pub skew: Skew,
    pub null_percent: u8,
    pub float_edges: bool,
    pub remove: bool,
    pub checkpoint: bool,
    /// Required for every destination other than file://.
    #[serde(skip)]
    pub allow_remote: bool,
}

impl Default for Config {
    fn default() -> Self {
        Self::from(Preset::Smoke1g)
    }
}

impl From<Preset> for Config {
    fn from(preset: Preset) -> Self {
        let (target, file, shape, mapping, delete, skew, partition_by) = match preset {
            Preset::Smoke1g => (
                960 * MIB,
                32 * MIB,
                Shape::Narrow,
                Mapping::None,
                1,
                Skew::Uniform,
                vec![],
            ),
            Preset::Q10g => (
                10 * GIB,
                8 * MIB,
                Shape::Wide,
                Mapping::Name,
                0,
                Skew::Uniform,
                vec![Partition::Region],
            ),
            Preset::Q100g => (
                100 * GIB,
                128 * MIB,
                Shape::Nested,
                Mapping::Id,
                20,
                Skew::Zipf,
                vec![Partition::Region],
            ),
            Preset::Q1t => (
                1024 * GIB,
                128 * MIB,
                Shape::Narrow,
                Mapping::Name,
                1,
                Skew::Zipf,
                vec![Partition::Region, Partition::Bucket],
            ),
        };
        Self {
            seed: 42,
            rows: None,
            target_bytes: Some(target),
            files: None,
            target_file_bytes: file,
            row_group_rows: if matches!(preset, Preset::Q10g) {
                2_048
            } else {
                8_192
            },
            encoding: if matches!(preset, Preset::Smoke1g) {
                Encoding::Uncompressed
            } else {
                Encoding::Snappy
            },
            payload_bytes: default_payload_bytes(),
            shape,
            partition_by,
            mapping,
            delete_percent: delete,
            skew,
            null_percent: 5,
            float_edges: true,
            remove: matches!(preset, Preset::Q100g),
            checkpoint: matches!(preset, Preset::Q100g | Preset::Q1t),
            allow_remote: false,
        }
    }
}

impl Config {
    pub(crate) fn validate(&self, local: bool) -> Result<()> {
        if !local && !self.allow_remote {
            return Err("refusing a non-file destination without --allow-remote".into());
        }
        if local && self.target_bytes.is_some_and(|bytes| bytes > GIB) {
            return Err("file:// output is limited to 1 GiB".into());
        }
        if self.rows == Some(0)
            || self.target_bytes == Some(0)
            || self.files == Some(0)
            || (self.rows.is_none() && self.target_bytes.is_none())
        {
            return Err(
                "provide positive --rows and/or --target-bytes, and a positive --files if set"
                    .into(),
            );
        }
        if !(1..=MAX_FILE_BYTES).contains(&self.target_file_bytes)
            || !(1..=65_536).contains(&self.row_group_rows)
            || self.delete_percent > 100
            || self.null_percent > 100
        {
            return Err(
                "file bytes must be 1..=256 MiB, row group rows 1..=65536, and percentages 0..=100"
                    .into(),
            );
        }
        if self.payload_bytes.saturating_mul(self.row_group_rows) > MAX_FILE_BYTES as usize {
            return Err(
                "payload bytes per row group must fit within the 256 MiB file limit".into(),
            );
        }
        if self.partition_by.len() > 1
            && (self.partition_by.len() != 2 || self.partition_by[0] == self.partition_by[1])
        {
            return Err("partition columns must be unique".into());
        }
        Ok(())
    }

    pub(crate) fn layout(
        &self,
        sample_rows: u64,
        sample_bytes: u64,
        local: bool,
    ) -> Result<(u64, u64)> {
        let bytes = self.target_bytes.map(u128::from).unwrap_or_else(|| {
            u128::from(self.rows.unwrap_or_default()) * u128::from(sample_bytes)
                / u128::from(sample_rows)
        });
        let rows = match self.rows {
            Some(rows) => rows,
            None => {
                u64::try_from(bytes * u128::from(sample_rows) / u128::from(sample_bytes))?.max(1)
            }
        };
        let files = match self.files {
            Some(files) => files,
            None => {
                u64::try_from(bytes.div_ceil(u128::from(self.target_file_bytes)))?.clamp(1, rows)
            }
        };
        if rows > u64::from(u32::MAX) || files > rows || files > 100_000 {
            return Err("layout requires at most 2^32-1 rows and 1..=100000 files, each with at least one row".into());
        }
        let estimated = u128::from(rows) * u128::from(sample_bytes) / u128::from(sample_rows);
        if local && self.rows.is_some() && estimated > u128::from(GIB) {
            return Err("estimated file:// output exceeds 1 GiB".into());
        }
        if u128::from(rows.div_ceil(files)) * u128::from(sample_bytes)
            > u128::from(MAX_FILE_BYTES) * u128::from(sample_rows)
        {
            return Err("estimated Parquet file exceeds 256 MiB, increase --files".into());
        }
        Ok((rows, files))
    }
}
