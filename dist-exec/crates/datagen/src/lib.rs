//! Deterministic Delta fixtures and independent live-row oracles for dist-exec.
mod config;
mod delta;
mod generator;
mod oracle;
mod rows;

pub use config::{Config, Encoding, Mapping, Partition, Preset, Shape, Skew};
pub use generator::generate;
pub use oracle::{Column, DataFile, Group, Manifest, MANIFEST_NAME};

pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
