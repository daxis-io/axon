//! Deterministic Delta fixtures and independent live-row oracles for dist-exec.
mod config;
mod delta;
mod generator;
mod oracle;
mod rows;
mod seeded_create;

pub use config::{Config, Encoding, Mapping, Partition, Preset, Shape, Skew};
pub use generator::{generate, generate_bench_fact};
pub use oracle::{Column, DataFile, Group, Manifest, MANIFEST_NAME};

pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
