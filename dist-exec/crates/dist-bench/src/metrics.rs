//! Object-operation and busy-time counters sampled from every component's authenticated
//! `GET /v1/metrics` (local target): the front door (its planning and commit records), each scan
//! Worker (its isolate's R2 operations) and each native executor (table reads, output
//! operations, busy milliseconds). A run's usage is the difference of two samples.
use serde::Serialize;

use crate::fixtures::Error;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    FrontDoor,
    Worker,
    Native,
}

#[derive(Debug, Clone)]
pub struct Source {
    pub label: String,
    pub kind: Kind,
    /// The component's base URL (`/v1/metrics` is appended).
    pub url: String,
}

impl Source {
    /// `label=kind=url`, kind one of `front-door`, `worker`, `native`.
    pub fn parse(spec: &str) -> Result<Self, String> {
        let mut parts = spec.splitn(3, '=');
        let (Some(label), Some(kind), Some(url)) = (parts.next(), parts.next(), parts.next())
        else {
            return Err(format!("metrics source {spec:?} is not label=kind=url"));
        };
        let kind = match kind {
            "front-door" => Kind::FrontDoor,
            "worker" => Kind::Worker,
            "native" => Kind::Native,
            other => return Err(format!("unknown metrics source kind {other:?}")),
        };
        Ok(Source {
            label: label.into(),
            kind,
            url: url.trim_end_matches('/').into(),
        })
    }
}

/// Counters of one component (or a sum).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct Sample {
    pub get: u64,
    pub put: u64,
    pub list: u64,
    pub delete: u64,
    /// Table bytes read (scan input).
    pub table_bytes_read: u64,
    /// Output-store bytes read (exchange, run and manifest reads).
    pub output_bytes_read: u64,
    pub bytes_written: u64,
    /// Bytes of writes whose outcome is unknown (possibly stored; priced as stored).
    pub bytes_ambiguous: u64,
    pub busy_ms: u64,
}

impl Sample {
    pub fn since(&self, before: &Sample) -> Option<Sample> {
        Some(Sample {
            get: self.get.checked_sub(before.get)?,
            put: self.put.checked_sub(before.put)?,
            list: self.list.checked_sub(before.list)?,
            delete: self.delete.checked_sub(before.delete)?,
            table_bytes_read: self.table_bytes_read.checked_sub(before.table_bytes_read)?,
            output_bytes_read: self
                .output_bytes_read
                .checked_sub(before.output_bytes_read)?,
            bytes_written: self.bytes_written.checked_sub(before.bytes_written)?,
            bytes_ambiguous: self.bytes_ambiguous.checked_sub(before.bytes_ambiguous)?,
            busy_ms: self.busy_ms.checked_sub(before.busy_ms)?,
        })
    }

    pub fn plus(&self, other: &Sample) -> Sample {
        Sample {
            get: self.get + other.get,
            put: self.put + other.put,
            list: self.list + other.list,
            delete: self.delete + other.delete,
            table_bytes_read: self.table_bytes_read + other.table_bytes_read,
            output_bytes_read: self.output_bytes_read + other.output_bytes_read,
            bytes_written: self.bytes_written + other.bytes_written,
            bytes_ambiguous: self.bytes_ambiguous + other.bytes_ambiguous,
            busy_ms: self.busy_ms + other.busy_ms,
        }
    }

    /// Give the first remainder queries one extra unit of each indivisible counter.
    pub fn share(&self, n: u64, index: u64) -> Sample {
        let split = |v: u64| v / n + u64::from(index < v % n);
        Sample {
            get: split(self.get),
            put: split(self.put),
            list: split(self.list),
            delete: split(self.delete),
            table_bytes_read: split(self.table_bytes_read),
            output_bytes_read: split(self.output_bytes_read),
            bytes_written: split(self.bytes_written),
            bytes_ambiguous: split(self.bytes_ambiguous),
            busy_ms: split(self.busy_ms),
        }
    }
}

fn u(v: &serde_json::Value, path: &[&str]) -> Result<u64, Error> {
    let mut v = v;
    for p in path {
        v = &v[*p];
    }
    v.as_u64()
        .ok_or_else(|| format!("missing or invalid metric {}", path.join(".")).into())
}

/// Normalizes one component's `/v1/metrics` document.
pub fn normalize(kind: Kind, m: &serde_json::Value) -> Result<Sample, Error> {
    Ok(match kind {
        Kind::FrontDoor => Sample {
            get: u(m, &["table_ops", "get"])? + u(m, &["output_ops", "get"])?,
            put: u(m, &["table_ops", "put"])? + u(m, &["output_ops", "put"])?,
            list: u(m, &["table_ops", "list"])? + u(m, &["output_ops", "list"])?,
            delete: u(m, &["table_ops", "delete"])? + u(m, &["output_ops", "delete"])?,
            table_bytes_read: u(m, &["table_ops", "bytes_read"])?,
            output_bytes_read: u(m, &["output_ops", "bytes_read"])?,
            bytes_written: u(m, &["output_ops", "bytes_written"])?,
            bytes_ambiguous: u(m, &["output_ops", "bytes_ambiguous"])?,
            busy_ms: 0,
        },
        Kind::Worker => Sample {
            get: u(m, &["table_get"])? + u(m, &["output_get"])?,
            put: u(m, &["output_put"])?,
            list: u(m, &["output_list"])?,
            delete: u(m, &["output_delete"])?,
            table_bytes_read: u(m, &["table_bytes_read"])?,
            output_bytes_read: u(m, &["output_bytes_read"])?,
            bytes_written: u(m, &["output_bytes_written"])?,
            bytes_ambiguous: u(m, &["output_bytes_ambiguous"])?,
            busy_ms: 0,
        },
        Kind::Native => Sample {
            get: u(m, &["table", "get"])? + u(m, &["output", "get"])?,
            put: u(m, &["output", "put"])?,
            list: u(m, &["output", "list"])?,
            delete: u(m, &["output", "delete"])?,
            table_bytes_read: u(m, &["table", "bytes_read"])?,
            output_bytes_read: u(m, &["output", "bytes_read"])?,
            bytes_written: u(m, &["output", "bytes_written"])?,
            bytes_ambiguous: u(m, &["output", "bytes_ambiguous"])?,
            busy_ms: u(m, &["busy_ms"])?,
        },
    })
}

/// Samples of every source, by kind.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct Snapshot {
    pub front_door: Sample,
    pub workers: Sample,
    pub native: Sample,
}

impl Snapshot {
    /// Difference each source separately so another component cannot hide a counter reset.
    pub fn delta(sources: &[Source], before: &[Sample], after: &[Sample]) -> Result<Self, Error> {
        if sources.is_empty() || before.len() != sources.len() || after.len() != sources.len() {
            return Err("incomplete metrics samples".into());
        }
        let mut delta = Self::default();
        for ((source, before), after) in sources.iter().zip(before).zip(after) {
            let sample = after
                .since(before)
                .ok_or_else(|| format!("{}: metrics counters reset", source.label))?;
            let group = match source.kind {
                Kind::FrontDoor => &mut delta.front_door,
                Kind::Worker => &mut delta.workers,
                Kind::Native => &mut delta.native,
            };
            *group = group.plus(&sample);
        }
        Ok(delta)
    }

    pub fn total(&self) -> Sample {
        self.front_door.plus(&self.workers).plus(&self.native)
    }

    pub fn share(&self, n: u64, index: u64) -> Snapshot {
        Snapshot {
            front_door: self.front_door.share(n, index),
            workers: self.workers.share(n, index),
            native: self.native.share(n, index),
        }
    }
}

#[derive(Debug, Serialize)]
pub struct Observation {
    #[serde(skip)]
    usage: Result<Sample, String>,
    admission: serde_json::Value,
}

fn admission(kind: Kind, doc: &serde_json::Value) -> serde_json::Value {
    let fields: &[&str] = match kind {
        Kind::FrontDoor => &[
            "admitted",
            "admitted_after_queueing",
            "refused_busy",
            "running",
            "queued",
            "max_running",
            "max_queued",
            "submitted",
            "published",
            "started",
        ],
        Kind::Native => &["admitted", "admitted_after_queueing", "refused_busy"],
        Kind::Worker => &[],
    };
    let counters: serde_json::Map<_, _> = fields
        .iter()
        .filter_map(|key| doc[*key].as_u64().map(|v| (key.to_string(), v.into())))
        .collect();
    if counters.is_empty() {
        serde_json::Value::Null
    } else {
        counters.into()
    }
}

pub fn usage_delta(
    sources: &[Source],
    before: &[Observation],
    after: &[Observation],
) -> Result<Snapshot, Error> {
    let counters = |sample: &[Observation]| {
        sample
            .iter()
            .map(|v| v.usage.clone())
            .collect::<Result<Vec<_>, _>>()
    };
    Snapshot::delta(sources, &counters(before)?, &counters(after)?)
}

pub fn admission_evidence(
    sources: &[Source],
    before: Option<&[Observation]>,
    after: Option<&[Observation]>,
) -> serde_json::Value {
    let samples: Vec<_> = sources
        .iter()
        .enumerate()
        .map(|(i, src)| {
            let observation = |sample: Option<&[Observation]>| {
                sample
                    .and_then(|s| s.get(i))
                    .map(|x| x.admission.clone())
                    .unwrap_or_default()
            };
            let before = observation(before);
            let after = observation(after);
            let deltas: serde_json::Map<_, _> =
                ["admitted", "admitted_after_queueing", "refused_busy"]
                    .into_iter()
                    .filter_map(|k| {
                        Some((
                            k.to_owned(),
                            after[k].as_u64()?.checked_sub(before[k].as_u64()?)?.into(),
                        ))
                    })
                    .collect();
            serde_json::json!({"component": src.label, "kind": src.kind, "before": before,
            "after": after, "counter_deltas": deltas})
        })
        .collect();
    serde_json::json!(samples)
}

/// Samples every source now.
pub async fn snapshot(
    client: &reqwest::Client,
    sources: &[Source],
    coordinator_secret: &str,
    leaf_secret: &str,
) -> Result<Vec<Observation>, Error> {
    if sources.is_empty() {
        return Err("no metrics sources configured".into());
    }
    let mut out = Vec::with_capacity(sources.len());
    for source in sources {
        let (header, secret) = match source.kind {
            Kind::FrontDoor => ("x-axon-coordinator-secret", coordinator_secret),
            _ => ("x-leaf-shared-secret", leaf_secret),
        };
        let doc = async {
            let response = client
                .get(format!("{}/v1/metrics", source.url))
                .header(header, secret)
                .timeout(std::time::Duration::from_secs(10))
                .send()
                .await?;
            if !response.status().is_success() {
                return Err(format!(
                    "{}: /v1/metrics answered {}",
                    source.label,
                    response.status()
                )
                .into());
            }
            Ok::<serde_json::Value, Error>(response.json().await?)
        }
        .await;
        out.push(match doc {
            Ok(doc) => Observation {
                usage: normalize(source.kind, &doc).map_err(|e| e.to_string()),
                admission: admission(source.kind, &doc),
            },
            Err(e) => Observation {
                usage: Err(e.to_string()),
                admission: serde_json::Value::Null,
            },
        });
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_component_normalizes_to_the_same_counters() {
        let native = serde_json::json!({"busy_ms": 7,
            "table": {"get": 3, "put": 0, "list": 0, "delete": 0, "bytes_read": 300, "bytes_written": 0},
            "output": {"get": 2, "put": 5, "list": 1, "delete": 0, "bytes_read": 20, "bytes_written": 500, "bytes_ambiguous": 0}});
        let s = normalize(Kind::Native, &native).unwrap();
        assert_eq!((s.get, s.put, s.list, s.busy_ms), (5, 5, 1, 7));
        assert_eq!(
            (s.table_bytes_read, s.output_bytes_read, s.bytes_written),
            (300, 20, 500)
        );
        let worker = serde_json::json!({"table_get": 4, "table_bytes_read": 40, "output_get": 1,
            "output_put": 3, "output_list": 0, "output_delete": 0, "output_bytes_read": 9,
            "output_bytes_written": 90, "output_bytes_ambiguous": 0});
        let w = normalize(Kind::Worker, &worker).unwrap();
        assert_eq!((w.get, w.put, w.bytes_written), (5, 3, 90));
        let door = serde_json::json!({"table_ops": {"get": 6, "put": 0, "list": 0, "delete": 0, "bytes_read": 60},
            "output_ops": {"get": 2, "put": 9, "list": 0, "delete": 0, "bytes_read": 0, "bytes_written": 99, "bytes_ambiguous": 0}});
        let d = normalize(Kind::FrontDoor, &door).unwrap();
        assert_eq!((d.get, d.put, d.table_bytes_read), (8, 9, 60));
        assert_eq!(s.plus(&w).since(&w), Some(s));
        assert!(s.since(&s.plus(&w)).is_none());
        assert!(normalize(Kind::Native, &serde_json::json!({})).is_err());
        let combined = (0..8).fold(Sample::default(), |sum, i| sum.plus(&s.share(8, i)));
        assert_eq!(combined, s);
        assert!(Source::parse("leaf-0=worker=http://127.0.0.1:1/leaf-0").is_ok());
        assert!(Source::parse("x=gpu=http://h").is_err());
        assert!(Source::parse("x").is_err());
    }
}
