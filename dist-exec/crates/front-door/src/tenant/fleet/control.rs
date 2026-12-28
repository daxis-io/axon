//! In-flight control for authenticated queries. The grant itself carries the
//! cancellation request. There is no additional object or cleanup protocol.
use super::{Change, Failure, Fleet, Record, Tenant, IO_LIMIT, MAX_BYTES};
use crate::run::RunContext;
use axon_dist_harness::RunControl;
use axon_object_commit::CommitStore;
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::{task::JoinHandle, time::timeout};

#[derive(Default)]
pub(crate) struct Monitors {
    // Snapshot these handles before I/O. A later arrival cannot be cancelled
    // based on the absence of its grant in an earlier read.
    active: BTreeMap<String, (String, RunControl)>,
    pub(super) task: Option<JoinHandle<()>>,
}

pub(crate) struct Registration {
    tenant: Arc<Tenant>,
    op: String,
}

impl Drop for Registration {
    fn drop(&mut self) {
        let mut monitors = self
            .tenant
            .monitors
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        monitors.active.remove(&self.op);
        if monitors.active.is_empty() {
            if let Some(task) = monitors.task.take() {
                task.abort();
            }
        }
    }
}

#[derive(Clone)]
pub(crate) struct Check {
    store: Arc<dyn CommitStore>,
    tenant: Arc<Tenant>,
    key: String,
    op: String,
    id: String,
}

async fn load(
    store: &dyn CommitStore,
    tenant: &Tenant,
    key: &str,
) -> Result<Option<Record>, Failure> {
    let Some(raw) = timeout(IO_LIMIT, store.get(key, MAX_BYTES))
        .await
        .map_err(|_| Failure::Unavailable)?
        .map_err(|_| Failure::Unavailable)?
    else {
        return Ok(None);
    };
    let record: Record = serde_json::from_slice(&raw.bytes).map_err(|_| Failure::Unavailable)?;
    if record.revision == 0 {
        return Err(Failure::Unavailable);
    }
    record.available(tenant)?;
    Ok(Some(record))
}

fn check(grant: Option<&super::Grant>, id: &str) -> Result<(), &'static str> {
    match grant.filter(|g| g.execution.as_deref() == Some(id)) {
        Some(g) if g.cancel_requested => Err("cancelled by the client"),
        Some(_) => Ok(()),
        None => Err("tenant grant could not be confirmed"),
    }
}

impl Check {
    // Recheck even short queries that never reach their first polling tick.
    pub(crate) async fn before_publish(&self) -> Result<(), String> {
        let record = load(self.store.as_ref(), &self.tenant, &self.key).await;
        let record = record.ok().flatten();
        let grant = record
            .as_ref()
            .and_then(|r| r.grants.iter().find(|g| g.op == self.op));
        check(grant, &self.id).map_err(str::to_owned)
    }
}

impl Fleet {
    pub(super) fn tenant_key(ctx: &RunContext, tenant: &Tenant) -> String {
        format!(
            "{}_ops/tenants/{}.json",
            ctx.authorized.object_prefix(),
            tenant.policy.id
        )
    }

    pub(crate) async fn lookup(
        ctx: &RunContext,
        tenant: Arc<Tenant>,
        id: &str,
    ) -> Result<Option<Self>, Failure> {
        if !tenant.owns(id) || !crate::api::valid_execution_id(id) {
            return Ok(None);
        }
        let key = Self::tenant_key(ctx, &tenant);
        let Some(record) = load(ctx.output.as_ref(), &tenant, &key).await? else {
            return Ok(None);
        };
        Ok(record
            .grants
            .into_iter()
            .find(|g| g.execution.as_deref() == Some(id))
            .map(|grant| Self {
                key,
                tenant,
                grant,
                recovery: None,
                store: ctx.output.clone(),
                retain: false,
            }))
    }

    pub(crate) fn state(&self) -> &'static str {
        if self.grant.cancel_requested {
            "cancelling"
        } else if self.grant.slots == 0 {
            "planning"
        } else {
            "admitted"
        }
    }

    pub(crate) async fn request_cancel(&self) -> Result<(), Failure> {
        self.update(Change::Cancel, IO_LIMIT).await.map(|_| ())
    }

    pub(crate) fn publication_check(&self) -> Option<Check> {
        Some(Check {
            tenant: self.tenant.clone(),
            store: self.store.clone(),
            key: self.key.clone(),
            op: self.grant.op.clone(),
            id: self.grant.execution.clone()?,
        })
    }

    /// One poller per busy tenant on this coordinator, independent of STOP.
    /// The last actor to leave drops its registration and aborts the poller.
    pub(crate) fn monitor(&self, control: RunControl, interval: Duration) -> Option<Registration> {
        let id = self.grant.execution.clone()?;
        let registration = Registration {
            tenant: self.tenant.clone(),
            op: self.grant.op.clone(),
        };
        let mut monitors = self
            .tenant
            .monitors
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        monitors.active.insert(self.grant.op.clone(), (id, control));
        if monitors.task.is_none() {
            let store = self.store.clone();
            let key = self.key.clone();
            let tenant = self.tenant.clone();
            monitors.task = Some(tokio::spawn(async move {
                loop {
                    tokio::time::sleep(interval.max(Duration::from_millis(50))).await;
                    let active = tenant
                        .monitors
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .active
                        .clone();
                    let record = load(store.as_ref(), &tenant, &key).await.ok().flatten();
                    let grants: BTreeMap<_, _> = record
                        .iter()
                        .flat_map(|r| &r.grants)
                        .map(|g| (g.op.as_str(), g))
                        .collect();
                    for (op, (id, control)) in active {
                        if let Err(reason) = check(grants.get(op.as_str()).copied(), &id) {
                            control.cancel(reason);
                        }
                    }
                }
            }));
        }
        Some(registration)
    }
}
