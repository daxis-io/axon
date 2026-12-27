use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};

use ballista_core::serde::protobuf::{scheduler_grpc_server::SchedulerGrpc, *};
use ballista_scheduler::scheduler_server::SchedulerServer;
use datafusion::prelude::SessionConfig;
use tonic::{Request, Response, Status};

use crate::{ReadOnlyLogicalPlan, RejectClientPhysicalPlan};

pub(super) type Scheduler = SchedulerServer<ReadOnlyLogicalPlan, RejectClientPhysicalPlan>;

pub(super) const SUBMITTER_HEADER: &str = "x-axon-submitter";

pub(super) struct HostRpc {
    scheduler: Scheduler,
    session: String,
    submitter: String,
    submitted: AtomicBool,
    fixed_settings: HashMap<String, Option<String>>,
    executor: SocketAddr,
    flight: SocketAddr,
}

enum Refusal {
    Setting,
    Submitter,
    Session,
    AlreadySubmitted,
}

impl From<Refusal> for Status {
    fn from(value: Refusal) -> Self {
        match value {
            Refusal::Setting => Self::invalid_argument("host session setting is not allowed"),
            Refusal::Submitter => Self::permission_denied("trusted submitter required"),
            Refusal::Session => Self::permission_denied("host session is fixed"),
            Refusal::AlreadySubmitted => Self::failed_precondition("host accepts one query"),
        }
    }
}

impl HostRpc {
    pub(super) fn new(
        scheduler: Scheduler,
        session: String,
        submitter: String,
        config: &SessionConfig,
        executor: SocketAddr,
        flight: SocketAddr,
    ) -> Self {
        Self {
            scheduler,
            session,
            submitter,
            submitted: AtomicBool::new(false),
            fixed_settings: config
                .options()
                .entries()
                .into_iter()
                .map(|entry| (entry.key, entry.value))
                .collect(),
            executor,
            flight,
        }
    }

    fn matches_executor(&self, metadata: Option<&ExecutorRegistration>) -> bool {
        metadata.is_some_and(|metadata| {
            metadata.id == super::EXECUTOR_ID
                && metadata.host.as_deref() == Some("127.0.0.1")
                && metadata.grpc_port == u32::from(self.executor.port())
                && metadata.port == u32::from(self.flight.port())
                && metadata.os_info.is_some()
                && metadata.specification.is_some()
        })
    }

    fn validate_settings(&self, settings: &[KeyValuePair]) -> Result<(), Refusal> {
        let mut seen = HashSet::new();
        for entry in settings {
            // The stock client echoes its full config. Accept only exact
            // echoes of the pinned settings and discard them before applying.
            if self.fixed_settings.get(&entry.key) != Some(&entry.value) || !seen.insert(&entry.key)
            {
                return Err(Refusal::Setting);
            }
        }
        Ok(())
    }

    fn authenticate<T>(&self, request: &mut Request<T>) -> Result<(), Refusal> {
        if request
            .metadata_mut()
            .remove(SUBMITTER_HEADER)
            .is_some_and(|token| token.as_bytes() == self.submitter.as_bytes())
        {
            Ok(())
        } else {
            Err(Refusal::Submitter)
        }
    }

    fn authorize_session<T>(&self, request: &mut Request<T>, id: &str) -> Result<(), Refusal> {
        self.authenticate(request)?;
        if id == self.session {
            Ok(())
        } else {
            Err(Refusal::Session)
        }
    }

    fn submit(&self, request: &mut Request<ExecuteQueryParams>) -> Result<(), Refusal> {
        self.validate_settings(&request.get_ref().settings)?;
        let id = request.get_ref().session_id.clone();
        self.authorize_session(request, &id)?;
        if self.submitted.swap(true, Ordering::AcqRel) {
            return Err(Refusal::AlreadySubmitted);
        }
        request.get_mut().settings.clear();
        Ok(())
    }
}

macro_rules! host_rpc {
    ($($method:ident: $input:ty => $output:ty),* $(,)?) => {
        #[tonic::async_trait]
        impl SchedulerGrpc for HostRpc {
            type ExecuteQueryPushStream = <Scheduler as SchedulerGrpc>::ExecuteQueryPushStream;

            async fn create_update_session(
                &self,
                mut request: Request<CreateUpdateSessionParams>,
            ) -> Result<Response<CreateUpdateSessionResult>, Status> {
                self.validate_settings(&request.get_ref().settings)?;
                let id = request.get_ref().session_id.clone();
                self.authorize_session(&mut request, &id)?;
                request.get_mut().settings.clear();
                self.scheduler.create_update_session(request).await
            }

            async fn execute_query_push(
                &self,
                mut request: Request<ExecuteQueryParams>,
            ) -> Result<Response<Self::ExecuteQueryPushStream>, Status> {
                self.submit(&mut request)?;
                self.scheduler.execute_query_push(request).await
            }

            async fn execute_query(
                &self,
                mut request: Request<ExecuteQueryParams>,
            ) -> Result<Response<ExecuteQueryResult>, Status> {
                self.submit(&mut request)?;
                self.scheduler.execute_query(request).await
            }

            async fn register_executor(
                &self,
                request: Request<RegisterExecutorParams>,
            ) -> Result<Response<RegisterExecutorResult>, Status> {
                if !self.matches_executor(request.get_ref().metadata.as_ref()) {
                    return Err(Status::permission_denied("host executor is fixed"));
                }
                self.scheduler.register_executor(request).await
            }

            async fn poll_work(
                &self,
                _: Request<PollWorkParams>,
            ) -> Result<Response<PollWorkResult>, Status> {
                Err(Status::permission_denied("host uses push scheduling"))
            }

            async fn update_task_status(
                &self,
                request: Request<UpdateTaskStatusParams>,
            ) -> Result<Response<UpdateTaskStatusResult>, Status> {
                if request.get_ref().executor_id != super::EXECUTOR_ID {
                    return Err(Status::permission_denied("host executor is fixed"));
                }
                self.scheduler.update_task_status(request).await
            }

            async fn heart_beat_from_executor(
                &self,
                request: Request<HeartBeatParams>,
            ) -> Result<Response<HeartBeatResult>, Status> {
                if request.get_ref().executor_id != super::EXECUTOR_ID
                    || !self.matches_executor(request.get_ref().metadata.as_ref())
                {
                    return Err(Status::permission_denied("host executor is fixed"));
                }
                self.scheduler.heart_beat_from_executor(request).await
            }

            $(
                async fn $method(
                    &self,
                    mut request: Request<$input>,
                ) -> Result<Response<$output>, Status> {
                    self.authenticate(&mut request)?;
                    SchedulerGrpc::$method(&self.scheduler, request).await
                }
            )*
        }
    };
}

host_rpc!(
    remove_session: RemoveSessionParams => RemoveSessionResult,
    get_job_status: GetJobStatusParams => GetJobStatusResult,
    get_job_metrics: GetJobMetricsParams => GetJobMetricsResult,
    executor_stopped: ExecutorStoppedParams => ExecutorStoppedResult,
    cancel_job: CancelJobParams => CancelJobResult,
    clean_job_data: CleanJobDataParams => CleanJobDataResult,
);
