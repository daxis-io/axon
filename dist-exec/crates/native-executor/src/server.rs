use axum::Router;
use hyper_util::{
    rt::{TokioIo, TokioTimer},
    server::graceful::GracefulShutdown,
    service::TowerToHyperService,
};
use std::{future::Future, io, sync::Arc, time::Duration};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::Semaphore,
    task::JoinSet,
};

pub trait Acceptor {
    fn accept(&self) -> impl Future<Output = io::Result<TcpStream>> + Send;
}
impl Acceptor for TcpListener {
    async fn accept(&self) -> io::Result<TcpStream> {
        TcpListener::accept(self).await.map(|(stream, _)| stream)
    }
}

pub async fn serve<A: Acceptor>(
    listener: A,
    router: Router,
    signal: impl Future<Output = ()>,
    max_connections: usize,
    header_timeout: Duration,
    drain_timeout: Duration,
) {
    let gate = Arc::new(Semaphore::new(max_connections));
    let graceful = GracefulShutdown::new();
    let mut tasks = JoinSet::new();
    tokio::pin!(signal);
    loop {
        let permit = tokio::select! {
            biased;
            _ = &mut signal => break,
            permit = gate.clone().acquire_owned() => permit.expect("connection gate remains open"),
        };
        let accepted = tokio::select! {
            biased;
            _ = &mut signal => break,
            accepted = listener.accept() => accepted,
        };
        match accepted {
            Ok(stream) => {
                let service = TowerToHyperService::new(router.clone());
                let watcher = graceful.watcher();
                tasks.spawn(async move {
                    let _permit = permit;
                    let mut builder = hyper::server::conn::http1::Builder::new();
                    builder
                        .timer(TokioTimer::new())
                        .header_read_timeout(header_timeout);
                    let _ = watcher
                        .watch(builder.serve_connection(TokioIo::new(stream), service))
                        .await;
                });
                while tasks.try_join_next().is_some() {}
            }
            Err(e) => {
                drop(permit);
                eprintln!("accept failed: {e}");
                tokio::select! { biased; _ = &mut signal => break, _ = tokio::time::sleep(Duration::from_millis(100)) => {} }
            }
        }
    }
    drop(listener);
    if tokio::time::timeout(drain_timeout, graceful.shutdown())
        .await
        .is_err()
    {
        tasks.abort_all();
    }
    while tasks.join_next().await.is_some() {}
}

#[cfg(test)]
pub struct FailOnce {
    listener: TcpListener,
    failed: std::sync::atomic::AtomicBool,
}
#[cfg(test)]
impl FailOnce {
    pub fn new(listener: TcpListener) -> Self {
        Self {
            listener,
            failed: std::sync::atomic::AtomicBool::new(false),
        }
    }
}
#[cfg(test)]
impl Acceptor for FailOnce {
    async fn accept(&self) -> io::Result<TcpStream> {
        if !self.failed.swap(true, std::sync::atomic::Ordering::SeqCst) {
            return Err(io::Error::other("injected accept error"));
        }
        Acceptor::accept(&self.listener).await
    }
}
