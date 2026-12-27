use datafusion::common::Result;
use tracing::Subscriber;
use tracing_subscriber::fmt::{MakeWriter, format::FmtSpan};
use tracing_subscriber::util::SubscriberInitExt;

/// Install the trusted host process's fixed INFO logging to stderr before
/// starting queries. Environment filters cannot enable TRACE plan logging.
pub fn install_host_logging() -> Result<()> {
    subscriber(std::io::stderr)
        .try_init()
        .map_err(|_| super::host_error("trusted host logging initialization failed"))
}

pub(crate) fn subscriber<W>(writer: W) -> impl Subscriber + Send + Sync
where
    W: for<'a> MakeWriter<'a> + Send + Sync + 'static,
{
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::INFO)
        .with_span_events(FmtSpan::NEW)
        .with_ansi(false)
        .with_writer(writer)
        .finish()
}
