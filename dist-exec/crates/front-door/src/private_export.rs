//! Opt-in transport and separate work/fence allowances for the private export launch.
use std::sync::Arc;
use std::time::Duration;

use axon_leaf_client::SendBudget;
use object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest, HttpResponse, HttpService,
};
use object_store::ClientOptions;

use crate::deploy::Lookup;

pub const WORK_ATTEMPTS: u64 = 4096;
pub const WORK_BYTES: u64 = 256 << 20;
pub const FENCE_ATTEMPTS: u64 = 128;
pub const FENCE_BYTES: u64 = 8 << 20;
const INTERCEPT_CA: &str = "/etc/cloudflare/certs/cloudflare-containers-ca.crt";

#[derive(Debug, Clone)]
pub struct Transport {
    pub budget: Arc<SendBudget>,
    client: reqwest::Client,
    origin: String,
}

impl Transport {
    pub fn new(env: Lookup<'_>) -> Result<Self, String> {
        let account = env("CLOUDFLARE_ACCOUNT_ID").ok_or("missing private export R2 account")?;
        if account.len() != 32
            || !account
                .bytes()
                .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
        {
            return Err("invalid private export R2 account".into());
        }
        let origin = format!("https://{account}.r2.cloudflarestorage.com");
        // The container runs unprivileged. Trust only the injected CA, without changing system roots.
        let pem =
            std::fs::read(INTERCEPT_CA).map_err(|_| "private export HTTPS intercept CA missing")?;
        let ca = reqwest::Certificate::from_pem(&pem)
            .map_err(|_| "invalid private export intercept CA")?;
        let client = reqwest::Client::builder()
            .tls_certs_only([ca])
            .no_proxy()
            .http1_only()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .timeout(Duration::from_secs(15))
            .build()
            .map_err(|_| "private export HTTPS client unavailable")?;
        Ok(Self {
            client,
            origin,
            budget: Arc::new(SendBudget::new(WORK_ATTEMPTS, WORK_BYTES)),
        })
    }

    pub fn allows(&self, endpoint: Option<&str>) -> bool {
        endpoint == Some(self.origin.as_str())
    }

    pub fn fence(&self) -> Self {
        Self {
            budget: Arc::new(SendBudget::new(FENCE_ATTEMPTS, FENCE_BYTES)),
            ..self.clone()
        }
    }
}

impl HttpConnector for Transport {
    fn connect(&self, _: &ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(self.clone()))
    }
}

fn rejected(why: &'static str) -> HttpError {
    HttpError::new(HttpErrorKind::InvalidRequest, std::io::Error::other(why))
}

#[async_trait::async_trait]
impl HttpService for Transport {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        let uri = request.uri();
        let body_len = request.body().content_length();
        let headers = request.headers();
        let fixed_body = body_len == 0
            || headers
                .get("content-length")
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.parse::<usize>().ok())
                == Some(body_len);
        let (scheme, host) = self.origin.split_once("://").expect("fixed origin");
        if uri.scheme_str() != Some(scheme)
            || uri.authority().map(|a| a.as_str()) != Some(host)
            || headers.get("host").is_some_and(|value| value != host)
            || headers.contains_key("transfer-encoding")
            || !fixed_body
            || body_len > 64 << 20
        {
            return Err(rejected("private export S3 request refused"));
        }
        if !self.budget.debit(&uri.to_string(), headers, body_len) {
            return Err(rejected("private export HTTP allowance exhausted"));
        }
        // The pinned object_store adapter keeps the signed URI, headers and body intact.
        self.client.call(request).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{body::to_bytes, extract::Request, http::StatusCode, Router};
    use object_store::{aws::AmazonS3Builder, path::Path, ObjectStore, PutMode, PutOptions};
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[tokio::test]
    async fn concurrent_last_send_and_ambiguous_conditional_put_are_spent_once() {
        let peer = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", peer.local_addr().unwrap());
        let sends = Arc::new(AtomicUsize::new(0));
        let router = Router::new().fallback({
            let sends = sends.clone();
            move |request: Request| {
                let sends = sends.clone();
                async move {
                    let (parts, body) = request.into_parts();
                    assert_eq!(parts.method, "PUT");
                    assert_eq!(parts.headers["if-none-match"], "*");
                    assert!(parts.headers.contains_key("authorization"));
                    assert_eq!(to_bytes(body, 1024).await.unwrap(), "commit");
                    // Record the landing, then lose its outcome at the HTTP boundary.
                    sends.fetch_add(1, Ordering::SeqCst);
                    StatusCode::SERVICE_UNAVAILABLE
                }
            }
        });
        let server = tokio::spawn(async { axum::serve(peer, router).await.unwrap() });
        let budget = Arc::new(SendBudget::new(1, 8192));
        let transport = Transport {
            budget: budget.clone(),
            origin: origin.clone(),
            client: reqwest::Client::builder()
                .no_proxy()
                .http1_only()
                .redirect(reqwest::redirect::Policy::none())
                .retry(reqwest::retry::never())
                .timeout(Duration::from_secs(2))
                .build()
                .unwrap(),
        };
        let store = AmazonS3Builder::new()
            .with_bucket_name("control")
            .with_region("auto")
            .with_access_key_id("test")
            .with_secret_access_key("test")
            .with_endpoint(origin)
            .with_allow_http(true)
            .with_http_connector(transport)
            .with_retry(object_store::RetryConfig {
                max_retries: 0,
                ..Default::default()
            })
            .build()
            .unwrap();
        let key = Path::from("bench/_ops/stop.json");
        let put = || {
            store.put_opts(
                &key,
                "commit".into(),
                PutOptions {
                    mode: PutMode::Create,
                    ..Default::default()
                },
            )
        };
        let (a, b) = tokio::join!(put(), put());
        let err = [a.unwrap_err().to_string(), b.unwrap_err().to_string()];
        assert!(err.iter().any(|e| e.contains("503")), "{err:?}");
        assert!(
            err.iter().any(|e| e.contains("allowance exhausted")),
            "{err:?}"
        );
        let after = budget.remaining();
        assert_eq!(after.0, 0);
        assert!(after.1 < 8192);
        assert!(put().await.is_err());
        assert_eq!(budget.remaining(), after);
        assert_eq!(sends.load(Ordering::SeqCst), 1);
        server.abort();
    }
}

#[cfg(test)]
mod s3_test;
