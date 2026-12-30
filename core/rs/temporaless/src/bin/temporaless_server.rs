//! Distroless-ready HTTP/Connect server for Temporaless.
//!
//! Serves `RecordStoreService` and `RecordQueryService` unary RPCs (both
//! `application/proto` and `application/json`) alongside unauthenticated
//! `/healthz` and `/readyz` probes over an [`OpenDALStore`] (`s3` or `fs`).
//!
//! Configuration mirrors `examples/py/production_server.py` and fails closed:
//! - `AUTH_TOKEN`: required bearer token for RPC calls.
//! - `TEMPORALESS_STORAGE_SCHEME`: required (`s3`, or `fs` with
//!   `TEMPORALESS_ALLOW_UNSAFE_FS=1`). `memory` is always refused.
//! - `TEMPORALESS_STORAGE_OPTIONS`: JSON object of string values
//!   (e.g. `{"bucket":"records","endpoint":"https://...","region":"us-east-1"}`
//!   or `{"root":"/var/lib/temporaless"}`).
//! - `TEMPORALESS_REQUIRE_CONDITIONAL_WRITES`: optional (`"1"` fails startup
//!   unless the live `if_not_exists` capability probe succeeds).
//! - `HOST` / `PORT`: bind address (default `0.0.0.0:8080`).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use axum::Router;
use axum::extract::State;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use temporaless::connectstore::{RouterOptions, combined_router, with_bearer_auth};
use temporaless::storage::{OpenDALStore, probe_conditional_write};
use tokio::net::TcpListener;

#[tokio::main]
async fn main() {
    if let Err(err) = run_server().await {
        eprintln!("temporaless-server: {err}");
        std::process::exit(2);
    }
}

async fn run_server() -> Result<(), String> {
    let auth_token = std::env::var("AUTH_TOKEN")
        .ok()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| "missing required AUTH_TOKEN".to_string())?;

    let scheme = std::env::var("TEMPORALESS_STORAGE_SCHEME")
        .ok()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| "missing required TEMPORALESS_STORAGE_SCHEME".to_string())?;

    let options_raw =
        std::env::var("TEMPORALESS_STORAGE_OPTIONS").unwrap_or_else(|_| "{}".to_string());
    let options = parse_storage_options(&options_raw)?;

    let normalized_scheme = scheme.trim().to_ascii_lowercase();
    if normalized_scheme == "memory" {
        return Err("ephemeral memory storage is unsupported; configure durable storage".into());
    }
    if normalized_scheme == "fs"
        && std::env::var("TEMPORALESS_ALLOW_UNSAFE_FS").as_deref() != Ok("1")
    {
        return Err(
            "fs storage requires TEMPORALESS_ALLOW_UNSAFE_FS=1 for single-node deployments".into(),
        );
    }

    let raw_store = OpenDALStore::from_scheme(&normalized_scheme, &options)
        .map_err(|err| format!("storage init failed: {err}"))?;
    let require_conditional =
        std::env::var("TEMPORALESS_REQUIRE_CONDITIONAL_WRITES").as_deref() == Ok("1");
    let conditional_writes = probe_conditional_write(raw_store.operator(), "startup")
        .await
        .map_err(|err| format!("conditional-write capability probe failed: {err}"))?;
    if require_conditional && !conditional_writes {
        return Err(
            "storage backend does not enforce atomic create-if-absent (if_not_exists)".into(),
        );
    }
    let store = Arc::new(OpenDALStore::with_conditional_writes(
        raw_store.operator().clone(),
        conditional_writes,
    ));

    let host = std::env::var("HOST").unwrap_or_else(|_| "0.0.0.0".to_string());
    let port = std::env::var("PORT").unwrap_or_else(|_| "8080".to_string());
    let addr = format!("{host}:{port}");
    let listener = TcpListener::bind(&addr)
        .await
        .map_err(|err| format!("failed to bind {addr}: {err}"))?;

    let ready = Arc::new(AtomicBool::new(true));
    let app = build_app(store, ready.clone(), auth_token);

    eprintln!(
        "temporaless-server listening on {addr} (scheme={normalized_scheme}, conditional_writes={conditional_writes})"
    );
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal(ready))
        .await
        .map_err(|err| format!("server error: {err}"))
}

fn parse_storage_options(raw: &str) -> Result<BTreeMap<String, String>, String> {
    let parsed: serde_json::Value = serde_json::from_str(raw)
        .map_err(|err| format!("invalid TEMPORALESS_STORAGE_OPTIONS JSON: {err}"))?;
    let obj = parsed
        .as_object()
        .ok_or_else(|| "TEMPORALESS_STORAGE_OPTIONS must be a JSON object".to_string())?;
    let mut out = BTreeMap::new();
    for (k, v) in obj {
        let s = v
            .as_str()
            .ok_or_else(|| format!("TEMPORALESS_STORAGE_OPTIONS[{k:?}] must be a JSON string"))?;
        out.insert(k.clone(), s.to_string());
    }
    Ok(out)
}

fn build_app(store: Arc<OpenDALStore>, ready: Arc<AtomicBool>, auth_token: String) -> Router {
    let rpc_router = with_bearer_auth(
        combined_router(store.clone(), Some(store), RouterOptions::default()),
        auth_token,
    );
    let probes = Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .with_state(ready);
    probes.merge(rpc_router)
}

fn plaintext_response(status: StatusCode, body: &'static str) -> Response {
    let mut resp = (status, body).into_response();
    let headers = resp.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    resp
}

async fn healthz() -> Response {
    plaintext_response(StatusCode::OK, "ok")
}

async fn readyz(State(ready): State<Arc<AtomicBool>>) -> Response {
    if ready.load(Ordering::Acquire) {
        plaintext_response(StatusCode::OK, "ready")
    } else {
        plaintext_response(StatusCode::SERVICE_UNAVAILABLE, "starting")
    }
}

async fn shutdown_signal(ready: Arc<AtomicBool>) {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sigterm) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sigterm.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        () = ctrl_c => {},
        () = terminate => {},
    }
    ready.store(false, Ordering::Release);
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::SystemTime;
    use tempfile::TempDir;
    use temporaless::connectstore::{ConnectStore, ConnectStoreOptions};
    use temporaless::storage::{DEFAULT_NAMESPACE, Store, WorkflowKey, proto_timestamp};
    use temporaless::v1;

    #[tokio::test]
    async fn server_health_auth_proto_and_json_roundtrip() {
        let tmp = TempDir::new().unwrap();
        let store = Arc::new(OpenDALStore::from_fs(tmp.path()).unwrap());
        let ready = Arc::new(AtomicBool::new(true));
        let app = build_app(store, ready.clone(), "secret-token".into());

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let base_url = format!("http://{addr}");
        let http = reqwest::Client::new();

        // Probes work unauthenticated and include security headers.
        let health = http
            .get(format!("{base_url}/healthz"))
            .send()
            .await
            .unwrap();
        assert_eq!(health.status(), StatusCode::OK);
        assert_eq!(
            health.headers().get(header::CACHE_CONTROL).unwrap(),
            "no-store"
        );
        assert_eq!(
            health
                .headers()
                .get(header::X_CONTENT_TYPE_OPTIONS)
                .unwrap(),
            "nosniff"
        );
        assert_eq!(health.text().await.unwrap(), "ok");

        let ready_resp = http.get(format!("{base_url}/readyz")).send().await.unwrap();
        assert_eq!(ready_resp.status(), StatusCode::OK);
        assert_eq!(ready_resp.text().await.unwrap(), "ready");

        // Unauthenticated RPC fails closed with RFC 6750 WWW-Authenticate challenge.
        let unauth = http
            .post(format!(
                "{base_url}/temporaless.v1.RecordStoreService/GetStoreCapabilities"
            ))
            .header(header::CONTENT_TYPE, "application/json")
            .body("{}")
            .send()
            .await
            .unwrap();
        assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(
            unauth.headers().get(header::WWW_AUTHENTICATE).unwrap(),
            "Bearer realm=\"temporaless\""
        );

        // Case-insensitive Bearer scheme + JSON codec succeeds (RFC 9110 §11.4).
        let json_caps = http
            .post(format!(
                "{base_url}/temporaless.v1.RecordStoreService/GetStoreCapabilities"
            ))
            .header(header::AUTHORIZATION, "bEaReR secret-token")
            .header(header::CONTENT_TYPE, "application/json")
            .body("{}")
            .send()
            .await
            .unwrap();
        assert_eq!(json_caps.status(), StatusCode::OK);
        let body: serde_json::Value =
            serde_json::from_slice(&json_caps.bytes().await.unwrap()).unwrap();
        assert_eq!(
            body["claimCapability"],
            "CLAIM_CAPABILITY_CREATE_ONLY_CLAIMS"
        );
        assert_eq!(
            body["eventDeliveryCapability"],
            "EVENT_DELIVERY_CAPABILITY_CREATE_ONLY"
        );

        // ConnectStore binary proto roundtrip against the live Axum server.
        let client = ConnectStore::new(
            ConnectStoreOptions::new(&base_url).with_bearer_token("secret-token"),
        )
        .unwrap();
        let now = proto_timestamp(SystemTime::now());
        client
            .put_workflow(&v1::WorkflowRecord {
                schema_version: v1::RecordSchemaVersion::Workflow as i32,
                key: Some(WorkflowKey::new("wf-http", "run-1").to_proto()),
                workflow_type: "workflow:a->b".into(),
                status: v1::WorkflowStatus::Completed as i32,
                created_at: Some(now),
                completed_at: Some(now),
                ..Default::default()
            })
            .await
            .unwrap();
        let pointer = client
            .get_latest_workflow_run(DEFAULT_NAMESPACE, "wf-http")
            .await
            .unwrap()
            .expect("latest pointer");
        assert_eq!(pointer.key.unwrap().run_id, "run-1");

        ready.store(false, Ordering::Release);
        let not_ready = http.get(format!("{base_url}/readyz")).send().await.unwrap();
        assert_eq!(not_ready.status(), StatusCode::SERVICE_UNAVAILABLE);

        handle.abort();
    }

    #[test]
    fn storage_options_parser_validates_string_map() {
        let parsed = parse_storage_options(r#"{"root": "/var/lib/temporaless"}"#).unwrap();
        assert_eq!(
            parsed.get("root").map(String::as_str),
            Some("/var/lib/temporaless")
        );
        assert!(parse_storage_options(r#"{"root": 123}"#).is_err());
        assert!(parse_storage_options("[]").is_err());
    }
}
