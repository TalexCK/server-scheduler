use std::{path::PathBuf, sync::Arc, time::Duration};

use axum::{
  extract::{Path as AxumPath, Query, Request, State},
  http::{StatusCode, header::AUTHORIZATION},
  middleware::{self, Next},
  response::{IntoResponse, Response},
  routing::{get, post},
  Json, Router,
};
use reqwest::Client;
use serde::Deserialize;
use serde_json::{Value, json};
use subtle::ConstantTimeEq;
use tokio::{net::TcpListener, process::Command};
use uuid::Uuid;

const PROD_API_PORT: u16 = 25566;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
  #[serde(default = "default_listen_port")]
  listen_port: u16,
  token: String,
  prod_root: PathBuf,
}

const fn default_listen_port() -> u16 { 25580 }

#[derive(Clone)]
struct AppState {
  config: Arc<Config>,
  client: Client,
}

#[derive(Debug, Deserialize)]
struct UpdateRequest {
  #[serde(default)]
  force: bool,
  #[serde(default)]
  no_pull: bool,
  expected_revision: Option<Uuid>,
}

#[derive(Debug, Deserialize)]
struct LogQuery {
  #[serde(default = "default_lines")]
  lines: usize,
}

const fn default_lines() -> usize { 100 }

pub async fn run(path: PathBuf) -> Result<(), Box<dyn std::error::Error>> {
  let config: Config = serde_json::from_slice(&tokio::fs::read(path).await?)?;
  validate_config(&config).map_err(std::io::Error::other)?;
  let address = (std::net::Ipv4Addr::LOCALHOST, config.listen_port);
  let state = AppState {
    config: Arc::new(config),
    client: Client::builder()
      .no_proxy()
      .redirect(reqwest::redirect::Policy::none())
      .connect_timeout(Duration::from_secs(3))
      .timeout(Duration::from_secs(185))
      .build()?,
  };
  axum::serve(TcpListener::bind(address).await?, router(state)).await?;
  Ok(())
}

fn validate_config(config: &Config) -> Result<(), String> {
  if config.token.len() < 32 {
    return Err("token must contain at least 32 characters".into());
  }
  if !config.prod_root.is_absolute() {
    return Err("prod_root must be an absolute path".into());
  }
  if matches!(config.listen_port, 0 | 5432 | PROD_API_PORT | 25565) {
    return Err("listen_port must be separate from Production services".into());
  }
  Ok(())
}

fn router(state: AppState) -> Router {
  let token = state.config.token.clone();
  Router::new()
    .route("/v1/prod/status", get(prod_status))
    .route("/v1/prod/update", post(prod_update))
    .route("/v1/prod/servers/{id}/logs", get(prod_logs))
    .route_layer(middleware::from_fn(move |request, next| require_token(token.clone(), request, next)))
    .with_state(state)
}

async fn require_token(token: String, request: Request, next: Next) -> Result<Response, StatusCode> {
  let valid = request
    .headers()
    .get(AUTHORIZATION)
    .and_then(|value| value.to_str().ok())
    .and_then(|value| value.strip_prefix("Bearer "))
    .is_some_and(|value| value.len() == token.len() && bool::from(value.as_bytes().ct_eq(token.as_bytes())));
  if !valid {
    return Err(StatusCode::UNAUTHORIZED);
  }
  Ok(next.run(request).await)
}

fn postgresql_mode(root: &std::path::Path) -> bool { root.join("state/release-mode").exists() }

async fn prod_status(State(state): State<AppState>) -> Result<Json<Value>, ApiError> {
  let health = scheduler_get(&state, "/health", false).await.unwrap_or(Value::Null);
  let servers = scheduler_get(&state, "/admin/v1/servers", true).await.unwrap_or(Value::Null);
  let players = scheduler_get(&state, "/admin/v1/players", true).await.unwrap_or(Value::Null);
  let update = read_json(state.config.prod_root.join("state/update.json")).await.unwrap_or(Value::Null);
  let database = postgresql_mode(&state.config.prod_root);
  let (release_mode, git_head, applied_revision) = if database {
    let applied = read_json(state.config.prod_root.join("state/db-release.json"))
      .await
      .ok()
      .and_then(|value| value.get("id").cloned())
      .unwrap_or(Value::Null);
    ("postgresql", Value::Null, applied)
  } else {
    ("git", git_head(&state.config.prod_root), update.get("applied_git_sha").cloned().unwrap_or(Value::Null))
  };
  Ok(Json(json!({
    "health": health,
    "servers": servers,
    "players": players,
    "update": update,
    "release_mode": release_mode,
    "git_head": git_head,
    "applied_revision": applied_revision
  })))
}

async fn prod_update(State(state): State<AppState>, Json(body): Json<UpdateRequest>) -> Result<Json<Value>, ApiError> {
  let database = postgresql_mode(&state.config.prod_root);
  if database && body.force {
    return Err(ApiError::bad_request("force is not supported in PostgreSQL release mode"));
  }
  if !database && body.expected_revision.is_some() {
    return Err(ApiError::bad_request("expected_revision is only supported in PostgreSQL release mode"));
  }
  if crate::managed::is_managed(&state.config.prod_root) {
    if body.no_pull { return Err(ApiError::bad_request("no_pull is not supported for Web releases")); }
    let mut request = state.client.post(format!("http://127.0.0.1:{PROD_API_PORT}/admin/v1/resources/update"))
      .bearer_auth(scheduler_token(&state).await?);
    if let Some(id) = body.expected_revision { request = request.query(&[("expected_revision", id)]); }
    let update = response_json(request.send().await.map_err(ApiError::bad_gateway)?).await?;
    if update.get("phase").and_then(Value::as_str) == Some("failed") {
      return Err(ApiError::bad_gateway("scheduler could not launch the Web release update"));
    }
    return Ok(Json(update));
  }
  let mut command = Command::new(state.config.prod_root.join("server.sh"));
  command.current_dir(&state.config.prod_root).arg("update");
  if body.force { command.arg("--force"); }
  if body.no_pull { command.arg("--no-pull"); }
  if let Some(expected) = body.expected_revision {
    command.arg("--expected-release").arg(expected.to_string());
  }
  let output = command.output().await.map_err(ApiError::internal)?;
  if !output.status.success() {
    return Err(ApiError::bad_gateway(String::from_utf8_lossy(&output.stderr)));
  }
  Ok(Json(read_json(state.config.prod_root.join("state/update.json")).await.unwrap_or(json!({"phase":"queued"}))))
}

async fn prod_logs(
  State(state): State<AppState>,
  AxumPath(id): AxumPath<String>,
  Query(query): Query<LogQuery>,
) -> Result<Json<Value>, ApiError> {
  let id = safe_id(&id)?;
  Ok(Json(scheduler_get(&state, &format!("/admin/v1/servers/{id}/logs?lines={}", query.lines), true).await?))
}

async fn scheduler_get(state: &AppState, path: &str, auth: bool) -> Result<Value, ApiError> {
  let mut request = state.client.get(format!("http://127.0.0.1:{PROD_API_PORT}{path}"));
  if auth {
    request = request.bearer_auth(scheduler_token(state).await?);
  }
  response_json(request.send().await.map_err(ApiError::bad_gateway)?).await
}

async fn response_json(response: reqwest::Response) -> Result<Value, ApiError> {
  let status = response.status();
  let bytes = response.bytes().await.map_err(ApiError::bad_gateway)?;
  if !status.is_success() {
    return Err(ApiError { status, message: String::from_utf8_lossy(&bytes).into_owned() });
  }
  if bytes.is_empty() { Ok(Value::Null) } else { serde_json::from_slice(&bytes).map_err(ApiError::bad_gateway) }
}

async fn scheduler_token(state: &AppState) -> Result<String, ApiError> {
  let root = &state.config.prod_root;
  let path = if postgresql_mode(root) { root.join("database/runtime-config.json") } else { root.join("config.json") };
  let value = read_json(path).await.map_err(ApiError::internal)?;
  value
    .pointer("/api/token")
    .and_then(Value::as_str)
    .map(str::to_owned)
    .ok_or_else(|| ApiError::bad_gateway("scheduler config has no api token"))
}

fn safe_id(value: &str) -> Result<&str, ApiError> {
  if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_')) {
    Err(ApiError::bad_request("invalid id"))
  } else {
    Ok(value)
  }
}

async fn read_json(path: PathBuf) -> std::io::Result<Value> {
  serde_json::from_slice(&tokio::fs::read(path).await?).map_err(std::io::Error::other)
}

fn git_head(root: &std::path::Path) -> Value {
  std::process::Command::new("git")
    .arg("-C")
    .arg(root)
    .args(["rev-parse", "--verify", "HEAD^{commit}"])
    .output()
    .ok()
    .filter(|output| output.status.success())
    .and_then(|output| String::from_utf8(output.stdout).ok())
    .map(|sha| Value::String(sha.trim().to_ascii_lowercase()))
    .unwrap_or(Value::Null)
}

struct ApiError {
  status: StatusCode,
  message: String,
}

impl ApiError {
  fn bad_request(message: impl ToString) -> Self { Self { status: StatusCode::BAD_REQUEST, message: message.to_string() } }
  fn bad_gateway(message: impl ToString) -> Self { Self { status: StatusCode::BAD_GATEWAY, message: message.to_string() } }
  fn internal(message: impl ToString) -> Self { Self { status: StatusCode::INTERNAL_SERVER_ERROR, message: message.to_string() } }
}

impl IntoResponse for ApiError {
  fn into_response(self) -> Response { (self.status, Json(json!({"error": self.message}))).into_response() }
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn release_mode_comes_only_from_persistent_marker() {
    let root = tempfile::tempdir().unwrap();
    assert!(!postgresql_mode(root.path()));
    std::fs::create_dir(root.path().join("state")).unwrap();
    std::fs::write(root.path().join("state/release-mode"), []).unwrap();
    assert!(postgresql_mode(root.path()));
  }

  #[test]
  fn update_request_requires_a_uuid_revision() {
    assert!(serde_json::from_value::<UpdateRequest>(json!({"expected_revision":"not-a-uuid"})).is_err());
    let id = Uuid::new_v4();
    let request: UpdateRequest = serde_json::from_value(json!({"expected_revision": id})).unwrap();
    assert_eq!(request.expected_revision, Some(id));
  }
}
