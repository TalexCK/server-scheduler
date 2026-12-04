use reqwest::{Client, StatusCode, Url, redirect::Policy};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
  collections::{BTreeMap, BTreeSet},
  env,
  error::Error,
  io,
  path::{Path, PathBuf},
};
use tokio::{
  fs,
  io::{AsyncReadExt, AsyncWriteExt},
};
use uuid::Uuid;
type Result<T, E = Box<dyn Error + Send + Sync>> = std::result::Result<T, E>;

#[derive(Clone, Deserialize, PartialEq, Eq)]
pub(crate) struct Postgres {
  pub host: String,
  pub port: u16,
  pub username: String,
  pub password: String,
  pub ssh: Option<crate::postgres_tunnel::Spec>,
}

pub(crate) struct Staged {
  pub id: Uuid,
  pub version: String,
  pub source: PathBuf,
  pub postgres: Postgres,
  pub secret_salt: Option<String>,
}

#[derive(Clone, Deserialize, PartialEq)]
struct Manifest {
  id: Uuid,
  version: String,
  configs: BTreeMap<String, Value>,
  objects: BTreeMap<String, Object>,
  postgres: Postgres,
  secret_salt: Option<String>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Object {
  sha256: String,
  size: u64,
  object_key: String,
}

#[derive(Serialize)]
struct DownloadRequest<'a> {
  revision: Uuid,
  paths: &'a [String],
}

#[derive(Deserialize)]
struct DownloadResponse {
  urls: BTreeMap<String, String>,
}

struct Web {
  client: Client,
  release: Url,
  downloads: Url,
  telemetry: Url,
  key: String,
}

pub(crate) async fn stage(root: &Path, expected: Option<Uuid>) -> Result<Staged> {
  let web = Web::from_env().await?;
  let manifest = web.manifest().await?;
  validate_manifest(&manifest)?;
  if expected.is_some_and(|id| id != manifest.id) {
    return Err(err("assigned release does not match the expected release"));
  }

  fs::create_dir_all(root).await?;
  let root = fs::canonicalize(root).await?;
  let base = root.join("cache/db-releases");
  secure_dir(&base).await?;
  if !fs::canonicalize(&base).await?.starts_with(&root) {
    return Err(err("release cache escapes the game root"));
  }
  let pool = base.join("objects");
  secure_dir(&pool).await?;

  let mut targets = BTreeMap::new();
  let mut missing = Vec::new();
  let mut checked = BTreeSet::new();
  for (path, object) in &manifest.objects {
    let target = pool.join(&object.sha256[..2]).join(&object.sha256);
    if checked.insert(object.sha256.clone()) {
      if valid_object(&target, object).await? {
        set_mode(&target, 0o440).await?;
      } else {
        missing.push(path.clone());
      }
    }
    targets.insert(path.clone(), target);
  }
  for paths in missing.chunks(50) {
    let urls = web.download_urls(manifest.id, paths).await?;
    if urls.len() != paths.len() || paths.iter().any(|path| !urls.contains_key(path)) {
      return Err(err("Web did not return every requested release download"));
    }
    let mut downloads = tokio::task::JoinSet::new();
    for path in paths {
      if downloads.len() == 4 {
        downloads
          .join_next()
          .await
          .expect("four active downloads")??;
      }
      let object = manifest.objects[path].clone();
      let target = targets[path].clone();
      if let Some(parent) = target.parent() {
        secure_dir(parent).await?;
      }
      let path = path.clone();
      let url = urls[&path].clone();
      let client = web.client.clone();
      downloads.spawn(async move {
        download(&client, &url, &object, &target)
          .await
          .map_err(|error| err(format!("release download {path}: {error}")))
      });
    }
    while let Some(result) = downloads.join_next().await {
      result??;
    }
  }

  let current = web.manifest().await?;
  if current != manifest {
    return Err(err("assigned release changed while it was being staged"));
  }
  let destination = base.join(format!("{}-{}", manifest.id, manifest.version));
  build_tree(&base, &destination, &manifest, &targets).await?;
  Ok(Staged {
    id: manifest.id,
    version: manifest.version,
    source: destination,
    postgres: manifest.postgres,
    secret_salt: manifest.secret_salt,
  })
}

pub(crate) async fn verify_current(id: Uuid, version: &str) -> Result<()> {
  let current = Web::from_env().await?.manifest().await?;
  if current.id != id || current.version != version {
    return Err(err("assigned release changed before activation"));
  }
  Ok(())
}

impl Web {
  async fn from_env() -> Result<Self> {
    let raw = env::var("SCHEDULER_WEB_URL").map_err(|_| err("SCHEDULER_WEB_URL is required"))?;
    let mut base = Url::parse(&raw).map_err(|_| err("SCHEDULER_WEB_URL is invalid"))?;
    validate_url(&base, true)?;
    if base.query().is_some() || base.fragment().is_some() {
      return Err(err(
        "SCHEDULER_WEB_URL must not contain a query or fragment",
      ));
    }
    let direct = env::var("SCHEDULER_WEB_KEY").ok();
    let file = env::var("SCHEDULER_WEB_KEY_FILE").ok();
    let key = match (direct, file) {
      (Some(key), None) => key,
      (None, Some(path)) => {
        let metadata = fs::symlink_metadata(&path)
          .await
          .map_err(|_| err("cannot read Scheduler Web key file"))?;
        #[cfg(unix)]
        {
          use std::os::unix::fs::PermissionsExt;
          if !metadata.is_file()
            || metadata.file_type().is_symlink()
            || metadata.permissions().mode() & 0o777 != 0o600
          {
            return Err(err("Scheduler Web key file must be a regular 0600 file"));
          }
        }
        fs::read_to_string(path)
          .await
          .map_err(|_| err("cannot read Scheduler Web key file"))?
          .trim()
          .to_owned()
      }
      _ => {
        return Err(err(
          "set exactly one of SCHEDULER_WEB_KEY and SCHEDULER_WEB_KEY_FILE",
        ));
      }
    };
    if key.len() < 32 {
      return Err(err("Scheduler Web key must contain at least 32 characters"));
    }
    base.set_path("/api/scheduler/v1");
    let release = base.clone();
    base.set_path("/api/scheduler/v1/downloads");
    let downloads = base.clone();
    base.set_path("/api/scheduler/v1/telemetry");
    let client = Client::builder()
      .redirect(Policy::none())
      .connect_timeout(std::time::Duration::from_secs(8))
      .read_timeout(std::time::Duration::from_secs(60))
      .build()?;
    Ok(Self {
      client,
      release,
      downloads,
      telemetry: base,
      key,
    })
  }

  async fn manifest(&self) -> Result<Manifest> {
    let response = self
      .client
      .get(self.release.clone())
      .bearer_auth(&self.key)
      .send()
      .await
      .map_err(|_| err("failed to fetch the assigned release"))?;
    if response.status() != StatusCode::OK {
      return Err(err(format!(
        "Web rejected the assigned release request (HTTP {})",
        response.status().as_u16()
      )));
    }
    response
      .json()
      .await
      .map_err(|_| err("Web returned an invalid assigned release"))
  }

  async fn download_urls(
    &self,
    revision: Uuid,
    paths: &[String],
  ) -> Result<BTreeMap<String, String>> {
    let response = self
      .client
      .post(self.downloads.clone())
      .bearer_auth(&self.key)
      .json(&DownloadRequest { revision, paths })
      .send()
      .await
      .map_err(|_| err("failed to request release downloads"))?;
    if response.status() != StatusCode::OK {
      return Err(err("Web rejected the release download request"));
    }
    Ok(
      response
        .json::<DownloadResponse>()
        .await
        .map_err(|_| err("Web returned invalid release downloads"))?
        .urls,
    )
  }
}

pub(crate) async fn send_telemetry(body: &impl Serialize) -> Result<()> {
  let web = Web::from_env().await?;
  let response = web
    .client
    .post(web.telemetry)
    .bearer_auth(web.key)
    .json(body)
    .send()
    .await
    .map_err(|_| err("failed to upload Scheduler telemetry"))?;
  if matches!(
    response.status(),
    StatusCode::OK
      | StatusCode::NO_CONTENT
      | StatusCode::NOT_FOUND
      | StatusCode::SERVICE_UNAVAILABLE
  ) {
    Ok(())
  } else {
    Err(err(format!(
      "Web rejected Scheduler telemetry (HTTP {})",
      response.status().as_u16()
    )))
  }
}

fn validate_manifest(manifest: &Manifest) -> Result<()> {
  if !matches!(
    manifest.postgres.host.as_str(),
    "127.0.0.1" | "localhost" | "::1"
  ) {
    return Err(err("game PostgreSQL requires a trusted loopback tunnel"));
  }
  if let Some(ssh) = &manifest.postgres.ssh {
    ssh.validate(&manifest.postgres.host, manifest.postgres.port)?;
  }
  let version: Vec<_> = manifest.version.split('.').collect();
  if version.len() != 3
    || version
      .iter()
      .any(|part| part.is_empty() || !part.bytes().all(|c| c.is_ascii_digit()))
  {
    return Err(err("approved release has an invalid version"));
  }
  for (path, body) in &manifest.configs {
    safe_relative(path)?;
    let valid = matches!(
      path.as_str(),
      "cores.json" | "plugins.json" | "mods.json" | "worlds.json" | "resourcepacks.json"
    ) || path.strip_prefix("servers/").is_some_and(|name| {
      name.ends_with(".json")
        && name[..name.len() - 5]
          .bytes()
          .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')
    });
    if !valid || !body.is_object() {
      return Err(err("approved release contains an invalid config"));
    }
  }
  for required in [
    "cores.json",
    "plugins.json",
    "mods.json",
    "worlds.json",
    "servers/Proxy.json",
    "servers/Lobby.json",
  ] {
    if !manifest.configs.contains_key(required) {
      return Err(err("approved release is missing required configs"));
    }
  }
  for (path, object) in &manifest.objects {
    safe_relative(path)?;
    if !(path.starts_with("files/") || path.starts_with("depend/"))
      || object.sha256.len() != 64
      || !object
        .sha256
        .bytes()
        .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
      || object.size > 5 * 1024 * 1024 * 1024
      || !valid_object_key(&object.object_key, &object.sha256)
    {
      return Err(err("approved release contains invalid object metadata"));
    }
  }
  Ok(())
}

fn valid_object_key(key: &str, digest: &str) -> bool {
  let prefix = format!("cas/sha256/{}/{}", &digest[..2], digest);
  key == prefix
    || key.strip_prefix(&(prefix + ".")).is_some_and(|suffix| {
      !suffix.is_empty()
        && suffix.len() <= 48
        && suffix
          .bytes()
          .all(|c| c.is_ascii_alphanumeric() || b"._-".contains(&c))
    })
}

fn safe_relative(path: &str) -> Result<()> {
  if path.is_empty()
    || path.len() > 1024
    || path.contains('\\')
    || path.bytes().any(|c| c < 32)
    || path.split('/').any(|part| matches!(part, "" | "." | ".."))
  {
    return Err(err("approved release contains an unsafe path"));
  }
  Ok(())
}

fn validate_url(url: &Url, web: bool) -> Result<()> {
  if url.username() != ""
    || url.password().is_some()
    || url.host_str().is_none()
    || url.fragment().is_some()
  {
    return Err(err(if web {
      "SCHEDULER_WEB_URL is invalid"
    } else {
      "Web returned an invalid release download URL"
    }));
  }
  let loopback = matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "::1"));
  if url.scheme() != "https" && !(url.scheme() == "http" && loopback) {
    return Err(err(if web {
      "SCHEDULER_WEB_URL must use HTTPS"
    } else {
      "release download URL must use HTTPS"
    }));
  }
  Ok(())
}

async fn valid_object(path: &Path, object: &Object) -> Result<bool> {
  let metadata = match fs::symlink_metadata(path).await {
    Ok(value) => value,
    Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
    Err(error) => return Err(error.into()),
  };
  if !metadata.is_file() || metadata.file_type().is_symlink() || metadata.len() != object.size {
    return Ok(false);
  }
  let mut file = fs::File::open(path).await?;
  let mut hash = Sha256::new();
  let mut buffer = vec![0; 1024 * 1024];
  loop {
    let count = file.read(&mut buffer).await?;
    if count == 0 {
      break;
    }
    hash.update(&buffer[..count]);
  }
  Ok(hex::encode(hash.finalize()) == object.sha256)
}

async fn download(client: &Client, raw_url: &str, object: &Object, target: &Path) -> Result<()> {
  let url = Url::parse(raw_url).map_err(|_| err("Web returned an invalid release download URL"))?;
  validate_url(&url, false)?;
  for delay in [1, 2] {
    match download_once(client, &url, object, target).await {
      Err(error) if transient_download(error.as_ref()) => {
        tokio::time::sleep(std::time::Duration::from_secs(delay)).await;
      }
      result => return result,
    }
  }
  download_once(client, &url, object, target).await
}

fn transient_download(error: &(dyn Error + Send + Sync + 'static)) -> bool {
  error.downcast_ref::<reqwest::Error>().is_some_and(|error| {
    error.is_timeout()
      || error.is_connect()
      || error.is_request()
      || error.is_body()
      || error.is_decode()
      || matches!(
        error.status().map(|status| status.as_u16()),
        Some(408 | 429 | 500 | 502 | 503 | 504)
      )
  })
}

async fn download_once(client: &Client, url: &Url, object: &Object, target: &Path) -> Result<()> {
  let mut response = client
    .get(url.clone())
    .send()
    .await
    .map_err(reqwest::Error::without_url)?
    .error_for_status()
    .map_err(reqwest::Error::without_url)?;
  if response.status() != StatusCode::OK {
    return Err(err(format!(
      "unexpected HTTP {}",
      response.status().as_u16()
    )));
  }
  let parent = target
    .parent()
    .ok_or_else(|| err("missing release cache directory"))?;
  let (output, temporary) = tempfile::NamedTempFile::new_in(parent)?.into_parts();
  let mut output = fs::File::from_std(output);
  let mut hash = Sha256::new();
  let mut size = 0u64;
  while let Some(chunk) = response
    .chunk()
    .await
    .map_err(reqwest::Error::without_url)?
  {
    size = size
      .checked_add(chunk.len() as u64)
      .ok_or_else(|| err("release object exceeds its declared size"))?;
    if size > object.size {
      return Err(err("release object exceeds its declared size"));
    }
    hash.update(&chunk);
    output.write_all(&chunk).await?;
  }
  if size != object.size || hex::encode(hash.finalize()) != object.sha256 {
    return Err(err("release object failed verification"));
  }
  output.flush().await?;
  output.sync_all().await?;
  set_mode(&temporary, 0o440).await?;
  temporary.persist(target)?;
  Ok(())
}

async fn build_tree(
  base: &Path,
  destination: &Path,
  manifest: &Manifest,
  targets: &BTreeMap<String, PathBuf>,
) -> Result<()> {
  if current_tree(destination, manifest, targets).await? {
    return Ok(());
  }
  let temporary = base.join(format!(".stage-{}", Uuid::new_v4()));
  secure_dir(&temporary).await?;
  let result = async {
    for (path, body) in &manifest.configs {
      write_file(&temporary.join(path), &serde_json::to_vec(body)?).await?;
    }
    for (path, source) in targets {
      let target = temporary.join(path);
      if let Some(parent) = target.parent() {
        secure_dir(parent).await?;
      }
      if path == "files/Proxy/plugins/minimotd-velocity/main.conf" {
        let bytes = fs::read(source).await?;
        write_file(&target, &render_motd(&bytes, &manifest.version)?).await?;
      } else {
        fs::hard_link(source, target).await?;
      }
    }
    match fs::symlink_metadata(destination).await {
      Ok(metadata) => {
        if metadata.file_type().is_symlink() || !metadata.is_dir() {
          return Err(err("release destination is not a directory"));
        }
        fs::remove_dir_all(destination).await?;
      }
      Err(error) if error.kind() == io::ErrorKind::NotFound => {}
      Err(error) => return Err(error.into()),
    }
    fs::rename(&temporary, destination).await?;
    Ok(())
  }
  .await;
  if result.is_err() {
    let _ = fs::remove_dir_all(&temporary).await;
  }
  result
}

async fn secure_dir(path: &Path) -> Result<()> {
  match fs::symlink_metadata(path).await {
    Ok(metadata) if metadata.is_dir() && !metadata.file_type().is_symlink() => {}
    Ok(_) => return Err(err("release cache path is not a directory")),
    Err(error) if error.kind() == io::ErrorKind::NotFound => fs::create_dir_all(path).await?,
    Err(error) => return Err(error.into()),
  }
  set_mode(path, 0o700).await
}

async fn write_file(path: &Path, bytes: &[u8]) -> Result<()> {
  if let Some(parent) = path.parent() {
    secure_dir(parent).await?;
  }
  let mut file = fs::OpenOptions::new()
    .write(true)
    .create_new(true)
    .open(path)
    .await?;
  file.write_all(bytes).await?;
  file.flush().await?;
  file.sync_all().await?;
  set_mode(path, 0o440).await
}

async fn set_mode(path: &Path, mode: u32) -> Result<()> {
  #[cfg(unix)]
  {
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).await?;
  }
  Ok(())
}

fn render_motd(source: &[u8], version: &str) -> Result<Vec<u8>> {
  let text = std::str::from_utf8(source).map_err(|_| err("Proxy MiniMOTD config is not UTF-8"))?;
  let mut changed = false;
  let mut output = String::with_capacity(text.len() + version.len());
  for line in text.split_inclusive('\n') {
    let no_newline = line.strip_suffix('\n').unwrap_or(line);
    let body = no_newline.strip_suffix('\r').unwrap_or(no_newline);
    let leading = body.trim_start_matches([' ', '\t']);

    let Some(rest) = leading.strip_prefix("line1") else {
      output.push_str(line);
      continue;
    };
    let rest = rest.trim_start_matches([' ', '\t']);
    let Some(rest) = rest.strip_prefix('=') else {
      output.push_str(line);
      continue;
    };
    let rest = rest.trim_start_matches([' ', '\t']);
    let Some(title_and_tail) = rest.strip_prefix('"') else {
      output.push_str(line);
      continue;
    };
    let Some(end) = closing_quote(title_and_tail) else {
      output.push_str(line);
      continue;
    };
    let title = &title_and_tail[..end];
    let replacement =
      replace_version(title, version).unwrap_or_else(|| format!("{title} <red>v{version}"));
    let prefix_len = body.len() - title_and_tail.len();
    output.push_str(&body[..prefix_len]);
    output.push_str(&replacement);
    output.push_str(&title_and_tail[end..]);
    output.push_str(&no_newline[body.len()..]);
    output.push_str(&line[no_newline.len()..]);
    changed = true;
  }
  if !changed {
    return Err(err("Proxy MiniMOTD config has no quoted line1"));
  }
  Ok(output.into_bytes())
}

fn closing_quote(value: &str) -> Option<usize> {
  let mut escaped = false;
  for (index, byte) in value.bytes().enumerate() {
    if byte == b'"' && !escaped {
      return Some(index);
    }
    escaped = byte == b'\\' && !escaped;
    if byte != b'\\' {
      escaped = false;
    }
  }
  None
}
async fn current_tree(
  destination: &Path,
  manifest: &Manifest,
  targets: &BTreeMap<String, PathBuf>,
) -> Result<bool> {
  let metadata = match fs::symlink_metadata(destination).await {
    Ok(metadata) => metadata,
    Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
    Err(error) => return Err(error.into()),
  };
  if !metadata.is_dir() || metadata.file_type().is_symlink() {
    return Ok(false);
  }
  for (path, body) in &manifest.configs {
    let expected = serde_json::to_vec(body)?;
    if fs::read(destination.join(path)).await.ok().as_deref() != Some(expected.as_slice()) {
      return Ok(false);
    }
  }
  for (path, source) in targets {
    let target = destination.join(path);
    if path == "files/Proxy/plugins/minimotd-velocity/main.conf" {
      let expected = render_motd(&fs::read(source).await?, &manifest.version)?;
      if fs::read(target).await.ok().as_deref() != Some(expected.as_slice()) {
        return Ok(false);
      }
    } else if !same_file(source, &target).await? {
      return Ok(false);
    }
  }
  Ok(true)
}

async fn same_file(left: &Path, right: &Path) -> Result<bool> {
  let left = fs::metadata(left).await?;
  let right = match fs::metadata(right).await {
    Ok(metadata) => metadata,
    Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
    Err(error) => return Err(error.into()),
  };
  #[cfg(unix)]
  {
    use std::os::unix::fs::MetadataExt;
    Ok(left.dev() == right.dev() && left.ino() == right.ino())
  }
  #[cfg(not(unix))]
  Ok(left.len() == right.len())
}

fn replace_version(title: &str, version: &str) -> Option<String> {
  for (start, _) in title.match_indices('v').rev() {
    if start > 0
      && (title.as_bytes()[start - 1].is_ascii_alphanumeric()
        || matches!(title.as_bytes()[start - 1], b'_' | b'.'))
    {
      continue;
    }
    let end = start
      + 1
      + title[start + 1..]
        .bytes()
        .take_while(|c| c.is_ascii_digit() || *c == b'.')
        .count();
    let candidate = &title[start + 1..end];
    let parts: Vec<_> = candidate.split('.').collect();
    if !(2..=3).contains(&parts.len())
      || parts
        .iter()
        .any(|part| part.is_empty() || !part.bytes().all(|c| c.is_ascii_digit()))
    {
      continue;
    }
    let mut tail = &title[end..];
    while tail.starts_with("</") {
      let close = tail.find('>')?;
      tail = &tail[close + 1..];
    }
    if tail.is_empty() {
      return Some(format!("{}v{}{}", &title[..start], version, &title[end..]));
    }
  }
  None
}

fn err(message: impl Into<Box<dyn Error + Send + Sync>>) -> Box<dyn Error + Send + Sync> {
  message.into()
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn motd_replaces_terminal_version_without_touching_source() {
    let source = b"line1 = \"<gradient>Hello v2.1.0</gradient>\" # keep\nline2 = \"v9.9\"\n";
    let rendered = render_motd(source, "3.4.5").unwrap();
    assert_eq!(
      String::from_utf8(rendered).unwrap(),
      "line1 = \"<gradient>Hello v3.4.5</gradient>\" # keep\nline2 = \"v9.9\"\n"
    );
    assert!(std::str::from_utf8(source).unwrap().contains("v2.1.0"));
  }

  #[test]
  fn motd_appends_version_when_absent_and_is_idempotent() {
    let once = render_motd(b"  line1 = \"Hello\"\r\n", "1.2.3").unwrap();
    let twice = render_motd(&once, "1.2.3").unwrap();
    assert_eq!(once, twice);
    assert_eq!(once, b"  line1 = \"Hello <red>v1.2.3\"\r\n");
  }

  #[test]
  fn paths_cannot_escape_stage() {
    for path in [
      "../x",
      "/x",
      "files//x",
      "files/./x",
      "files\\x",
      "files/x\n",
    ] {
      assert!(safe_relative(path).is_err(), "accepted {path:?}");
    }
    assert!(safe_relative("files/Proxy/server.jar").is_ok());
  }

  #[tokio::test]
  async fn retries_transient_release_downloads_but_not_denied_downloads() {
    use std::sync::{
      Arc,
      atomic::{AtomicUsize, Ordering},
    };

    let attempts = Arc::new(AtomicUsize::new(0));
    let counter = attempts.clone();
    let app = axum::Router::new()
      .route(
        "/object",
        axum::routing::get(move || {
          let first = counter.fetch_add(1, Ordering::Relaxed) == 0;
          async move {
            if first {
              (StatusCode::SERVICE_UNAVAILABLE, "")
            } else {
              (StatusCode::OK, "jar")
            }
          }
        }),
      )
      .route(
        "/denied",
        axum::routing::get(|| async { StatusCode::FORBIDDEN }),
      );
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
      .await
      .unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let directory = tempfile::tempdir().unwrap();
    let object = Object {
      sha256: hex::encode(Sha256::digest(b"jar")),
      size: 3,
      object_key: String::new(),
    };
    let client = Client::new();
    let target = directory.path().join("verified");
    download(
      &client,
      &format!("http://{address}/object"),
      &object,
      &target,
    )
    .await
    .unwrap();
    assert_eq!(attempts.load(Ordering::Relaxed), 2);
    assert_eq!(fs::read(&target).await.unwrap(), b"jar");
    let denied = directory.path().join("denied");
    let error = download(
      &client,
      &format!("http://{address}/denied?signature=test-secret"),
      &object,
      &denied,
    )
    .await
    .unwrap_err();
    assert!(!transient_download(error.as_ref()));
    assert!(error.to_string().contains("403"));
    assert!(!error.to_string().contains("test-secret"));
    assert!(!denied.exists());
    server.abort();
  }

  #[tokio::test]
  async fn staging_is_idempotent_and_leaves_no_temporary_tree() {
    #[cfg(unix)]
    use std::os::unix::fs::MetadataExt;

    let temp = tempfile::tempdir().unwrap();
    let base = temp.path();
    let object = base.join("object");
    fs::write(&object, b"jar").await.unwrap();
    let manifest = Manifest {
      id: Uuid::nil(),
      version: "1.2.3".into(),
      configs: BTreeMap::from([("cores.json".into(), serde_json::json!({}))]),
      objects: BTreeMap::from([(
        "depend/core.jar".into(),
        Object {
          sha256: hex::encode(Sha256::digest(b"jar")),
          size: 3,
          object_key: String::new(),
        },
      )]),
      postgres: Postgres {
        host: "db".into(),
        port: 5432,
        username: "u".into(),
        password: "p".into(),
        ssh: None,
      },
      secret_salt: None,
    };
    let targets = BTreeMap::from([("depend/core.jar".into(), object)]);
    let destination = base.join("release");
    build_tree(base, &destination, &manifest, &targets)
      .await
      .unwrap();
    let before = fs::metadata(destination.join("depend/core.jar"))
      .await
      .unwrap();
    build_tree(base, &destination, &manifest, &targets)
      .await
      .unwrap();
    let after = fs::metadata(destination.join("depend/core.jar"))
      .await
      .unwrap();
    #[cfg(unix)]
    assert_eq!(before.ino(), after.ino());
    assert_eq!(std::fs::read_dir(base).unwrap().count(), 2);
  }
}
