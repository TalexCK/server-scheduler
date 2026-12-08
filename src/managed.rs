//! Production lifecycle for releases provisioned by the Web API.
use std::{
  collections::{BTreeMap, BTreeSet},
  io::{self, Write},
  path::{Path, PathBuf},
  process::{Command as ProcessCommand, Stdio},
  sync::Arc,
  time::Duration,
};

use clap::Subcommand;
use serde::{Deserialize, Serialize};
use serde_json::json;
use uuid::Uuid;

use crate::{
  client::SchedulerClient,
  config::{LoadedConfig, SchedulerConfig, ServerDefinition},
  deployment,
  manager::required_server,
  protocol::InstanceState,
  resources::{UpdateLock, UpdateStatus},
  web_release::{self, Staged},
};

type Result<T, E = Box<dyn std::error::Error>> = std::result::Result<T, E>;

#[derive(Debug, Subcommand)]
pub enum Command {
  Start,
  Stop,
  Check,
  Update {
    #[arg(long)]
    expected_release: Option<Uuid>,
    #[arg(long)]
    background: bool,
  },
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
struct Applied {
  id: Uuid,
  version: String,
}

pub fn is_managed(root: &Path) -> bool {
  root.join("state/web-release-mode").is_file()
}

pub fn runtime_root(config: &LoadedConfig) -> Option<&Path> {
  let root = config.file.parent()?.parent()?;
  (config.file == runtime_config(root) && is_managed(root)).then_some(root)
}

fn runtime_config(root: &Path) -> PathBuf {
  root.join("database/runtime-config.json")
}
fn applied_path(root: &Path) -> PathBuf {
  root.join("state/db-release.json")
}
fn salt_path(root: &Path) -> PathBuf {
  root.join("database/release-secret-salt")
}

fn write_private(path: &Path, contents: &[u8]) -> io::Result<()> {
  let parent = path
    .parent()
    .ok_or_else(|| io::Error::other("missing file parent"))?;
  std::fs::create_dir_all(parent)?;
  let temp = parent.join(format!(".write-{}", Uuid::new_v4()));
  let result = (|| {
    let mut options = std::fs::OpenOptions::new();
    options.create_new(true).write(true);
    #[cfg(unix)]
    {
      use std::os::unix::fs::OpenOptionsExt;
      options.mode(0o600);
    }
    let mut file = options.open(&temp)?;
    file.write_all(contents)?;
    std::fs::rename(&temp, path)
  })();
  if result.is_err() {
    let _ = std::fs::remove_file(&temp);
  }
  result
}

fn read_optional(path: &Path) -> io::Result<Option<Vec<u8>>> {
  match std::fs::read(path) {
    Ok(bytes) => Ok(Some(bytes)),
    Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
    Err(error) => Err(error),
  }
}

fn restore(path: &Path, old: Option<&[u8]>) -> io::Result<()> {
  if let Some(bytes) = old {
    return write_private(path, bytes);
  }
  match std::fs::remove_file(path) {
    Ok(()) => Ok(()),
    Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
    Err(error) => Err(error),
  }
}

fn root() -> io::Result<PathBuf> {
  let root = std::env::var_os("SHTECHCRAFT_ROOT")
    .map(PathBuf::from)
    .map_or_else(std::env::current_dir, Ok)?;
  std::fs::create_dir_all(&root)?;
  root.canonicalize()
}

pub fn spawn_update(root: &Path, expected: Option<Uuid>) -> io::Result<()> {
  let log = root.join("logs/update.log");
  std::fs::create_dir_all(root.join("logs"))?;
  let output = std::fs::OpenOptions::new()
    .create(true)
    .append(true)
    .open(log)?;
  let mut command = ProcessCommand::new(std::env::current_exe()?);
  command
    .args(["deployment", "update"])
    .env("SHTECHCRAFT_ROOT", root)
    .stdin(Stdio::null())
    .stdout(output.try_clone()?)
    .stderr(output);
  if let Some(id) = expected {
    command.arg("--expected-release").arg(id.to_string());
  }
  #[cfg(unix)]
  {
    use std::os::unix::process::CommandExt;
    command.process_group(0);
  }
  let mut child = command.spawn()?;
  std::thread::spawn(move || {
    let _ = child.wait();
  });
  Ok(())
}

pub async fn run(command: Command) -> Result<()> {
  let root = root()?;
  std::fs::create_dir_all(root.join("state"))?;
  match command {
    Command::Update {
      expected_release,
      background: true,
    } => Ok(spawn_update(&root, expected_release)?),
    Command::Start => apply(&root, None, true).await,
    Command::Update {
      expected_release,
      background: false,
    } => apply(&root, expected_release, false).await,
    Command::Stop => {
      let _lock =
        UpdateLock::acquire(&root.join("state/web-update.lock")).map_err(io::Error::other)?;
      crate::stop_scheduler(&LoadedConfig::load(runtime_config(&root)).await?).await
    }
    Command::Check => {
      let applied = std::fs::read(applied_path(&root))?;
      let _: Applied = serde_json::from_slice(&applied)?;
      let config = LoadedConfig::load(runtime_config(&root)).await?;
      if !config
        .resolve(&config.value.paths.resources)
        .join("current.json")
        .is_file()
      {
        return Err(io::Error::other("no prepared release in the resource cache").into());
      }
      println!("{}", String::from_utf8(applied)?);
      Ok(())
    }
  }
}

fn publish_status(root: &Path, status: &UpdateStatus) -> Result<()> {
  let mut status = serde_json::to_value(status)?;
  status["pid"] = json!(std::process::id());
  write_private(
    &root.join("state/update.json"),
    &serde_json::to_vec(&status)?,
  )?;
  Ok(())
}

async fn apply(root: &Path, expected: Option<Uuid>, start: bool) -> Result<()> {
  let _lock = UpdateLock::acquire(&root.join("state/web-update.lock")).map_err(io::Error::other)?;
  let mut status = UpdateStatus {
    id: Uuid::new_v4().to_string(),
    phase: "running".into(),
    completed: 0,
    total: 1,
    message: "Reading the approved Web release".into(),
    revision: None,
  };
  publish_status(root, &status)?;
  let result = apply_release(root, expected, start, &mut status).await;
  status.phase = if result.is_ok() { "complete" } else { "failed" }.into();
  status.message = result
    .as_ref()
    .map_or_else(|e| e.to_string(), |_| "Approved release prepared".into());
  publish_status(root, &status)?;
  result
}

fn generated_config(
  root: &Path,
  staged: &Staged,
  old: Option<&LoadedConfig>,
) -> Result<SchedulerConfig> {
  let source = &staged.source;
  let cache = root
    .join("cache/web-deployments")
    .join(format!("{}-{}", staged.id, staged.version));
  let java21 = std::env::var_os("SHTECHCRAFT_JAVA21_HOME")
    .map(PathBuf::from)
    .ok_or_else(|| io::Error::other("Java 21 home is not configured"))?;
  let java25 = std::env::var_os("SHTECHCRAFT_JAVA25_HOME")
    .map(PathBuf::from)
    .ok_or_else(|| io::Error::other("Java 25 home is not configured"))?;
  let value = json!({
    "api": old.map(|c| json!(c.value.api)).unwrap_or_else(|| json!({"port":25566,"token":Uuid::new_v4().simple().to_string()})),
    "bridge": old.map(|c| json!(c.value.bridge)).unwrap_or_else(|| json!({"token":Uuid::new_v4().simple().to_string()})),
    "ports": old.map(|c| json!(c.value.ports)).unwrap_or_else(|| json!({"velocity":25565,"start":50001,"end":65535})),
    "postgresql": {"mode":"managed","environment":"production","home":"","host":staged.postgres.host,
      "port":staged.postgres.port,"username":staged.postgres.username,"password":staged.postgres.password},
    "java": {"21_home":java21,"25_home":java25},
    "paths": {"manifests":source,"files":source.join("files"),"servers":source.join("servers"),
      "cores":cache.join("cores"),"plugins":cache.join("plugins"),"mods":cache.join("mods"),"worlds":cache.join("worlds"),
      "resources":cache,"resource_objects":root.join("cache/resource-objects"),"dependencies":root.join("cache/dependencies"),"runtime":root.join(".runtime"),
      "saves":old.map_or_else(||root.join("saves"),|c|c.resolve(&c.value.paths.saves)),
      "network":root.join("network"),"logs":root.join("logs"),"scheduler_log":root.join("logs/scheduler.log"),
      "pid_file":root.join("state/scheduler.pid")}
  });
  Ok(serde_json::from_value(value)?)
}

async fn apply_release(
  root: &Path,
  expected: Option<Uuid>,
  start: bool,
  status: &mut UpdateStatus,
) -> Result<()> {
  let active = runtime_config(root);
  let old_bytes = read_optional(&active)?;
  let old = if old_bytes.is_some() {
    Some(LoadedConfig::load(&active).await?)
  } else {
    None
  };
  let old_salt = read_optional(&salt_path(root))?;
  let old_applied = read_optional(&applied_path(root))?;
  let old_client = old.as_ref().map(SchedulerClient::new).transpose()?;
  let running = match &old_client {
    Some(client) => client.healthy().await,
    None => false,
  };
  if start && running {
    return Err(io::Error::other("scheduler is already running").into());
  }

  let staged = web_release::stage(root, expected)
    .await
    .map_err(io::Error::other)?;
  let applied = Applied {
    id: staged.id,
    version: staged.version.clone(),
  };
  status.revision = Some(staged.id.to_string());
  let mut value = generated_config(root, &staged, old.as_ref())?;
  value.postgresql.ssh = staged.postgres.ssh.clone();
  let bytes = serde_json::to_vec(&value)?;
  let salt = staged.secret_salt.as_deref().map(str::as_bytes);
  if running
    && old_bytes.as_deref() == Some(&bytes)
    && old_salt.as_deref() == salt
    && old_applied
      .as_deref()
      .and_then(|b| serde_json::from_slice::<Applied>(b).ok())
      .as_ref()
      == Some(&applied)
  {
    status.completed = status.total;
    return Ok(());
  }

  // Build in a release-specific cache. The running daemon continues to use its old cache.
  let prepare = value.paths.resources.join("prepare-config.json");
  let public_prepare = if value.postgresql.ssh.take().is_some() {
    Some(serde_json::to_vec(&value)?)
  } else {
    None
  };
  write_private(&prepare, public_prepare.as_deref().unwrap_or(&bytes))?;
  let preparation = async {
    let config = Arc::new(LoadedConfig::load(&prepare).await?);
    let mut source = (*config).clone();
    source.generation = Some(staged.source.clone());
    let ids = source.server_ids().await?;
    status.total = ids.len();
    for id in ids {
      status.message = format!("Preparing {id}");
      publish_status(root, status)?;
      deployment::prepare(config.clone(), &id, false)
        .await
        .map_err(io::Error::other)?;
      status.completed += 1;
    }
    Ok::<_, Box<dyn std::error::Error>>(())
  }
  .await;
  let _ = std::fs::remove_file(&prepare);
  preparation?;

  let can_hot_reload = running
    && old
      .as_ref()
      .is_some_and(|previous| previous.value.postgresql == value.postgresql);
  let mut active_ids = BTreeSet::new();
  if running && !can_hot_reload {
    let client = old_client.as_ref().unwrap();
    while !client.players().await?.is_empty() {
      status.phase = "waiting".into();
      status.message =
        "Waiting for all players to leave before applying the approved release".into();
      publish_status(root, status)?;
      tokio::time::sleep(Duration::from_secs(10)).await;
    }
    active_ids = client
      .list()
      .await?
      .into_iter()
      .filter(|instance| instance.state.active())
      .map(|instance| instance.server_id)
      .collect();
  }
  web_release::verify_current(staged.id, &staged.version)
    .await
    .map_err(io::Error::other)?;
  status.phase = "running".into();
  status.message = "Applying the approved release".into();
  publish_status(root, status)?;
  if running && !can_hot_reload {
    crate::stop_scheduler(old.as_ref().unwrap()).await?;
  }

  let marker = root.join("state/web-release-mode");
  let release_mode = root.join("state/release-mode");
  let had_marker = marker.exists();
  let had_release_mode = release_mode.exists();
  let result = async {
    write_private(&active, &bytes)?;
    restore(&salt_path(root), salt)?;
    write_private(&marker, b"")?;
    write_private(&release_mode, b"")?;
    if can_hot_reload {
      old_client.as_ref().unwrap().reload().await?;
    } else if start || running {
      let config = LoadedConfig::load(&active).await?;
      boot(&config, staged.secret_salt.as_deref(), &active_ids).await?;
    }
    write_private(&applied_path(root), &serde_json::to_vec(&applied)?)?;
    Ok::<_, Box<dyn std::error::Error>>(())
  }
  .await;
  if let Err(error) = result {
    if !can_hot_reload {
      if let Ok(config) = LoadedConfig::load(&active).await {
        let client = SchedulerClient::new(&config)?;
        if client.healthy().await {
          crate::stop_scheduler(&config).await?;
        }
      }
    }
    restore(&active, old_bytes.as_deref())?;
    restore(&salt_path(root), old_salt.as_deref())?;
    if !had_marker {
      restore(&marker, None)?;
    }
    if !had_release_mode {
      restore(&release_mode, None)?;
    }
    if running && !can_hot_reload {
      let salt = old_salt.as_deref().map(std::str::from_utf8).transpose()?;
      if let Err(recovery) = boot(&LoadedConfig::load(&active).await?, salt, &active_ids).await {
        return Err(
          io::Error::other(format!(
            "release failed: {error}; previous release did not recover: {recovery}"
          ))
          .into(),
        );
      }
    }
    return Err(error);
  }
  Ok(())
}

fn relaunchable_after_update(definition: &ServerDefinition) -> bool {
  !definition
    .gamevoting
    .as_ref()
    .is_some_and(|game| game.solo)
}

fn plan_boot_targets(
  definitions: impl IntoIterator<Item = (String, ServerDefinition)>,
  previously_active: &BTreeSet<String>,
) -> (BTreeMap<String, u64>, Vec<String>) {
  let mut required = BTreeMap::new();
  let mut manual = Vec::new();
  for (id, definition) in definitions {
    let auto = required_server(&definition);
    if auto || (previously_active.contains(&id) && relaunchable_after_update(&definition)) {
      required.insert(id.clone(), definition.startup_timeout_seconds);
      if !auto {
        manual.push(id);
      }
    }
  }
  (required, manual)
}

async fn boot(
  config: &LoadedConfig,
  salt: Option<&str>,
  previously_active: &BTreeSet<String>,
) -> Result<()> {
  let mut definitions = Vec::new();
  for id in config.server_ids().await? {
    let definition = config.load_server(&id).await?;
    definitions.push((id, definition));
  }
  let (mut required, manual) = plan_boot_targets(definitions, previously_active);
  crate::start_background_with_salt(config, salt).await?;
  let client = SchedulerClient::new(config)?;
  for id in manual {
    client.launch(&id, Vec::new()).await?;
  }
  let started = tokio::time::Instant::now();
  loop {
    for instance in client.list().await? {
      if required.contains_key(&instance.server_id) {
        match instance.state {
          InstanceState::Ready => {
            required.remove(&instance.server_id);
          }
          InstanceState::Failed | InstanceState::Exited => {
            return Err(
              io::Error::other(format!(
                "{} exited before Bridge readiness; see {}",
                instance.server_id,
                instance.log_file.display()
              ))
              .into(),
            );
          }
          _ => (),
        }
      }
    }
    if required.is_empty() {
      return Ok(());
    }
    if let Some((id, _)) = required
      .iter()
      .find(|(_, timeout)| started.elapsed().as_secs() > timeout.saturating_add(30))
    {
      return Err(io::Error::other(format!("{id} timed out before Bridge readiness")).into());
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
  }
}

#[cfg(test)]
mod tests {
  use super::*;

  fn server_def(autostart: bool, gamevoting: Option<serde_json::Value>) -> ServerDefinition {
    serde_json::from_value(json!({
      "core": {
        "kind": "fabric",
        "minecraft_version": "26.2",
        "jar": "fabric-server-launch.jar",
        "java": "25"
      },
      "memory": {
        "initial_mib": 1024,
        "maximum_mib": 2048
      },
      "autostart": autostart,
      "gamevoting": gamevoting
    }))
    .expect("valid server definition")
  }

  #[test]
  fn plan_boot_targets_skips_on_demand_and_player_world_solo_servers() {
    let definitions = vec![
      ("Lobby".into(), server_def(true, None)),
      (
        "AlwaysSolo".into(),
        server_def(
          false,
          Some(json!({
            "id": "always_solo",
            "name": "Always Solo",
            "material": "STONE",
            "solo": true,
            "solo_mode": "shared",
            "solo_startup": "always"
          })),
        ),
      ),
      (
        "Bingo".into(),
        server_def(
          false,
          Some(json!({
            "id": "bingo",
            "name": "Bingo",
            "material": "FILLED_MAP",
            "solo": true,
            "solo_mode": "shared",
            "solo_startup": "on_demand"
          })),
        ),
      ),
      (
        "Terrace".into(),
        server_def(
          false,
          Some(json!({
            "id": "terrace_2",
            "name": "Terrace 2",
            "material": "MOSS_BLOCK",
            "solo": true,
            "solo_mode": "player_world",
            "solo_startup": "on_demand"
          })),
        ),
      ),
      (
        "Bedwars".into(),
        server_def(
          false,
          Some(json!({
            "id": "bedwars",
            "name": "Bedwars",
            "material": "RED_BED",
            "solo": false
          })),
        ),
      ),
    ];

    let previously_active = BTreeSet::from([
      "Lobby".into(),
      "Bingo".into(),
      "Terrace".into(),
      "Bedwars".into(),
    ]);
    let (required, manual) = plan_boot_targets(definitions, &previously_active);

    assert!(required.contains_key("Lobby"));
    assert!(required.contains_key("AlwaysSolo"));
    assert!(required.contains_key("Bedwars"));
    assert!(!required.contains_key("Bingo"));
    assert!(!required.contains_key("Terrace"));
    assert_eq!(manual, vec!["Bedwars".to_string()]);
  }
}
