use std::{collections::BTreeMap, path::Path, time::Duration};

use serde::Serialize;
use uuid::Uuid;

use crate::{manager::InstanceManager, protocol::InstanceState};

const MAX_SERVERS: usize = 200;
const MAX_LINES: usize = 100;
const MAX_LINE_BYTES: usize = 2_000;
const MAX_LOG_BYTES: usize = 4 * 1024 * 1024 - 64 * 1024;

#[derive(Serialize)]
struct Report {
  revision: Option<Uuid>,
  player_count: usize,
  servers: Vec<Server>,
  logs: BTreeMap<String, Vec<String>>,
  update: Option<Update>,
}

#[derive(Serialize)]
struct Server {
  server_id: String,
  state: &'static str,
}

#[derive(Serialize)]
struct Update {
  phase: String,
  completed: usize,
  total: usize,
}

pub fn spawn(root: &Path, manager: InstanceManager) {
  let root = root.to_path_buf();
  tokio::spawn(async move {
    let mut interval = tokio::time::interval(Duration::from_secs(30));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
      interval.tick().await;
      let report = collect(&root, &manager).await;
      let _ = crate::web_release::send_telemetry(&report).await;
    }
  });
}

async fn collect(root: &Path, manager: &InstanceManager) -> Report {
  let instances = manager
    .list()
    .await
    .into_iter()
    .take(MAX_SERVERS)
    .collect::<Vec<_>>();
  let players = manager.players().await;
  let player_ids = players
    .iter()
    .flat_map(|player| [player.uuid.to_string(), player.username.clone()])
    .map(|value| value.to_ascii_lowercase())
    .collect::<Vec<_>>();
  let mut logs = BTreeMap::new();
  let mut log_bytes = 0;
  for instance in &instances {
    let Ok(lines) = manager.logs(&instance.server_id, MAX_LINES).await else {
      continue;
    };
    let filtered = lines
      .into_iter()
      .filter_map(|line| filter_log_line(line, &player_ids))
      .take(MAX_LINES)
      .take_while(|line| {
        log_bytes += serde_json::to_vec(line).map_or(MAX_LOG_BYTES, |value| value.len());
        log_bytes <= MAX_LOG_BYTES
      })
      .collect::<Vec<_>>();
    if !filtered.is_empty() {
      logs.insert(instance.server_id.clone(), filtered);
    }
  }
  let update = manager.resources.status().await.and_then(|status| {
    matches!(
      status.phase.as_str(),
      "none" | "queued" | "running" | "waiting" | "complete" | "partial" | "failed"
    )
    .then_some(Update {
      phase: status.phase,
      completed: status.completed,
      total: status.total,
    })
  });
  Report {
    revision: applied_revision(root).await,
    player_count: players.len(),
    servers: instances
      .into_iter()
      .map(|instance| Server {
        server_id: instance.server_id,
        state: match instance.state {
          InstanceState::Starting => "starting",
          InstanceState::Ready => "ready",
          InstanceState::Stopping => "stopping",
          InstanceState::Exited => "exited",
          InstanceState::Failed => "failed",
        },
      })
      .collect(),
    logs,
    update,
  }
}

async fn applied_revision(root: &Path) -> Option<Uuid> {
  let value: serde_json::Value = serde_json::from_slice(
    &tokio::fs::read(root.join("state/db-release.json"))
      .await
      .ok()?,
  )
  .ok()?;
  Uuid::parse_str(value.get("id")?.as_str()?).ok()
}

fn filter_log_line(line: String, player_ids: &[String]) -> Option<String> {
  if line.contains(['\0', '\r', '\n']) {
    return None;
  }
  let lower = line.to_ascii_lowercase();
  let private = [
    "password",
    "passwd",
    "secret",
    "token",
    "bearer ",
    "authorization",
    "jdbc:",
    "postgres://",
    "logged in with entity id",
    "uuid of player",
    "joined the game",
    "left the game",
    "lost connection",
    "[chat]",
    "async chat thread",
    "issued server command",
    "discord",
    "qq:",
  ];
  if private.iter().any(|word| lower.contains(word))
    || player_ids
      .iter()
      .any(|value| !value.is_empty() && lower.contains(value))
    || looks_like_chat(&line)
    || line.split_whitespace().any(personal_token)
  {
    return None;
  }
  Some(truncate_utf16(line, MAX_LINE_BYTES))
}

fn looks_like_chat(line: &str) -> bool {
  line
    .split_once('<')
    .and_then(|(_, tail)| tail.split_once('>'))
    .is_some()
}

fn personal_token(token: &str) -> bool {
  let token = token.trim_matches(|c: char| {
    !c.is_ascii_alphanumeric() && c != '-' && c != '_' && c != '@' && c != '.'
  });
  token.contains('@')
    || (token.len() == 36
      && token.as_bytes().iter().enumerate().all(|(index, byte)| {
        matches!(index, 8 | 13 | 18 | 23) && *byte == b'-'
          || !matches!(index, 8 | 13 | 18 | 23) && byte.is_ascii_hexdigit()
      }))
    || (token.matches('.').count() == 3 && token.split('.').all(|part| part.parse::<u8>().is_ok()))
    || (token.len() >= 7 && token.bytes().all(|byte| byte.is_ascii_digit()))
}

fn truncate_utf16(line: String, limit: usize) -> String {
  let mut units = 0;
  let end = line.char_indices().find_map(|(index, character)| {
    units += character.len_utf16();
    (units > limit).then_some(index)
  });
  match end {
    Some(end) => line[..end].to_owned(),
    None => line,
  }
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn filters_private_logs_and_bounds_lines() {
    for private in [
      "[Server thread/INFO]: <Alice> hello",
      "Authorization: Bearer abc",
      "UUID of player Alice is 123e4567-e89b-12d3-a456-426614174000",
      "Alice joined the game",
      "contact alex@example.org",
      "connection from 192.168.1.2",
      "phone 13800138000",
    ] {
      assert!(
        filter_log_line(private.into(), &[]).is_none(),
        "leaked {private}"
      );
    }
    assert!(filter_log_line("[INFO]: Player Alice won".into(), &[String::from("alice")]).is_none());
    assert_eq!(
      filter_log_line("[Server thread/INFO]: Done (1.2s)!".into(), &[]).as_deref(),
      Some("[Server thread/INFO]: Done (1.2s)!")
    );
    assert_eq!(
      filter_log_line("界".repeat(2_001), &[])
        .unwrap()
        .encode_utf16()
        .count(),
      2_000
    );
    assert!(filter_log_line("line\rsecret".into(), &[]).is_none());
  }

  #[test]
  fn report_matches_upload_contract_without_player_identity() {
    let report = Report {
      revision: Some(Uuid::nil()),
      player_count: 2,
      servers: vec![Server {
        server_id: "Lobby".into(),
        state: "ready",
      }],
      logs: BTreeMap::from([("Lobby".into(), vec!["Done".into()])]),
      update: Some(Update {
        phase: "running".into(),
        completed: 1,
        total: 2,
      }),
    };
    assert_eq!(
      serde_json::to_value(report).unwrap(),
      serde_json::json!({
        "revision": Uuid::nil(), "player_count": 2,
        "servers": [{"server_id":"Lobby", "state":"ready"}],
        "logs": {"Lobby":["Done"]},
        "update": {"phase":"running", "completed":1, "total":2}
      })
    );
  }
}
