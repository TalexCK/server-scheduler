use std::{
  fmt,
  io::{self, Write},
  net::Ipv4Addr,
  path::{Path, PathBuf},
  process::Stdio,
  time::Duration,
};

use serde::{Deserialize, Serialize};
use tokio::{
  io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
  net::TcpStream,
  process::{Child, Command},
  sync::oneshot,
  task::JoinHandle,
  time::{sleep, timeout},
};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(8);
const RETRY_DELAY: Duration = Duration::from_secs(5);

#[derive(Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Spec {
  host: String,
  port: u16,
  username: String,
  remote_port: u16,
  host_key: String,
  private_key: String,
}

impl fmt::Debug for Spec {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("SshTunnel").finish_non_exhaustive()
  }
}

impl Spec {
  pub(crate) fn validate(&self, database_host: &str, local_port: u16) -> io::Result<()> {
    if database_host != "127.0.0.1"
      || local_port < 1024
      || self.port == 0
      || self.remote_port == 0
      || !self
        .host
        .starts_with(|c: char| c.is_ascii_alphanumeric() || c == ':')
      || !self
        .host
        .bytes()
        .all(|c| c.is_ascii_alphanumeric() || b".:-".contains(&c))
      || !self
        .username
        .starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
      || !self
        .username
        .bytes()
        .all(|c| c.is_ascii_alphanumeric() || b"_-".contains(&c))
      || !self
        .host_key
        .strip_prefix("ssh-ed25519 ")
        .is_some_and(|key| {
          !key.is_empty()
            && key
              .bytes()
              .all(|c| c.is_ascii_alphanumeric() || b"+/=".contains(&c))
        })
      || !self
        .private_key
        .starts_with("-----BEGIN OPENSSH PRIVATE KEY-----\n")
      || !self
        .private_key
        .ends_with("\n-----END OPENSSH PRIVATE KEY-----\n")
    {
      return Err(io::Error::other("invalid managed PostgreSQL SSH settings"));
    }
    Ok(())
  }
}

struct Connection {
  spec: Spec,
  local_port: u16,
  files: tempfile::TempDir,
}

impl Connection {
  fn new(spec: Spec, local_port: u16) -> io::Result<Self> {
    let mut builder = tempfile::Builder::new();
    builder.prefix("minigames-pg-");
    #[cfg(unix)]
    {
      use std::os::unix::fs::PermissionsExt;
      builder.permissions(std::fs::Permissions::from_mode(0o700));
    }
    let files = builder.tempdir_in("/tmp")?;
    let mut options = std::fs::OpenOptions::new();
    options.create_new(true).write(true);
    #[cfg(unix)]
    {
      use std::os::unix::fs::OpenOptionsExt;
      options.mode(0o600);
    }
    options
      .open(files.path().join("identity"))?
      .write_all(spec.private_key.as_bytes())?;
    writeln!(
      options.open(files.path().join("known-hosts"))?,
      "minigames-postgres {}",
      spec.host_key
    )?;
    Ok(Self {
      spec,
      local_port,
      files,
    })
  }

  fn path(&self, name: &str) -> PathBuf {
    self.files.path().join(name)
  }

  async fn connect(&self, ssh: &Path) -> io::Result<Child> {
    let mut command = Command::new(ssh);
    command
      .args([
        "-NT",
        "-F",
        "/dev/null",
        "-oBatchMode=yes",
        "-oIdentitiesOnly=yes",
        "-oIdentityAgent=none",
        "-oPreferredAuthentications=publickey",
        "-oStrictHostKeyChecking=yes",
        "-oHostKeyAlgorithms=ssh-ed25519",
        "-oGlobalKnownHostsFile=/dev/null",
        "-oHostKeyAlias=minigames-postgres",
        "-oUpdateHostKeys=no",
        "-oExitOnForwardFailure=yes",
        "-oConnectTimeout=7",
        "-oServerAliveInterval=15",
        "-oServerAliveCountMax=2",
        "-oPermitLocalCommand=yes",
        "-oLocalCommand=printf 'ready\\n'",
      ])
      .arg(format!(
        "-oUserKnownHostsFile={}",
        self.path("known-hosts").display()
      ))
      .arg("-i")
      .arg(self.path("identity"))
      .arg("-L")
      .arg(format!(
        "127.0.0.1:{}:127.0.0.1:{}",
        self.local_port, self.spec.remote_port
      ))
      .arg("-p")
      .arg(self.spec.port.to_string())
      .arg("-l")
      .arg(&self.spec.username)
      .arg("--")
      .arg(&self.spec.host)
      .stdin(Stdio::null())
      .stdout(Stdio::piped())
      .kill_on_drop(true);
    #[cfg(target_os = "linux")]
    {
      let parent = std::process::id() as libc::pid_t;
      // Do not leave a bound listener behind if the daemon is killed.
      unsafe {
        command.pre_exec(move || {
          if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL, 0, 0, 0) == -1 {
            return Err(io::Error::last_os_error());
          }
          if libc::getppid() != parent {
            return Err(io::Error::other("Scheduler exited before SSH start"));
          }
          Ok(())
        });
      }
    }
    let mut child = command
      .spawn()
      .map_err(|error| io::Error::other(format!("could not start PostgreSQL SSH: {error}")))?;
    timeout(CONNECT_TIMEOUT, async {
      let mut reader = BufReader::new(child.stdout.take().expect("piped SSH stdout"));
      let mut ready = String::new();
      // OpenSSH runs LocalCommand after creating its local forwarding listener.
      reader.read_line(&mut ready).await?;
      if ready != "ready\n" {
        return Err(io::Error::other(
          "PostgreSQL SSH failed to open the forwarding port",
        ));
      }
      probe_database(self.local_port).await
    })
    .await
    .map_err(|_| io::Error::other("timed out opening PostgreSQL through SSH"))??;
    Ok(child)
  }
}

async fn probe_database(port: u16) -> io::Result<()> {
  let mut stream = TcpStream::connect((Ipv4Addr::LOCALHOST, port)).await?;
  // PostgreSQL SSLRequest; one byte confirms the remote service, without sending credentials.
  stream.write_all(&[0, 0, 0, 8, 4, 210, 22, 47]).await?;
  match stream.read_u8().await {
    Ok(b'S' | b'N') => Ok(()),
    _ => Err(io::Error::other("PostgreSQL did not answer through SSH")),
  }
}

pub(crate) struct Tunnel {
  stop: oneshot::Sender<()>,
  task: JoinHandle<()>,
}

impl Tunnel {
  pub(crate) async fn start(spec: Spec, local_port: u16) -> io::Result<Self> {
    let ssh =
      std::env::var_os("SHTECHCRAFT_SSH").map_or_else(|| PathBuf::from("ssh"), PathBuf::from);
    let connection = Connection::new(spec, local_port)?;
    let mut child = connection.connect(&ssh).await?;
    let (stop, mut stopping) = oneshot::channel();
    let task = tokio::spawn(async move {
      loop {
        tokio::select! {
            _ = &mut stopping => { let _ = child.kill().await; return; }
            _ = child.wait() => {}
        }
        tracing::warn!("PostgreSQL SSH tunnel disconnected; reconnecting");
        loop {
          tokio::select! {
              _ = &mut stopping => return,
              _ = sleep(RETRY_DELAY) => {}
          }
          match tokio::select! {
              _ = &mut stopping => return,
              result = connection.connect(&ssh) => result,
          } {
            Ok(reconnected) => {
              child = reconnected;
              break;
            }
            Err(error) => tracing::warn!(%error, "could not reconnect PostgreSQL SSH tunnel"),
          }
        }
      }
    });
    Ok(Self { stop, task })
  }

  pub(crate) async fn stop(self) {
    let _ = self.stop.send(());
    let _ = self.task.await;
  }
}

#[cfg(test)]
mod tests {
  use super::*;

  #[tokio::test]
  async fn checks_for_postgresql_bytes_not_just_an_open_port() {
    for reply in [b'S', b'N', b'X'] {
      let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
      let port = listener.local_addr().unwrap().port();
      let server = async {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = [0; 8];
        stream.read_exact(&mut request).await.unwrap();
        assert_eq!(request, [0, 0, 0, 8, 4, 210, 22, 47]);
        stream.write_u8(reply).await.unwrap();
      };
      let (result, ()) = tokio::join!(probe_database(port), server);
      assert_eq!(result.is_ok(), reply != b'X');
    }
  }
}
