//! The shared, on-disk directory of agents on this machine.
//!
//! Layout under the chamber directory (mode 0700, owned by the user):
//!   agents/<id>.json   one record per reachable agent
//!   s/<pid>.sock       the inbox socket of each chamber process
//!   lock               flock'd while names are handed out

use anyhow::{Context, Result, anyhow, bail};
use serde::{Deserialize, Serialize};
use std::fs::{self, DirBuilder, OpenOptions};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};

use crate::util::{pid_alive, uid};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentRecord {
    pub id: String,
    pub name: String,
    /// `claude`, `antigravity`, `cli` or `other`.
    pub kind: String,
    pub cwd: String,
    /// The chamber process that hosts this agent's inbox.
    pub pid: u32,
    pub socket: PathBuf,
    /// Whether messages can be pushed into this agent.
    pub reachable: bool,
    /// Why the agent can't be reached, when it can't.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    pub since: u64,
}

pub struct Registry {
    root: PathBuf,
}

pub struct Lock(#[allow(dead_code)] fs::File);

impl Registry {
    pub fn open() -> Result<Self> {
        let root = if let Some(dir) = std::env::var_os("CHAMBER_DIR") {
            PathBuf::from(dir)
        } else if let Some(run) =
            std::env::var_os("XDG_RUNTIME_DIR").filter(|d| Path::new(d).is_dir())
        {
            PathBuf::from(run).join("chamber")
        } else {
            PathBuf::from(format!("/tmp/chamber-{}", uid()))
        };
        for dir in [root.clone(), root.join("agents"), root.join("s")] {
            ensure_private_dir(&dir)?;
        }
        Ok(Self { root })
    }

    pub fn socket_path(&self, pid: u32) -> PathBuf {
        self.root.join("s").join(format!("{pid}.sock"))
    }

    fn record_path(&self, id: &str) -> PathBuf {
        self.root.join("agents").join(format!("{id}.json"))
    }

    /// Serializes name allocation between chamber processes.
    pub fn lock(&self) -> Result<Lock> {
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .mode(0o600)
            .open(self.root.join("lock"))
            .context("opening the registry lock")?;
        if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX) } != 0 {
            bail!("locking the registry: {}", std::io::Error::last_os_error());
        }
        Ok(Lock(file))
    }

    /// Live agents, sorted by name. Records of dead processes are removed.
    pub fn list(&self) -> Vec<AgentRecord> {
        let mut out = Vec::new();
        let Ok(entries) = fs::read_dir(self.root.join("agents")) else {
            return out;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.extension().and_then(|e| e.to_str()) != Some("json") {
                continue;
            }
            let Ok(rec) = fs::read(&path)
                .map_err(anyhow::Error::from)
                .and_then(|b| serde_json::from_slice::<AgentRecord>(&b).map_err(Into::into))
            else {
                continue; // being written, or not ours
            };
            if pid_alive(rec.pid) && rec.socket.exists() {
                out.push(rec);
            } else {
                let _ = fs::remove_file(&path);
            }
        }
        out.sort_by(|a, b| a.name.cmp(&b.name));
        out
    }

    pub fn write(&self, rec: &AgentRecord) -> Result<()> {
        let path = self.record_path(&rec.id);
        let tmp = path.with_extension("tmp");
        let body = serde_json::to_vec_pretty(rec)?;
        let mut f = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .mode(0o600)
            .open(&tmp)?;
        std::io::Write::write_all(&mut f, &body)?;
        fs::rename(&tmp, &path)?;
        Ok(())
    }

    pub fn remove(&self, id: &str) {
        let _ = fs::remove_file(self.record_path(id));
    }

    /// A name not used by any live agent: `base`, else `base-2`, `base-3`, …
    /// Call with the lock held.
    pub fn unique_name(&self, base: &str) -> String {
        let taken: Vec<String> = self.list().into_iter().map(|r| r.name).collect();
        if !taken.iter().any(|n| n == base) {
            return base.to_string();
        }
        (2..)
            .map(|i| format!("{base}-{i}"))
            .find(|n| !taken.contains(n))
            .expect("unbounded")
    }

    /// Finds a live agent by name, or by id.
    pub fn resolve(&self, to: &str) -> Result<AgentRecord> {
        let all = self.list();
        if let Some(rec) = all
            .iter()
            .find(|r| r.name == to)
            .or_else(|| all.iter().find(|r| r.id == to))
        {
            return Ok(rec.clone());
        }
        let names: Vec<&str> = all.iter().map(|r| r.name.as_str()).collect();
        Err(anyhow!(
            "no agent named \"{to}\" is connected. Connected: {}",
            if names.is_empty() {
                "none".to_string()
            } else {
                names.join(", ")
            }
        ))
    }
}

fn ensure_private_dir(path: &Path) -> Result<()> {
    match DirBuilder::new().mode(0o700).create(path) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(e) => return Err(e).with_context(|| format!("creating {}", path.display())),
    }
    let md = fs::symlink_metadata(path).with_context(|| format!("checking {}", path.display()))?;
    if !md.is_dir() {
        bail!("{} is not a directory", path.display());
    }
    if md.uid() != uid() {
        bail!(
            "{} belongs to another user; set CHAMBER_DIR to a directory of your own",
            path.display()
        );
    }
    if md.mode() & 0o077 != 0 {
        bail!(
            "{} is open to other users; run chmod 700 on it",
            path.display()
        );
    }
    Ok(())
}
