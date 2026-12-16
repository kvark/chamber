//! Which agent host launched this chamber process.

use anyhow::{Result, bail};

use crate::antigravity::Agy;
use crate::claude::Session;
use crate::util::{exe_name, parent_pid};

pub enum Host {
    Claude(Session),
    Antigravity(Agy),
    /// A terminal (`chamber send`/`ask`) or an MCP host chamber can't push into.
    Detached {
        kind: &'static str,
    },
}

impl Host {
    pub fn kind(&self) -> &'static str {
        match self {
            Host::Claude(_) => "claude",
            Host::Antigravity(_) => "antigravity",
            Host::Detached { kind } => kind,
        }
    }

    /// The prefix of default agent names.
    pub fn short(&self) -> &'static str {
        match self {
            Host::Claude(_) => "claude",
            Host::Antigravity(_) => "agy",
            Host::Detached { kind } => kind,
        }
    }

    /// Walks up from our parent: the nearest Claude Code session (`CLAUDE_PID`)
    /// or agy process wins. Environment alone can't tell, because an agy
    /// started from a Claude Code shell inherits that session's variables.
    pub fn detect(forced: Option<&str>) -> Result<Host> {
        let ppid = std::os::unix::process::parent_id();
        match forced {
            Some("claude") => return Ok(Host::Claude(Session::from_env())),
            Some("antigravity" | "agy") => return Ok(Host::Antigravity(Agy::new(ppid))),
            Some("none" | "other") => return Ok(Host::Detached { kind: "other" }),
            Some(other) => bail!("unknown host {other:?}; use claude, antigravity or none"),
            None => {}
        }
        let claude = claude_pid();
        let mut pid = ppid;
        for _ in 0..8 {
            if pid <= 1 {
                break;
            }
            if Some(pid) == claude {
                return Ok(Host::Claude(Session::from_env()));
            }
            if exe_name(pid).is_some_and(|n| n == "agy" || n.starts_with("antigravity")) {
                return Ok(Host::Antigravity(Agy::new(pid)));
            }
            match parent_pid(pid) {
                Some(p) => pid = p,
                None => break,
            }
        }
        if std::env::var_os("CLAUDE_CODE_MESSAGING_SOCKET").is_some() {
            return Ok(Host::Claude(Session::from_env()));
        }
        Ok(Host::Detached { kind: "other" })
    }
}

fn claude_pid() -> Option<u32> {
    std::env::var("CLAUDE_PID").ok()?.parse().ok()
}
