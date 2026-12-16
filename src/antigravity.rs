//! Pushing into Antigravity (`agy`) conversations.
//!
//! agy runs its language server in-process and spawns MCP servers as its own
//! children, one per agy process, shared by all of its conversations. It gives
//! them none of the `ANTIGRAVITY_*` variables its shell commands get, so
//! chamber finds what it needs itself:
//!
//! * the conversations: agy holds an open, flock'd
//!   `~/.gemini/antigravity-cli/presence/<conversation-id>.lock` for each
//!   conversation it has loaded; chamber reads them from `/proc/<agy>/fd`;
//! * the caller of a tool: agy puts `antigravity.google/conversation_id` and
//!   `…/root_conversation_id` in each `tools/call`'s `_meta`;
//! * the language server: agy listens on a loopback port, found from its
//!   sockets in `/proc`; its CSRF token is random unless agy is started with
//!   `ANTIGRAVITY_SERVER_CSRF_TOKEN` set. `chamber agy` sets it, and passes
//!   the same token as `CHAMBER_AGY_CSRF_TOKEN`, because agy strips
//!   `ANTIGRAVITY_*` variables from the environment of its MCP servers.
//!
//! The push itself is agy's hidden `agentapi send-message <conversation>
//! <text>` subcommand, which delivers an agent message into a conversation
//! and wakes it if it's idle. chamber runs it from the agy binary that is
//! actually running (`/proc/<agy>/exe`), so versions always match.

use anyhow::{Context, Result, anyhow, bail};
use serde_json::Value;
use std::collections::HashSet;
use std::os::unix::process::CommandExt as _;
use std::time::Duration;
use tokio::sync::Mutex;
use tokio::time::timeout;

use crate::log;

/// Sets agy's CSRF token when agy starts.
pub const TOKEN_VAR: &str = "ANTIGRAVITY_SERVER_CSRF_TOKEN";
/// The same token, for chamber: agy strips `ANTIGRAVITY_*` from its MCP servers.
pub const CHAMBER_TOKEN_VAR: &str = "CHAMBER_AGY_CSRF_TOKEN";

pub struct Agy {
    pub pid: u32,
    token: Option<String>,
    addr: Mutex<Option<String>>,
}

pub struct ConversationInfo {
    pub root: String,
    pub workspace: Option<String>,
}

impl Agy {
    pub fn new(pid: u32) -> Self {
        let var = |k| std::env::var(k).ok().filter(|v: &String| !v.is_empty());
        // Inside an agy shell (e.g. `chamber send` run by an agy agent), agy's
        // own variables are present and name the server directly.
        let (token, addr) = match (var("ANTIGRAVITY_CSRF_TOKEN"), var("ANTIGRAVITY_LS_ADDRESS")) {
            (Some(t), Some(a)) => (Some(t), Some(a)),
            _ => {
                let token = var(CHAMBER_TOKEN_VAR)
                    .or_else(|| var(TOKEN_VAR))
                    .or_else(|| environ_of(pid, TOKEN_VAR)); // agy started by hand with the token
                (token, None)
            }
        };
        Self {
            pid,
            token,
            addr: Mutex::new(addr),
        }
    }

    pub fn unreachable_reason(&self) -> Option<String> {
        self.token.is_none().then(|| {
            "this Antigravity session was not started with `chamber agy`, so chamber cannot push \
             messages into it"
                .to_string()
        })
    }

    /// Conversations the agy process has loaded right now.
    pub fn held_conversations(&self) -> Vec<String> {
        let mut out = Vec::new();
        let Ok(fds) = std::fs::read_dir(format!("/proc/{}/fd", self.pid)) else {
            return out;
        };
        for fd in fds.flatten() {
            let Ok(target) = std::fs::read_link(fd.path()) else {
                continue;
            };
            let Some(parent) = target.parent() else {
                continue;
            };
            if parent.file_name().and_then(|s| s.to_str()) != Some("presence") {
                continue;
            }
            if let Some(stem) = target
                .file_name()
                .and_then(|s| s.to_str())
                .and_then(|s| s.strip_suffix(".lock"))
                && !out.iter().any(|c| c == stem)
            {
                out.push(stem.to_string());
            }
        }
        out
    }

    pub async fn conversation(&self, id: &str) -> Result<ConversationInfo> {
        let v = self
            .agentapi(&["get-conversation-metadata".into(), id.into()])
            .await?;
        let md = &v["response"]["conversationMetadata"]["metadata"];
        let root = md["rootConversationId"]
            .as_str()
            .filter(|s| !s.is_empty())
            .unwrap_or(id)
            .to_string();
        let workspace = md["workspaces"][0]["workspaceFolderAbsoluteUri"]
            .as_str()
            .or_else(|| md["workspaceUris"][0].as_str())
            .map(|u| u.strip_prefix("file://").unwrap_or(u).to_string());
        Ok(ConversationInfo { root, workspace })
    }

    pub async fn push(&self, conversation: &str, title: &str, text: &str) -> Result<()> {
        self.agentapi(&[
            "send-message".into(),
            format!("--title={title}"),
            conversation.into(),
            text.into(),
        ])
        .await
        .map(drop)
    }

    async fn agentapi(&self, args: &[String]) -> Result<Value> {
        let token = self
            .token
            .clone()
            .ok_or_else(|| anyhow!(self.unreachable_reason().unwrap_or_default()))?;
        let addr = self.server_addr(&token).await?;
        run_agentapi(self.pid, &addr, &token, args).await
    }

    /// The language server's address, found once and kept.
    async fn server_addr(&self, token: &str) -> Result<String> {
        let mut cached = self.addr.lock().await;
        if let Some(addr) = cached.as_ref() {
            return Ok(addr.clone());
        }
        let candidates = loopback_listeners(self.pid);
        let addr = match candidates.as_slice() {
            [] => bail!("could not find the Antigravity language server's port"),
            [only] => only.clone(),
            many => {
                // Ask each one about a conversation agy has loaded.
                let probe = self.held_conversations().into_iter().next();
                let mut found = None;
                for addr in many {
                    let ok = match &probe {
                        Some(conv) => run_agentapi(
                            self.pid,
                            addr,
                            token,
                            &["get-conversation-metadata".into(), conv.clone()],
                        )
                        .await
                        .is_ok(),
                        None => false,
                    };
                    if ok {
                        found = Some(addr.clone());
                        break;
                    }
                }
                found.ok_or_else(|| {
                    anyhow!("could not tell which of agy's ports is its language server")
                })?
            }
        };
        log!("antigravity language server at {addr}");
        *cached = Some(addr.clone());
        Ok(addr)
    }
}

async fn run_agentapi(pid: u32, addr: &str, token: &str, args: &[String]) -> Result<Value> {
    let mut cmd = std::process::Command::new(format!("/proc/{pid}/exe"));
    cmd.arg0("agy")
        .arg("agentapi")
        .args(args)
        .env("ANTIGRAVITY_LS_ADDRESS", addr)
        .env("ANTIGRAVITY_CSRF_TOKEN", token)
        .stdin(std::process::Stdio::null());
    let mut cmd = tokio::process::Command::from(cmd);
    cmd.kill_on_drop(true);
    let out = timeout(Duration::from_secs(60), cmd.output())
        .await
        .map_err(|_| anyhow!("agy agentapi did not finish within 60s"))?
        .context("running agy agentapi")?;
    let stdout = String::from_utf8_lossy(&out.stdout);
    let value: Value = serde_json::from_str(stdout.trim()).unwrap_or(Value::Null);
    if let Some(err) = value
        .get("error")
        .and_then(Value::as_str)
        .filter(|e| !e.is_empty())
    {
        bail!("agy refused: {err}");
    }
    if !out.status.success() {
        bail!(
            "agy agentapi failed ({}): {}{}",
            out.status,
            stdout.trim(),
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    Ok(value)
}

/// A variable from the environment `pid` was started with.
fn environ_of(pid: u32, key: &str) -> Option<String> {
    let environ = std::fs::read(format!("/proc/{pid}/environ")).ok()?;
    environ.split(|b| *b == 0).find_map(|entry| {
        let entry = std::str::from_utf8(entry).ok()?;
        let (k, v) = entry.split_once('=')?;
        (k == key && !v.is_empty()).then(|| v.to_string())
    })
}

/// Loopback TCP ports `pid` is listening on.
fn loopback_listeners(pid: u32) -> Vec<String> {
    let mut inodes = HashSet::new();
    if let Ok(fds) = std::fs::read_dir(format!("/proc/{pid}/fd")) {
        for fd in fds.flatten() {
            if let Ok(target) = std::fs::read_link(fd.path()) {
                let t = target.to_string_lossy();
                if let Some(inode) = t.strip_prefix("socket:[").and_then(|s| s.strip_suffix(']')) {
                    inodes.insert(inode.to_string());
                }
            }
        }
    }
    let mut out = Vec::new();
    for (table, v6) in [("/proc/net/tcp", false), ("/proc/net/tcp6", true)] {
        let Ok(text) = std::fs::read_to_string(table) else {
            continue;
        };
        for line in text.lines().skip(1) {
            let f: Vec<&str> = line.split_whitespace().collect();
            if f.len() < 10 || f[3] != "0A" || !inodes.contains(f[9]) {
                continue; // not LISTEN, or not agy's
            }
            let Some((host, port)) = f[1].split_once(':') else {
                continue;
            };
            let Ok(port) = u16::from_str_radix(port, 16) else {
                continue;
            };
            match (v6, host) {
                (false, "0100007F") => out.push(format!("127.0.0.1:{port}")),
                (true, "00000000000000000000000001000000") => out.push(format!("[::1]:{port}")),
                _ => {}
            }
        }
    }
    out
}
