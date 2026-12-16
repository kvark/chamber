//! Pushing into a Claude Code session.
//!
//! Claude Code listens on a Unix socket for messages to inject into the
//! session (`/run/user/<uid>/cc-socks/<pid>.sock`), and hands the socket path
//! and its auth token to its child processes, MCP servers included, as
//! `CLAUDE_CODE_MESSAGING_SOCKET` and `CLAUDE_CODE_MESSAGING_TOKEN`. The
//! protocol is JSON lines: an auth line, then user messages:
//!
//!   {"type":"auth","token":"…"}
//!   {"type":"user","message":{"role":"user","content":"…"}}
//!
//! A message starts a turn when the session is idle and is queued otherwise.
//! The session applies its own policy to messages that arrive this way, and
//! may hold one for the person to approve.

use anyhow::{Context, Result, anyhow, bail};
use serde_json::json;
use std::path::PathBuf;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;
use tokio::time::timeout;

use crate::log;

pub struct Session {
    socket: Option<PathBuf>,
    token: Option<String>,
}

impl Session {
    pub fn from_env() -> Self {
        let var = |k| std::env::var(k).ok().filter(|v| !v.is_empty());
        Self {
            socket: var("CLAUDE_CODE_MESSAGING_SOCKET").map(PathBuf::from),
            token: var("CLAUDE_CODE_MESSAGING_TOKEN"),
        }
    }

    /// Why messages can't be pushed into this session, if they can't.
    pub fn unreachable_reason(&self) -> Option<String> {
        match &self.socket {
            None => Some(
                "this Claude Code session has no messaging socket (cross-session messaging is off \
                 there, or the Claude Code version is too old)"
                    .into(),
            ),
            Some(_) => None,
        }
    }

    pub async fn push(&self, text: &str) -> Result<()> {
        let socket = self
            .socket
            .as_ref()
            .ok_or_else(|| anyhow!(self.unreachable_reason().unwrap_or_default()))?;
        let mut stream = timeout(Duration::from_secs(5), UnixStream::connect(socket))
            .await
            .map_err(|_| anyhow!("timed out connecting to the Claude Code session"))?
            .context("connecting to the Claude Code session's socket")?;

        let mut payload = String::new();
        if let Some(token) = &self.token {
            payload += &json!({"type": "auth", "token": token}).to_string();
            payload.push('\n');
        }
        payload +=
            &json!({"type": "user", "message": {"role": "user", "content": text}}).to_string();
        payload.push('\n');
        stream.write_all(payload.as_bytes()).await?;
        stream.flush().await?;
        stream.shutdown().await?;

        // The session answers only when something is wrong; give it a moment.
        let mut reply = Vec::new();
        let _ = timeout(Duration::from_millis(750), stream.read_to_end(&mut reply)).await;
        let reply = String::from_utf8_lossy(&reply);
        for line in reply.lines().filter(|l| !l.trim().is_empty()) {
            log!("claude session replied: {}", truncate(line, 300));
            let v: serde_json::Value = serde_json::from_str(line).unwrap_or_default();
            let is_error = v.get("type").and_then(|t| t.as_str()) == Some("error")
                || v.get("error").is_some()
                || v.get("subtype")
                    .and_then(|t| t.as_str())
                    .is_some_and(|s| s.contains("error"));
            if is_error {
                bail!(
                    "the Claude Code session refused the message: {}",
                    truncate(line, 300)
                );
            }
        }
        Ok(())
    }
}

fn truncate(s: &str, n: usize) -> String {
    if s.len() <= n {
        return s.to_string();
    }
    let mut end = n;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}…", &s[..end])
}
