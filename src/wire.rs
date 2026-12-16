//! The line protocol between chamber processes.
//!
//! A sender connects to the recipient process's inbox socket, writes one JSON
//! `Envelope` line, and reads one JSON `Ack` line. The ack is written after the
//! recipient process has pushed the message into its agent, so a successful ack
//! means the message reached the agent's host.

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use std::path::Path;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;
use tokio::time::timeout;

use crate::util::uid;

pub const MAX_LINE: u64 = 256 * 1024;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Kind {
    Message,
    Question,
    Answer,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct From {
    pub id: String,
    pub name: String,
    pub kind: String,
    pub cwd: String,
    /// Whether the sender can receive messages (a reply to it).
    pub reachable: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Envelope {
    pub v: u32,
    pub kind: Kind,
    pub id: String,
    /// The recipient agent's id.
    pub to: String,
    pub from: From,
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_to: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Ack {
    pub ok: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// For an answer: it went straight to an `ask` that was waiting for it.
    #[serde(default)]
    pub answered: bool,
}

impl Ack {
    pub fn ok() -> Self {
        Self {
            ok: true,
            ..Default::default()
        }
    }
    pub fn err(e: impl std::fmt::Display) -> Self {
        Self {
            ok: false,
            error: Some(e.to_string()),
            answered: false,
        }
    }
}

/// Raised when the recipient process is gone, so its record can be dropped.
#[derive(Debug)]
pub struct Gone;

impl std::fmt::Display for Gone {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the agent's chamber process is gone")
    }
}
impl std::error::Error for Gone {}

pub async fn send(socket: &Path, env: &Envelope) -> Result<Ack> {
    let stream = match timeout(Duration::from_secs(5), UnixStream::connect(socket)).await {
        Err(_) => bail!("timed out connecting to the agent's chamber process"),
        Ok(Err(e))
            if matches!(
                e.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::ConnectionRefused
            ) =>
        {
            return Err(Gone.into());
        }
        Ok(r) => r.context("connecting to the agent's chamber process")?,
    };
    if stream.peer_cred()?.uid() != uid() {
        bail!("the inbox socket belongs to another user");
    }
    let (read, mut write) = stream.into_split();
    let mut line = serde_json::to_vec(env)?;
    line.push(b'\n');
    write.write_all(&line).await?;
    write.flush().await?;

    // Generous: pushing into Antigravity runs a subprocess.
    let mut reader = BufReader::new(read.take(MAX_LINE));
    let mut reply = String::new();
    match timeout(Duration::from_secs(90), reader.read_line(&mut reply)).await {
        Err(_) => bail!("the agent's chamber process did not confirm delivery within 90s"),
        Ok(r) => r?,
    };
    if reply.trim().is_empty() {
        bail!("the agent's chamber process closed the connection without confirming delivery");
    }
    Ok(serde_json::from_str(&reply)?)
}
