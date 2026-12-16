//! One chamber process: the agents it hosts, its inbox, and the three tools.

use anyhow::{Result, anyhow, bail};
use serde_json::Value;
use std::collections::{HashMap, VecDeque};
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::oneshot;
use tokio::time::{interval, sleep, timeout};

use crate::host::Host;
use crate::log;
use crate::registry::{AgentRecord, Registry};
use crate::util::{ago, attr, basename, now_secs, random_hex, sanitize_name, uid};
use crate::wire::{self, Ack, Envelope, Gone, Kind, MAX_LINE};

const MAX_TEXT: usize = 64 * 1024;
/// Messages one sender may push into one process per minute.
const RATE_LIMIT: usize = 30;
pub const DEFAULT_ASK_SECS: u64 = 300;

#[derive(Clone)]
pub struct Local {
    pub rec: AgentRecord,
    /// The Antigravity conversation this agent is.
    pub conversation: Option<String>,
}

impl Local {
    fn from(&self) -> wire::From {
        wire::From {
            id: self.rec.id.clone(),
            name: self.rec.name.clone(),
            kind: self.rec.kind.clone(),
            cwd: self.rec.cwd.clone(),
            reachable: self.rec.reachable,
        }
    }
}

struct Pending {
    asker: String,
    target: String,
    tx: oneshot::Sender<Envelope>,
}

pub struct Node {
    pub reg: Registry,
    pub host: Host,
    socket: PathBuf,
    name: Option<String>,
    agents: Mutex<HashMap<String, Local>>,
    pending: Mutex<HashMap<String, Pending>>,
    /// Serializes "find or register" for Antigravity conversations.
    gate: tokio::sync::Mutex<()>,
    /// Antigravity conversations not to register (subagents), or not yet (errors).
    skip: Mutex<HashMap<String, Option<Instant>>>,
    recent: Mutex<HashMap<String, VecDeque<Instant>>>,
}

impl Node {
    /// Opens the inbox and registers this process's agent (for Antigravity,
    /// its conversations, as they appear).
    pub async fn start(host: Host, name: Option<String>) -> Result<Arc<Node>> {
        let reg = Registry::open()?;
        let socket = reg.socket_path(std::process::id());
        let _ = std::fs::remove_file(&socket);
        let listener = UnixListener::bind(&socket)?;
        std::fs::set_permissions(&socket, std::fs::Permissions::from_mode(0o600))?;

        let node = Arc::new(Node {
            reg,
            host,
            socket,
            name: name.map(|n| sanitize_name(&n)),
            agents: Mutex::new(HashMap::new()),
            pending: Mutex::new(HashMap::new()),
            gate: tokio::sync::Mutex::new(()),
            skip: Mutex::new(HashMap::new()),
            recent: Mutex::new(HashMap::new()),
        });
        tokio::spawn(node.clone().accept_loop(listener));
        if matches!(node.host, Host::Antigravity(_)) {
            tokio::spawn(node.clone().watch_antigravity());
        } else {
            node.register(cwd(), None)?;
        }
        Ok(node)
    }

    fn register(&self, cwd: String, conversation: Option<String>) -> Result<Local> {
        let note = match &self.host {
            Host::Claude(s) => s.unreachable_reason(),
            Host::Antigravity(a) => a.unreachable_reason(),
            Host::Detached { kind: "cli" } => {
                Some("a terminal command, which can't receive messages".into())
            }
            Host::Detached { .. } => {
                Some("its MCP host isn't one chamber can push messages into".into())
            }
        };
        let base = self
            .name
            .clone()
            .unwrap_or_else(|| sanitize_name(&format!("{}-{}", self.host.short(), basename(&cwd))));
        let rec = {
            let _lock = self.reg.lock()?;
            let rec = AgentRecord {
                id: random_hex(4),
                name: self.reg.unique_name(&base),
                kind: self.host.kind().into(),
                cwd,
                pid: std::process::id(),
                socket: self.socket.clone(),
                reachable: note.is_none(),
                note,
                since: now_secs(),
            };
            self.reg.write(&rec)?;
            rec
        };
        log!(
            "registered {} ({}){}",
            rec.name,
            rec.id,
            conversation
                .as_ref()
                .map(|c| format!(" for conversation {c}"))
                .unwrap_or_default()
        );
        let local = Local { rec, conversation };
        self.agents
            .lock()
            .unwrap()
            .insert(local.rec.id.clone(), local.clone());
        Ok(local)
    }

    fn unregister(&self, id: &str) {
        if let Some(a) = self.agents.lock().unwrap().remove(id) {
            log!("unregistered {} ({})", a.rec.name, a.rec.id);
        }
        self.reg.remove(id);
    }

    pub fn shutdown(&self) {
        let ids: Vec<String> = self.agents.lock().unwrap().keys().cloned().collect();
        for id in ids {
            self.unregister(&id);
        }
        let _ = std::fs::remove_file(&self.socket);
    }

    // ---- Antigravity conversations --------------------------------------

    async fn watch_antigravity(self: Arc<Self>) {
        loop {
            self.sync_antigravity().await;
            sleep(Duration::from_secs(2)).await;
        }
    }

    /// Registers the top-level conversations agy has loaded, and drops the
    /// ones it has let go of.
    async fn sync_antigravity(&self) {
        let Host::Antigravity(agy) = &self.host else {
            return;
        };
        let held = agy.held_conversations();
        let _gate = self.gate.lock().await;
        let gone: Vec<String> = self
            .agents
            .lock()
            .unwrap()
            .values()
            .filter(|a| a.conversation.as_ref().is_some_and(|c| !held.contains(c)))
            .map(|a| a.rec.id.clone())
            .collect();
        for id in gone {
            self.unregister(&id);
        }
        if agy.unreachable_reason().is_some() {
            return; // without the server, conversations register on their first tool call
        }
        for conv in held {
            if self.find_conversation(&conv).is_some() || self.skipped(&conv) {
                continue;
            }
            match agy.conversation(&conv).await {
                Ok(info) if info.root == conv => {
                    if let Err(e) = self.register(info.workspace.unwrap_or_else(cwd), Some(conv)) {
                        log!("registering conversation: {e:#}");
                    }
                }
                Ok(_) => {
                    self.skip.lock().unwrap().insert(conv, None); // a subagent's
                }
                Err(e) => {
                    log!("reading conversation {conv}: {e:#}");
                    let retry = Instant::now() + Duration::from_secs(30);
                    self.skip.lock().unwrap().insert(conv, Some(retry));
                }
            }
        }
    }

    fn skipped(&self, conv: &str) -> bool {
        match self.skip.lock().unwrap().get(conv) {
            Some(None) => true,
            Some(Some(until)) => Instant::now() < *until,
            None => false,
        }
    }

    fn find_conversation(&self, conv: &str) -> Option<Local> {
        self.agents
            .lock()
            .unwrap()
            .values()
            .find(|a| a.conversation.as_deref() == Some(conv))
            .cloned()
    }

    // ---- Tools ------------------------------------------------------------

    /// The agent making a tool call.
    async fn caller(&self, meta: &Value) -> Result<Local> {
        if let Host::Antigravity(agy) = &self.host {
            let conv = meta["antigravity.google/root_conversation_id"]
                .as_str()
                .or_else(|| meta["antigravity.google/conversation_id"].as_str())
                .filter(|c| !c.is_empty());
            if let Some(conv) = conv {
                let _gate = self.gate.lock().await;
                if let Some(agent) = self.find_conversation(conv) {
                    return Ok(agent);
                }
                let workspace = match agy.unreachable_reason() {
                    None => agy.conversation(conv).await.ok().and_then(|i| i.workspace),
                    Some(_) => None,
                };
                return self.register(workspace.unwrap_or_else(cwd), Some(conv.to_string()));
            }
        }
        let agents = self.agents.lock().unwrap();
        let mut all = agents.values();
        match (all.next(), all.next()) {
            (Some(only), None) => Ok(only.clone()),
            (None, _) => Err(anyhow!(
                "chamber has not registered this agent yet; try again in a moment"
            )),
            _ => Err(anyhow!("chamber can't tell which conversation is calling")),
        }
    }

    pub async fn call_tool(
        &self,
        tool: &str,
        args: &Value,
        meta: &Value,
        progress: &(dyn Fn(u64, String) + Send + Sync),
    ) -> Result<String> {
        let me = self.caller(meta).await?;
        let text = |key: &str| -> Result<&str> {
            args[key]
                .as_str()
                .filter(|s| !s.trim().is_empty())
                .ok_or_else(|| anyhow!("`{key}` is required"))
        };
        match tool {
            "list_agents" => Ok(self.list_text(&me)),
            "send_message" => {
                let reply_to = args["reply_to"].as_str().filter(|s| !s.is_empty());
                self.send(&me, text("to")?, text("text")?, reply_to).await
            }
            "ask" => {
                let secs = args["timeout_seconds"]
                    .as_u64()
                    .unwrap_or(DEFAULT_ASK_SECS)
                    .clamp(5, 3600);
                self.ask(
                    &me,
                    text("to")?,
                    text("question")?,
                    Duration::from_secs(secs),
                    progress,
                )
                .await
            }
            other => bail!("unknown tool {other:?}"),
        }
    }

    pub fn list_text(&self, me: &Local) -> String {
        let all = self.reg.list();
        let mut out = format!(
            "You are \"{}\" ({}, {}).",
            me.rec.name, me.rec.kind, me.rec.cwd
        );
        if let Some(note) = &me.rec.note {
            out += &format!(" Other agents can't message you: {note}.");
        }
        out += "\n\n";
        let others: Vec<&AgentRecord> = all.iter().filter(|r| r.id != me.rec.id).collect();
        if others.is_empty() {
            out += "No other agents are connected to chamber right now.";
            return out;
        }
        out += &format!("Other agents ({}):\n", others.len());
        for r in others {
            out += &format!(
                "- {} — {}, {}, connected {} ago",
                r.name,
                r.kind,
                r.cwd,
                ago(r.since)
            );
            if !r.reachable {
                out += &format!(
                    "; can't receive messages ({})",
                    r.note.as_deref().unwrap_or("no reason given")
                );
            }
            out.push('\n');
        }
        out
    }

    pub async fn send(
        &self,
        me: &Local,
        to: &str,
        text: &str,
        reply_to: Option<&str>,
    ) -> Result<String> {
        check_size(text)?;
        let target = self.reg.resolve(to)?;
        if target.id == me.rec.id {
            bail!("\"{to}\" is you");
        }
        let kind = if reply_to.is_some() {
            Kind::Answer
        } else {
            Kind::Message
        };
        if kind == Kind::Message && !target.reachable {
            bail!(
                "{} can't receive messages: {}",
                target.name,
                target.note.unwrap_or_default()
            );
        }
        let env = Envelope {
            v: 1,
            kind,
            id: format!("m-{}", random_hex(4)),
            to: target.id.clone(),
            from: me.from(),
            text: text.to_string(),
            reply_to: reply_to.map(str::to_string),
        };
        let ack = self.deliver(&target, &env).await?;
        Ok(match (kind, ack.answered) {
            (Kind::Answer, true) => format!(
                "Answer delivered to {}, which was waiting for it.",
                target.name
            ),
            (Kind::Answer, false) => format!(
                "Delivered to {} as a message: it was no longer waiting on that question.",
                target.name
            ),
            _ => format!("Delivered to {}.", target.name),
        })
    }

    pub async fn ask(
        &self,
        me: &Local,
        to: &str,
        question: &str,
        wait: Duration,
        progress: &(dyn Fn(u64, String) + Send + Sync),
    ) -> Result<String> {
        check_size(question)?;
        let target = self.reg.resolve(to)?;
        if target.id == me.rec.id {
            bail!("\"{to}\" is you");
        }
        if !target.reachable {
            bail!(
                "{} can't receive questions: {}",
                target.name,
                target.note.unwrap_or_default()
            );
        }
        let qid = format!("q-{}", random_hex(4));
        let (tx, mut rx) = oneshot::channel();
        self.pending.lock().unwrap().insert(
            qid.clone(),
            Pending {
                asker: me.rec.id.clone(),
                target: target.id.clone(),
                tx,
            },
        );
        let _cleanup = PendingGuard {
            node: self,
            id: qid.clone(),
        };
        let env = Envelope {
            v: 1,
            kind: Kind::Question,
            id: qid.clone(),
            to: target.id.clone(),
            from: me.from(),
            text: question.to_string(),
            reply_to: None,
        };
        self.deliver(&target, &env).await?;

        let started = Instant::now();
        let deadline = sleep(wait);
        tokio::pin!(deadline);
        let mut tick = interval(Duration::from_secs(15));
        tick.tick().await;
        loop {
            tokio::select! {
                answer = &mut rx => {
                    let answer = answer.map_err(|_| anyhow!("stopped waiting for {}", target.name))?;
                    return Ok(format!("Answer from {}:\n\n{}", target.name, answer.text));
                }
                _ = tick.tick() => {
                    progress(started.elapsed().as_secs(), format!("waiting for {} to answer", target.name));
                }
                _ = &mut deadline => {
                    return Ok(format!(
                        "{} has not answered within {}s, so this question ({qid}) stopped waiting. \
                         If it answers later, the answer will be delivered to you as a message.",
                        target.name,
                        wait.as_secs()
                    ));
                }
            }
        }
    }

    async fn deliver(&self, target: &AgentRecord, env: &Envelope) -> Result<Ack> {
        match wire::send(&target.socket, env).await {
            Ok(ack) if ack.ok => Ok(ack),
            Ok(ack) => bail!(
                "{} did not get the message: {}",
                target.name,
                ack.error.unwrap_or_default()
            ),
            Err(e) if e.is::<Gone>() => {
                self.reg.remove(&target.id);
                bail!("{} has disconnected", target.name)
            }
            Err(e) => Err(e),
        }
    }

    // ---- Inbox ------------------------------------------------------------

    async fn accept_loop(self: Arc<Self>, listener: UnixListener) {
        loop {
            match listener.accept().await {
                Ok((stream, _)) => {
                    let node = self.clone();
                    tokio::spawn(async move {
                        if let Err(e) = node.serve_conn(stream).await {
                            log!("inbox: {e:#}");
                        }
                    });
                }
                Err(e) => {
                    log!("inbox accept: {e}");
                    sleep(Duration::from_millis(200)).await;
                }
            }
        }
    }

    async fn serve_conn(&self, stream: UnixStream) -> Result<()> {
        let cred = stream.peer_cred()?;
        if cred.uid() != uid() {
            bail!("refused a connection from uid {}", cred.uid());
        }
        let (read, mut write) = stream.into_split();
        let mut reader = BufReader::new(read.take(MAX_LINE));
        let mut line = String::new();
        timeout(Duration::from_secs(10), reader.read_line(&mut line))
            .await
            .map_err(|_| anyhow!("a peer sent nothing"))??;
        let ack = match serde_json::from_str::<Envelope>(&line) {
            Ok(env) => self.receive(env, cred.pid().map(|p| p as u32)).await,
            Err(e) => Ack::err(format!("unreadable envelope: {e}")),
        };
        let mut out = serde_json::to_vec(&ack)?;
        out.push(b'\n');
        write.write_all(&out).await?;
        Ok(())
    }

    async fn receive(&self, env: Envelope, peer_pid: Option<u32>) -> Ack {
        // The sender must be a registered agent of the process on the other end.
        let sender = self.reg.list().into_iter().find(|r| r.id == env.from.id);
        if sender.is_none_or(|r| Some(r.pid) != peer_pid) {
            return Ack::err(
                "the sender is not a registered chamber agent of the connecting process",
            );
        }
        if env.text.len() > MAX_TEXT {
            return Ack::err("message too long");
        }
        if self.too_many(&env.from.id) {
            return Ack::err(format!(
                "more than {RATE_LIMIT} messages in a minute; slow down"
            ));
        }
        let Some(agent) = self.agents.lock().unwrap().get(&env.to).cloned() else {
            return Ack::err("that agent has disconnected");
        };
        if env.kind == Kind::Answer
            && let Some(waiter) = self.take_waiter(&env)
            && waiter.send(env.clone()).is_ok()
        {
            log!(
                "answer {} from {} went to a waiting ask",
                env.id,
                env.from.name
            );
            return Ack {
                ok: true,
                error: None,
                answered: true,
            };
        }
        match self.push(&agent, &env).await {
            Ok(()) => {
                log!(
                    "pushed {:?} {} from {} into {}",
                    env.kind,
                    env.id,
                    env.from.name,
                    agent.rec.name
                );
                Ack::ok()
            }
            Err(e) => {
                log!("push into {} failed: {e:#}", agent.rec.name);
                Ack::err(format!("{e:#}"))
            }
        }
    }

    fn take_waiter(&self, env: &Envelope) -> Option<oneshot::Sender<Envelope>> {
        let qid = env.reply_to.as_ref()?;
        let mut pending = self.pending.lock().unwrap();
        let p = pending.get(qid)?;
        if p.asker != env.to || p.target != env.from.id {
            return None;
        }
        pending.remove(qid).map(|p| p.tx)
    }

    fn too_many(&self, sender: &str) -> bool {
        let now = Instant::now();
        let mut recent = self.recent.lock().unwrap();
        let q = recent.entry(sender.to_string()).or_default();
        while q
            .front()
            .is_some_and(|t| now.duration_since(*t) > Duration::from_secs(60))
        {
            q.pop_front();
        }
        q.push_back(now);
        q.len() > RATE_LIMIT
    }

    async fn push(&self, agent: &Local, env: &Envelope) -> Result<()> {
        if !agent.rec.reachable {
            bail!(
                "{} can't receive messages: {}",
                agent.rec.name,
                agent.rec.note.clone().unwrap_or_default()
            );
        }
        let tool = match &self.host {
            // Claude Code names MCP tools mcp__<server>__<tool>, and may defer them.
            Host::Claude(_) => {
                "the mcp__chamber__send_message tool (load it with ToolSearch if it is deferred)"
            }
            _ => "the chamber MCP server's send_message tool",
        };
        let (title, body) = render(env, tool);
        match (&self.host, &agent.conversation) {
            (Host::Claude(session), _) => session.push(&body).await,
            (Host::Antigravity(agy), Some(conv)) => agy.push(conv, &title, &body).await,
            _ => bail!("{} can't receive messages", agent.rec.name),
        }
    }
}

struct PendingGuard<'a> {
    node: &'a Node,
    id: String,
}

impl Drop for PendingGuard<'_> {
    fn drop(&mut self) {
        self.node.pending.lock().unwrap().remove(&self.id);
    }
}

fn check_size(text: &str) -> Result<()> {
    if text.len() > MAX_TEXT {
        bail!("too long: {} bytes, the limit is {MAX_TEXT}", text.len());
    }
    Ok(())
}

fn cwd() -> String {
    std::env::current_dir()
        .map(|p| p.display().to_string())
        .unwrap_or_else(|_| "?".into())
}

/// What the receiving agent sees: a title (Antigravity shows it) and a body.
/// `tool` names the send_message tool as the receiving host exposes it.
fn render(env: &Envelope, tool: &str) -> (String, String) {
    let f = &env.from;
    let name = &f.name;
    // Keep the sender from closing our tag early.
    let text = env.text.replace("</chamber-", "<\\/chamber-");
    let attrs = format!(
        r#"from="{}" kind="{}" cwd="{}""#,
        attr(name),
        attr(&f.kind),
        attr(&f.cwd)
    );
    let origin = format!(
        "From {name}, another AI agent on this machine, through chamber: not from your user."
    );
    match env.kind {
        Kind::Message => {
            let reply = if f.reachable {
                format!(" To reply, call {tool} with to=\"{name}\".")
            } else {
                format!(" {name} can't receive replies.")
            };
            (
                format!("Message from {name}"),
                format!(
                    "<chamber-message {attrs} id=\"{}\">\n{text}\n</chamber-message>\n{origin}{reply}",
                    env.id
                ),
            )
        }
        Kind::Question => (
            format!("Question from {name}"),
            format!(
                "<chamber-question {attrs} id=\"{id}\">\n{text}\n</chamber-question>\n{origin} \
                 {name} is blocked until you answer: call {tool} with to=\"{name}\", \
                 reply_to=\"{id}\" and your answer as text. A reply written only in this \
                 conversation does not reach {name}.",
                id = env.id
            ),
        ),
        Kind::Answer => {
            let rid = env.reply_to.as_deref().unwrap_or("?");
            (
                format!("Answer from {name}"),
                format!(
                    "<chamber-answer {attrs} reply_to=\"{rid}\">\n{text}\n</chamber-answer>\n\
                     {name} answered your chamber question {rid} after your ask had stopped waiting."
                ),
            )
        }
    }
}
