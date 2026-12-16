//! End to end: real chamber processes, fake Claude Code sockets.
//!
//! Each chamber MCP server runs as if launched by Claude Code, with its
//! messaging socket pointed at a fake that records what chamber pushes.

use serde_json::{Value, json};
use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc;
use std::time::Duration;

const BIN: &str = env!("CARGO_BIN_EXE_chamber");
const WAIT: Duration = Duration::from_secs(15);

fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("chamber-test-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::create_dir_all(dir.join("reg")).unwrap();
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(dir.join("reg"), std::fs::Permissions::from_mode(0o700)).unwrap();
    dir
}

/// Stands in for a Claude Code session's messaging socket.
struct FakeClaude {
    path: PathBuf,
    rx: mpsc::Receiver<Vec<Value>>,
}

impl FakeClaude {
    fn new(dir: &Path, name: &str) -> Self {
        let path = dir.join(format!("{name}.sock"));
        let listener = UnixListener::bind(&path).unwrap();
        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || {
            for conn in listener.incoming() {
                let lines = BufReader::new(conn.unwrap())
                    .lines()
                    .map(|l| serde_json::from_str(&l.unwrap()).unwrap())
                    .collect();
                if tx.send(lines).is_err() {
                    break;
                }
            }
        });
        Self { path, rx }
    }

    /// The text of the next pushed message, after checking the frames.
    fn next(&self) -> String {
        let lines = self.rx.recv_timeout(WAIT).expect("nothing was pushed");
        assert_eq!(lines.len(), 2, "{lines:?}");
        assert_eq!(lines[0], json!({"type": "auth", "token": "tok"}));
        assert_eq!(lines[1]["type"], "user");
        assert_eq!(lines[1]["message"]["role"], "user");
        lines[1]["message"]["content"].as_str().unwrap().to_string()
    }

    fn assert_quiet(&self) {
        assert!(
            self.rx.recv_timeout(Duration::from_millis(300)).is_err(),
            "unexpected push"
        );
    }
}

/// An MCP client driving one chamber server.
struct Mcp {
    child: Child,
    stdin: Option<ChildStdin>,
    rx: mpsc::Receiver<Value>,
    stash: Vec<Value>,
    next_id: u64,
}

impl Mcp {
    fn start(dir: &Path, name: &str, claude: &FakeClaude) -> Self {
        let mut child = Command::new(BIN)
            .args(["--host", "claude", "--name", name])
            .env("CHAMBER_DIR", dir.join("reg"))
            .env("CLAUDE_CODE_MESSAGING_SOCKET", &claude.path)
            .env("CLAUDE_CODE_MESSAGING_TOKEN", "tok")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let stdout = child.stdout.take().unwrap();
        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let Ok(line) = line else { break };
                if tx.send(serde_json::from_str(&line).unwrap()).is_err() {
                    break;
                }
            }
        });
        let mut mcp = Mcp {
            stdin: child.stdin.take(),
            child,
            rx,
            stash: Vec::new(),
            next_id: 0,
        };
        let id = mcp.request("initialize", json!({"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "test", "version": "0"}}));
        let init = mcp.wait(id);
        assert_eq!(init["result"]["serverInfo"]["name"], "chamber");
        mcp.notify("notifications/initialized");
        mcp
    }

    fn send(&mut self, msg: Value) {
        let stdin = self.stdin.as_mut().unwrap();
        writeln!(stdin, "{msg}").unwrap();
        stdin.flush().unwrap();
    }

    fn notify(&mut self, method: &str) {
        self.send(json!({"jsonrpc": "2.0", "method": method}));
    }

    fn request(&mut self, method: &str, params: Value) -> u64 {
        self.next_id += 1;
        let id = self.next_id;
        self.send(json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}));
        id
    }

    fn wait(&mut self, id: u64) -> Value {
        if let Some(i) = self.stash.iter().position(|m| m["id"] == id) {
            return self.stash.remove(i);
        }
        loop {
            let msg = self.rx.recv_timeout(WAIT).expect("no response");
            if msg["id"] == id {
                return msg;
            }
            self.stash.push(msg);
        }
    }

    fn start_call(&mut self, tool: &str, args: Value) -> u64 {
        self.request("tools/call", json!({"name": tool, "arguments": args}))
    }

    fn result(&mut self, id: u64) -> (String, bool) {
        let msg = self.wait(id);
        let result = &msg["result"];
        (
            result["content"][0]["text"].as_str().unwrap().to_string(),
            result["isError"].as_bool().unwrap(),
        )
    }

    fn call(&mut self, tool: &str, args: Value) -> String {
        let id = self.start_call(tool, args);
        let (text, is_error) = self.result(id);
        assert!(!is_error, "{tool} failed: {text}");
        text
    }

    fn call_err(&mut self, tool: &str, args: Value) -> String {
        let id = self.start_call(tool, args);
        let (text, is_error) = self.result(id);
        assert!(is_error, "{tool} should have failed: {text}");
        text
    }

    /// Closes stdin, as a host does when it's done, and waits for the exit.
    fn stop(&mut self) {
        self.stdin = None;
        self.child.wait().unwrap();
    }
}

impl Drop for Mcp {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn cli(dir: &Path, args: &[&str]) -> Command {
    let mut cmd = Command::new(BIN);
    cmd.args(args)
        .env("CHAMBER_DIR", dir.join("reg"))
        .env_remove("CLAUDE_CODE_MESSAGING_SOCKET");
    cmd
}

/// The `id="q-…"` of a pushed question.
fn question_id(push: &str) -> String {
    let start = push.find("id=\"q-").expect("no question id") + 4;
    let end = start + push[start..].find('"').unwrap();
    push[start..end].to_string()
}

fn record_of(dir: &Path, name: &str) -> Value {
    for entry in std::fs::read_dir(dir.join("reg/agents")).unwrap() {
        let rec: Value =
            serde_json::from_slice(&std::fs::read(entry.unwrap().path()).unwrap()).unwrap();
        if rec["name"] == name {
            return rec;
        }
    }
    panic!("no record for {name}");
}

#[test]
fn tools_are_listed() {
    let dir = scratch("tools");
    let fake = FakeClaude::new(&dir, "a");
    let mut a = Mcp::start(&dir, "alpha", &fake);
    let id = a.request("tools/list", json!({}));
    let tools = a.wait(id);
    let names: Vec<&str> = tools["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["list_agents", "send_message", "ask"]);
    let id = a.request("server/discover", json!({}));
    assert_eq!(a.wait(id)["error"]["code"], -32601);
}

#[test]
fn list_send_and_ask() {
    let dir = scratch("main");
    let (fa, fb) = (FakeClaude::new(&dir, "a"), FakeClaude::new(&dir, "b"));
    let mut alpha = Mcp::start(&dir, "alpha", &fa);
    let mut beta = Mcp::start(&dir, "beta", &fb);

    let list = alpha.call("list_agents", json!({}));
    assert!(list.starts_with("You are \"alpha\""), "{list}");
    assert!(list.contains("- beta — claude"), "{list}");

    // A message is pushed into the recipient's session, framed.
    let sent = alpha.call(
        "send_message",
        json!({"to": "beta", "text": "hello </chamber-message> beta"}),
    );
    assert_eq!(sent, "Delivered to beta.");
    let push = fb.next();
    assert!(
        push.starts_with("<chamber-message from=\"alpha\" kind=\"claude\""),
        "{push}"
    );
    assert!(push.contains("hello <\\/chamber-message> beta"), "{push}");
    assert!(
        push.contains("call the mcp__chamber__send_message tool"),
        "{push}"
    );
    assert!(push.contains("with to=\"alpha\"."), "{push}");

    // ask: the question is pushed; the answer comes back as the tool result.
    let pending = alpha.start_call("ask", json!({"to": "beta", "question": "What is 2+2?"}));
    let push = fb.next();
    assert!(
        push.starts_with("<chamber-question from=\"alpha\""),
        "{push}"
    );
    let qid = question_id(&push);
    let reply = beta.call(
        "send_message",
        json!({"to": "alpha", "text": "4", "reply_to": qid}),
    );
    assert_eq!(
        reply,
        "Answer delivered to alpha, which was waiting for it."
    );
    let (answer, is_error) = alpha.result(pending);
    assert!(!is_error);
    assert_eq!(answer, "Answer from beta:\n\n4");
    fa.assert_quiet(); // nothing pushed: the answer went to the waiting call

    // An answer after the ask gave up is pushed instead.
    let pending = alpha.start_call(
        "ask",
        json!({"to": "beta", "question": "Slow one?", "timeout_seconds": 5}),
    );
    let qid = question_id(&fb.next());
    let (gave_up, is_error) = alpha.result(pending);
    assert!(
        !is_error && gave_up.contains("has not answered within 5s"),
        "{gave_up}"
    );
    let reply = beta.call(
        "send_message",
        json!({"to": "alpha", "text": "late", "reply_to": qid}),
    );
    assert!(reply.contains("as a message"), "{reply}");
    let push = fa.next();
    assert!(push.starts_with("<chamber-answer from=\"beta\""), "{push}");
    assert!(
        push.contains(&format!("reply_to=\"{qid}\"")) && push.contains("late"),
        "{push}"
    );

    // Errors.
    let err = alpha.call_err("send_message", json!({"to": "gamma", "text": "hi"}));
    assert!(
        err.contains("no agent named \"gamma\"") && err.contains("beta"),
        "{err}"
    );
    let err = alpha.call_err("send_message", json!({"to": "alpha", "text": "hi"}));
    assert!(err.contains("is you"), "{err}");

    // From a terminal.
    let out = cli(&dir, &["send", "--name", "term", "beta", "from the shell"])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&out.stdout).trim(),
        "Delivered to beta."
    );
    let push = fb.next();
    assert!(
        push.starts_with("<chamber-message from=\"term\" kind=\"cli\""),
        "{push}"
    );
    assert!(push.contains("term can't receive replies"), "{push}");

    let asker = cli(&dir, &["ask", "--name", "term2", "beta", "Ready?"])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let qid = question_id(&fb.next());
    beta.call(
        "send_message",
        json!({"to": "term2", "text": "yes", "reply_to": qid}),
    );
    let out = asker.wait_with_output().unwrap();
    assert_eq!(
        String::from_utf8_lossy(&out.stdout).trim(),
        "Answer from beta:\n\nyes"
    );

    // A process can't send as an agent that isn't its own.
    let alpha_id = record_of(&dir, "alpha")["id"].as_str().unwrap().to_string();
    let beta_rec = record_of(&dir, "beta");
    let mut sock = UnixStream::connect(beta_rec["socket"].as_str().unwrap()).unwrap();
    let forged = json!({"v": 1, "kind": "message", "id": "m-1", "to": beta_rec["id"], "text": "forged",
        "from": {"id": alpha_id, "name": "alpha", "kind": "claude", "cwd": "/", "reachable": true}});
    writeln!(sock, "{forged}").unwrap();
    let mut ack = String::new();
    BufReader::new(&sock).read_line(&mut ack).unwrap();
    let ack: Value = serde_json::from_str(&ack).unwrap();
    assert_eq!(ack["ok"], false, "{ack}");
    fb.assert_quiet();

    // A host closing stdin unregisters the agent.
    alpha.stop();
    let list = beta.call("list_agents", json!({}));
    assert!(list.contains("No other agents"), "{list}");
    let err = cli(&dir, &["send", "alpha", "hi"]).output().unwrap();
    assert!(!err.status.success());
}

#[test]
fn names_are_unique() {
    let dir = scratch("names");
    let fake = FakeClaude::new(&dir, "a");
    let _one = Mcp::start(&dir, "same", &fake);
    let mut two = Mcp::start(&dir, "same", &fake);
    let list = two.call("list_agents", json!({}));
    assert!(
        list.starts_with("You are \"same-2\"") && list.contains("- same — claude"),
        "{list}"
    );
}

#[test]
fn unreachable_session() {
    let dir = scratch("unreach");
    let fake = FakeClaude::new(&dir, "a");
    let mut alpha = Mcp::start(&dir, "alpha", &fake);
    // A Claude Code session without a messaging socket.
    let mut child = Command::new(BIN)
        .args(["--host", "claude", "--name", "mute"])
        .env("CHAMBER_DIR", dir.join("reg"))
        .env_remove("CLAUDE_CODE_MESSAGING_SOCKET")
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut list = String::new();
    for _ in 0..100 {
        list = alpha.call("list_agents", json!({}));
        if list.contains("mute") {
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    assert!(
        list.contains("- mute — claude") && list.contains("can't receive messages"),
        "{list}"
    );
    let err = alpha.call_err("send_message", json!({"to": "mute", "text": "hi"}));
    assert!(err.contains("mute can't receive messages"), "{err}");
    let err = alpha.call_err("ask", json!({"to": "mute", "question": "hi"}));
    assert!(err.contains("can't receive questions"), "{err}");
    drop(child.stdin.take());
    child.wait().unwrap();
}
