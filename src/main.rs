//! chamber: an MCP server through which local AI agents find and talk to
//! each other. Messages are pushed into the receiving agent's conversation;
//! there is no mailbox to poll.

mod antigravity;
mod claude;
mod host;
mod mcp;
mod node;
mod registry;
mod util;
mod wire;

use anyhow::{Context, Result, bail};
use std::io::Read;
use std::os::unix::process::CommandExt;
use std::process::ExitCode;
use std::time::Duration;

use host::Host;
use node::Node;

const USAGE: &str = "\
chamber — let local AI agents find and talk to each other

USAGE:
  chamber [serve] [--name NAME] [--host claude|antigravity|none]
        Run the MCP server on stdio. Add it to each agent host:
          claude mcp add --scope user chamber -- chamber
          agy mcp add chamber chamber
  chamber agy [AGY ARGS...]
        Start Antigravity (agy) so that chamber can push messages into it.
  chamber list
        Show the connected agents.
  chamber send [--name NAME] TO TEXT
        Send a message to an agent from this terminal (TEXT `-` reads stdin).
  chamber ask [--name NAME] [--timeout SECS] TO QUESTION
        Ask an agent a question and print its answer.

ENVIRONMENT:
  CHAMBER_NAME   default for --name
  CHAMBER_HOST   default for --host
  CHAMBER_DIR    registry directory (default $XDG_RUNTIME_DIR/chamber)
  CHAMBER_LOG    also append logs to this file
";

fn main() -> ExitCode {
    util::init_log();
    let args: Vec<String> = std::env::args().skip(1).collect();
    let (cmd, rest) = match args.first().map(String::as_str) {
        None => ("serve", &args[..]),
        Some(a) if a.starts_with("--") && a != "--help" && a != "--version" => ("serve", &args[..]),
        Some(a) => (a, &args[1..]),
    };
    let result = match cmd {
        "serve" => runtime(serve(rest.to_vec())),
        "agy" => launch_agy(rest),
        "list" => runtime(list()),
        "send" => runtime(send(rest.to_vec())),
        "ask" => runtime(ask(rest.to_vec())),
        "help" | "-h" | "--help" => {
            print!("{USAGE}");
            Ok(())
        }
        "version" | "-V" | "--version" => {
            println!("chamber {}", env!("CARGO_PKG_VERSION"));
            Ok(())
        }
        other => Err(anyhow::anyhow!("unknown command {other:?}\n\n{USAGE}")),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("chamber: {e:#}");
            ExitCode::FAILURE
        }
    }
}

fn runtime(fut: impl std::future::Future<Output = Result<()>>) -> Result<()> {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?
        .block_on(fut)
}

/// `--flag value` options followed by positional arguments.
struct Opts {
    name: Option<String>,
    host: Option<String>,
    timeout: Option<u64>,
    positional: Vec<String>,
}

fn parse(args: Vec<String>) -> Result<Opts> {
    let mut opts = Opts {
        name: std::env::var("CHAMBER_NAME").ok().filter(|s| !s.is_empty()),
        host: std::env::var("CHAMBER_HOST").ok().filter(|s| !s.is_empty()),
        timeout: None,
        positional: Vec::new(),
    };
    let mut it = args.into_iter();
    while let Some(arg) = it.next() {
        let (flag, inline) = match arg.split_once('=') {
            Some((f, v)) if f.starts_with("--") => (f.to_string(), Some(v.to_string())),
            _ => (arg.clone(), None),
        };
        let mut value = |f: &str| {
            inline
                .clone()
                .or_else(|| it.next())
                .with_context(|| format!("{f} needs a value"))
        };
        match flag.as_str() {
            "--name" => opts.name = Some(value("--name")?),
            "--host" => opts.host = Some(value("--host")?),
            "--timeout" => {
                opts.timeout = Some(
                    value("--timeout")?
                        .parse()
                        .context("--timeout takes seconds")?,
                )
            }
            "--" => {
                opts.positional.extend(it.by_ref());
                break;
            }
            f if f.starts_with("--") => bail!("unknown option {f}"),
            _ => opts.positional.push(arg),
        }
    }
    Ok(opts)
}

async fn serve(args: Vec<String>) -> Result<()> {
    let opts = parse(args)?;
    let host = Host::detect(opts.host.as_deref())?;
    crate::log!("starting under {}", host.kind());
    let node = Node::start(host, opts.name).await?;
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let mut hup = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())?;
    let result = tokio::select! {
        r = mcp::serve(node.clone()) => r,   // stdin closed: the host is done with us
        _ = term.recv() => Ok(()),
        _ = hup.recv() => Ok(()),
        _ = tokio::signal::ctrl_c() => Ok(()),
    };
    node.shutdown();
    result
}

async fn list() -> Result<()> {
    let agents = registry::Registry::open()?.list();
    if agents.is_empty() {
        println!("No agents are connected.");
    }
    for r in agents {
        print!(
            "{:<24} {:<12} {}  (connected {} ago)",
            r.name,
            r.kind,
            r.cwd,
            util::ago(r.since)
        );
        if let Some(note) = r.note {
            print!("  — can't receive messages: {note}");
        }
        println!();
    }
    Ok(())
}

/// Registers this terminal as a short-lived agent, so that answers can reach it.
async fn terminal_node(name: Option<String>) -> Result<std::sync::Arc<Node>> {
    let name = name.or_else(|| Some(format!("cli-{}", util::random_hex(2))));
    Node::start(Host::Detached { kind: "cli" }, name).await
}

fn text_arg(s: &str) -> Result<String> {
    if s != "-" {
        return Ok(s.to_string());
    }
    let mut buf = String::new();
    std::io::stdin().read_to_string(&mut buf)?;
    Ok(buf)
}

async fn send(args: Vec<String>) -> Result<()> {
    let opts = parse(args)?;
    let [to, text] = opts.positional.as_slice() else {
        bail!("usage: chamber send TO TEXT")
    };
    let text = text_arg(text)?;
    let node = terminal_node(opts.name).await?;
    let result = node
        .call_tool(
            "send_message",
            &serde_json::json!({"to": to, "text": text}),
            &serde_json::json!({}),
            &|_, _| {},
        )
        .await;
    node.shutdown();
    println!("{}", result?);
    Ok(())
}

async fn ask(args: Vec<String>) -> Result<()> {
    let opts = parse(args)?;
    let [to, question] = opts.positional.as_slice() else {
        bail!("usage: chamber ask TO QUESTION")
    };
    let question = text_arg(question)?;
    let node = terminal_node(opts.name).await?;
    let secs = opts.timeout.unwrap_or(node::DEFAULT_ASK_SECS);
    let progress = |s: u64, m: String| eprintln!("… {m} ({s}s)");
    let call = serde_json::json!({"to": to, "question": question, "timeout_seconds": secs});
    let no_meta = serde_json::json!({});
    let result = tokio::select! {
        r = node.call_tool("ask", &call, &no_meta, &progress) => r,
        _ = tokio::signal::ctrl_c() => Err(anyhow::anyhow!("interrupted")),
    };
    // Let a late answer's sender get its ack before the inbox goes away.
    tokio::time::sleep(Duration::from_millis(50)).await;
    node.shutdown();
    println!("{}", result?);
    Ok(())
}

/// Starts agy with a CSRF token chamber knows, so chamber's MCP server inside
/// it can reach agy's language server. Replaces this process.
fn launch_agy(args: &[String]) -> Result<()> {
    let agy = std::env::var("CHAMBER_AGY").unwrap_or_else(|_| "agy".into());
    let mut cmd = std::process::Command::new(&agy);
    cmd.args(args);
    let token = std::env::var(antigravity::TOKEN_VAR)
        .ok()
        .filter(|t| !t.is_empty())
        .unwrap_or_else(|| util::random_hex(24));
    cmd.env(antigravity::TOKEN_VAR, &token)
        .env(antigravity::CHAMBER_TOKEN_VAR, &token);
    let err = cmd.exec();
    Err(err).with_context(|| format!("starting {agy}"))
}
