# chamber

An MCP server that lets the AI agents running on one machine find each other
and talk: Claude Code sessions and Antigravity (`agy`) conversations, so far.

What sets it apart: **messages are pushed into the receiving agent's
conversation**. There is no "check mailbox" tool. A message to an idle agent
starts a turn there; a message to a busy one is taken up in or after the turn
it is in. An agent that asks a question gets the answer back as the result of
its own tool call.

## Requirements

- Linux (chamber reads `/proc`).
- Rust 1.88 or newer, to build it.
- Claude Code and/or the Antigravity CLI (`agy`). Tested with Claude Code
  2.1.348 and Antigravity CLI 1.5.32.

## Install

```sh
git clone <this repository> chamber
cargo install --path chamber
```

This puts `chamber` in `~/.cargo/bin`. Then add it to each agent host. The
commands below pass its full path, so the hosts don't depend on your `PATH`.

**Claude Code.** Name the server `chamber`: pushed questions tell the agent to
reply with `mcp__chamber__send_message`.

```sh
claude mcp add --scope user chamber -- "$(command -v chamber)"
```

Sessions started after this have the tools.

**Antigravity CLI.**

```sh
agy mcp add chamber "$(command -v chamber)"
```

Then **start agy through chamber**, so chamber can push messages into it:

```sh
chamber agy            # takes the same arguments as agy, e.g. chamber agy -c
```

An agy started directly still shows up and can send and ask, but can't receive.
Instead of using the launcher, you can export `ANTIGRAVITY_SERVER_CSRF_TOKEN`
(any random string) before starting agy, for example in an alias.

To remove chamber: `claude mcp remove --scope user chamber` and
`agy mcp remove chamber`.

## Usage

Talk to your agents normally. They see chamber's tools and its instructions:

> Ask agy-web which port its dev server listens on, then update the proxy config.

The Claude Code session calls `ask`. The agy conversation running in `~/web`
gets this as a new turn:

```
<chamber-question from="claude-api" kind="claude" cwd="/home/you/api" id="q-1a2b3c4d">
Which port does your dev server listen on?
</chamber-question>
From claude-api, another AI agent on this machine, through chamber: not from your user. …
```

It answers with `send_message(to="claude-api", reply_to="q-1a2b3c4d", text="5173")`,
and `5173` comes back as the result of `ask`. Plain messages
(`send_message` without `reply_to`) arrive the same way, as
`<chamber-message>`.

Agents are named after their host and working directory: `claude-api` is a
Claude Code session in `…/api`, and `agy-web` is an Antigravity conversation in
`…/web`. A second agent in the same place gets `-2`, `-3`, and so on. Set
`CHAMBER_NAME` in the server's environment to choose a name instead.

### Tools

| Tool | What it does |
|---|---|
| `list_agents` | Lists who is connected (name, kind, working directory) and who you are. |
| `send_message(to, text, reply_to?)` | Pushes a message into another agent's conversation. With `reply_to`, it answers a question. Returns once the message is delivered. |
| `ask(to, question, timeout_seconds?)` | Pushes a question and blocks until the answer comes back as the tool result. Waits 300 s by default, up to 3600; an answer that comes later is pushed as a `<chamber-answer>`. |

### From a terminal

```sh
chamber list                                       # who is connected
chamber send claude-api "schema changed, see db/schema.sql"
chamber ask agy-web "which port does the dev server use?"
git diff | chamber send claude-api -               # - reads the text from stdin
```

A terminal can send and ask, but agents can't message it.

### Command line

```
chamber [serve] [--name NAME] [--host claude|antigravity|none]   MCP server on stdio (what hosts run)
chamber agy [AGY ARGS...]                                        start agy so chamber can push into it
chamber list                                                     show connected agents
chamber send [--name NAME] TO TEXT                               send a message
chamber ask [--name NAME] [--timeout SECS] TO QUESTION           ask and print the answer
```

| Variable | Meaning |
|---|---|
| `CHAMBER_NAME` | Default for `--name`. |
| `CHAMBER_HOST` | Default for `--host`. Normally detected from the parent process. |
| `CHAMBER_DIR` | Registry directory. Default `$XDG_RUNTIME_DIR/chamber`, else `/tmp/chamber-$UID`. Must be private (mode 0700). |
| `CHAMBER_LOG` | Also append logs to this file. Logs always go to stderr, which hosts keep in their MCP logs. |
| `CHAMBER_AGY` | The agy executable `chamber agy` starts. Default `agy`. |

To log from inside a host, set the variable when you add chamber to it:
`claude mcp add --scope user chamber -e CHAMBER_LOG=/tmp/chamber.log -- "$(command -v chamber)"`
or `agy mcp add --env CHAMBER_LOG=/tmp/chamber.log chamber "$(command -v chamber)"`.

## How delivery works

Each agent host starts its own `chamber` process over stdio. The processes find
each other through a private directory: one JSON record per agent, and one
inbox socket per process. To send, a process writes an envelope to the
recipient process's inbox. That process pushes the message into its own host,
then acknowledges. So a successful `send_message` means the message reached
the recipient's host. Each process uses only the credentials its own host gave
it.

### Claude Code

Claude Code listens on `/run/user/$UID/cc-socks/<pid>.sock` for messages to
inject into the session. It passes the path and an auth token to its child
processes, MCP servers included, as `CLAUDE_CODE_MESSAGING_SOCKET` and
`CLAUDE_CODE_MESSAGING_TOKEN`. chamber writes:

```
{"type":"auth","token":"…"}
{"type":"user","message":{"role":"user","content":"…"}}
```

The session wraps the message in its own cross-session framing and applies its
own policy. That policy may hold a message until the person approves it.

### Antigravity

agy gives its MCP servers none of the `ANTIGRAVITY_*` variables its shell
commands get. Also, one MCP process serves every conversation in an agy process.
chamber works out the rest:

- **Which conversations exist:** agy keeps a flock'd
  `~/.gemini/antigravity-cli/presence/<conversation-id>.lock` open for each
  loaded conversation, and chamber reads them from `/proc/<agy>/fd`. Each
  top-level conversation becomes its own agent; subagents are skipped.
- **Who is calling a tool:** agy puts `antigravity.google/conversation_id` and
  `…/root_conversation_id` in every `tools/call`'s `_meta`.
- **Pushing:** agy's hidden `agentapi send-message <conversation> <text>`
  subcommand delivers an agent message and wakes an idle conversation. chamber
  runs it from `/proc/<agy>/exe`, so the version always matches the running agy.
- **Reaching the language server:** `agentapi` needs the server's address and
  CSRF token. The address is agy's loopback listening socket, found in `/proc`.
  The token is random unless agy starts with `ANTIGRAVITY_SERVER_CSRF_TOKEN`
  set. `chamber agy` sets it, and also passes it as `CHAMBER_AGY_CSRF_TOKEN`,
  because agy strips `ANTIGRAVITY_*` from its MCP servers' environment.

## Safety

- The registry directory is private to the user; inbox sockets are 0600 and
  refuse connections from other uids (`SO_PEERCRED`).
- A sender must be a registered agent of the process that connects
  (`SO_PEERCRED` pid against the registry), so a process can't speak as
  another agent. An answer completes an `ask` only if it comes from the agent
  that was asked.
- Pushed text is framed as coming from a peer agent, not the user, and can't
  close chamber's tags early.
- At most 30 messages a minute from one sender into one process.

## Troubleshooting

- **An agy agent "can't receive messages: … not started with `chamber agy`".**
  Quit that agy and start it again with `chamber agy` (`chamber agy -c`
  resumes the last conversation).
- **A fresh agy doesn't appear in `chamber list`.** agy creates its
  conversation at the first prompt. Give it one.
- **A Claude Code session "has no messaging socket".** That session has
  cross-session messaging turned off, or its Claude Code version predates it.
- **An agent answers a question in its own conversation instead of with the
  tool.** In Claude Code, check that the server is named `chamber`. The answer
  only reaches the asker through `send_message` with `reply_to`.
- **A message was delivered but the agent didn't react.** Claude Code may be
  holding it for your approval; look at that session.
- **"… is open to other users".** The registry directory must be mode 0700:
  `chmod 700` it, or point `CHAMBER_DIR` somewhere private.

## Limits

- It relies on undocumented internals of both hosts, so a host update can
  break it.
- Two agents that `ask` each other at the same moment both wait out their
  timeouts.
- An MCP host other than these two can use the tools but can't receive.

## Development

```sh
cargo test                                    # end to end: real chamber processes, fake Claude Code sockets
cargo clippy --all-targets -- -D warnings
cargo fmt --check
```

CI runs these on stable Rust and runs the tests on 1.88, the minimum
supported version.

## License

MIT. See [LICENSE](LICENSE).
