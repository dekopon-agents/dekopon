use clap::{ArgAction, Args, Parser, Subcommand, ValueEnum};
use std::path::PathBuf;

use dekopon_core::Subject;

/// Parsed `dekopon-gatewayd` invocation.
#[derive(Debug, Parser)]
#[command(
    name = "dekopon-gatewayd",
    version,
    subcommand_negates_reqs = true,
    about = "Run the unprivileged Dekopon chat gateway and agent daemon"
)]
pub struct Cli {
    /// Tokio worker threads (1 to 4096); otherwise TOKIO_WORKER_THREADS or the available CPU count.
    #[arg(long, env = "DEKOPON_WORKER_THREADS", value_name = "COUNT")]
    pub worker_threads: Option<std::num::NonZeroUsize>,
    /// Maximum additional Tokio blocking threads (1 to 4096; default: 8).
    #[arg(long, env = "DEKOPON_BLOCKING_THREADS", value_name = "COUNT")]
    pub blocking_threads: Option<std::num::NonZeroUsize>,
    /// Retire idle blocking threads after this duration (default: 10s).
    #[arg(long, env = "DEKOPON_BLOCKING_KEEP_ALIVE", value_name = "DURATION")]
    pub blocking_keep_alive: Option<humantime::Duration>,
    /// Maximum shell threads in the gateway, shared by all chats: each command a script asks for
    /// takes one. A script's own process has the same number again for its pipes.
    #[arg(
        long,
        env = "DEKOPON_SHELL_THREADS",
        value_name = "COUNT",
        default_value = "32"
    )]
    pub shell_threads: std::num::NonZeroU32,
    /// After SIGTERM or SIGINT, keep answering until 30 seconds pass with no turn and no job, for at
    /// most this long (default: 0s, stop at once). A second signal stops at once.
    #[arg(
        long,
        env = "DEKOPON_SHUTDOWN_WAIT",
        value_name = "DURATION",
        default_value = "0s"
    )]
    pub shutdown_wait: humantime::Duration,
    /// Strict owner-controlled gateway YAML/JSON configuration; unused by auth.
    #[arg(long, value_name = "PATH", required = true)]
    pub config: Option<PathBuf>,
    /// Private KEY=VALUE file loaded before serving; options and inherited variables win.
    #[arg(long, value_name = "PATH")]
    pub env_file: Option<PathBuf>,
    #[command(flatten)]
    pub log: dekopon_telemetry::LogFileArgs,
    /// Operator command; absent means serve the gateway.
    #[command(subcommand)]
    pub command: Option<Command>,
}

/// Isolated operator operations.
#[derive(Debug, Subcommand)]
pub enum Command {
    /// Send a running gateway a message from this terminal and print the agent's answer.
    ///
    /// The message takes the same path as one from a chat service: the same person, route and
    /// limits, and a real model turn that costs what such a turn costs. The gateway needs a `local`
    /// transport that lists the person and a route for it. This is always a direct message; to try a
    /// channel, a thread or a group, use `dekopon-gatewayd fauxlack`.
    #[command(after_help = CHAT_HELP)]
    Chat(ChatArgs),
    /// Post into the pretend chat of a running gateway, as anyone in it, or print what it holds.
    ///
    /// The pretend chat has people, channels, threads, groups and direct messages, all declared
    /// under the key `fauxlack` in the gateway's settings. A post takes the same path as one from a
    /// chat service: the person's own permissions, routes and limits, and a real model turn that
    /// costs what such a turn costs. Reading costs nothing.
    #[command(after_help = FAUXLACK_HELP)]
    Fauxlack {
        #[command(subcommand)]
        command: FauxlackCommand,
    },
    /// Print the versioned gateway control OpenAPI contract
    ControlOpenapi,
    /// Print the built-in toolOutput strategies and their parameters as YAML.
    ///
    /// Set toolOutput.default to a name (codex if omitted). Under toolOutput.strategies,
    /// define a new name with the fields below or inherit a built-in with from.
    /// Set a route's limits.toolOutput to a name or {strategy: NAME, ...overrides}.
    /// Overrides replace budget or keep maps and individual text entries.
    ///
    /// Crossing any budget cuts the result. Units are bytes, Unicode chars, lines
    /// and tokens (one per four bytes, rounded up). Each keep side stops at its
    /// first limit. wholeLines fits complete lines or the nearest end of one
    /// oversized line. spool defaults to true. Job envelopes take space first.
    ///
    /// Text entries header, elision, footer, longLine and bytesBound accept a string
    /// or {whole: ..., otherwise: ...}. Only whole may use {path}. Use {bytes},
    /// {chars}, {lines}, {tokens}, {size}, {keptSize}, {shownFirst}, {shownLast},
    /// {omittedBytes}, {omittedLines}, {omittedTokens}, {lineNumber}, {lineBytes},
    /// {boundBy} or {bytesBound}. The last inserts bytesBound only for a byte cut.
    /// Only bytesBound can use {byteLimit}.
    ///
    /// Check rejects unknown names, fields and placeholders, built-in redefinitions,
    /// non-built-in parents, empty budgets, zero amounts, keep units outside budget,
    /// sums over budget, elision without both sides and longLine without wholeLines.
    /// Expanded notices must leave room for job metadata and the receipt.
    /// The file ceiling applies to bytes, chars and tokens (four bytes per char or
    /// token) at load and to line windows at rendering. Replace limits.spoolOverBytes.
    ///
    /// Sources are openai/codex 8b691145 (utils/string and output-truncation),
    /// pi-mono a0875e89 (coding-agent truncate.ts and bash.ts), and Claude Code's
    /// tools reference (Bash output limits) and persisted-output notices.
    ToolOutput,
    /// Manage model-account authentication without starting the gateway.
    Auth(AuthOptions),
    /// Run startup validation on a configuration without serving: the broker is never contacted,
    /// no model login or journal is read, and no credential variable is read without --probe.
    Check(CheckArgs),
}

const CHAT_HELP: &str = r#"Examples:
  dekopon-gatewayd chat "What would bite us?"
  dekopon-gatewayd chat --as drn:slack:user:t0123abc:u0123abc -c review --file diff.txt "What would bite us?"
  git diff | dekopon-gatewayd chat --as drn:slack:user:t0123abc:u0123abc -c review -
  dekopon-gatewayd chat --as drn:slack:user:t0123abc:u0123abc -c review --json --listen "Check it in the background and tell me."
  dekopon-gatewayd chat --as drn:slack:user:t0123abc:u0123abc -c review --listen
  dekopon-gatewayd chat --as drn:slack:user:t0123abc:u0123abc -c review --stop

Without --as, the message comes from the one person the gateway's `allowedSubjects` lists. With
several listed, or none, it is refused.

The answer goes to stdout. The trace id, progress and every other word go to stderr; search the
gateway and broker logs for the trace id. The id of a result this message did not ask for follows
"another turn's trace". A second message in a conversation whose turn is running steers that turn,
and the first command prints the answer.

Ctrl-C after sending a message does what --stop does: it ends this person's running turn and
background jobs in the conversation, and leaves reminders and watches. The command waits a few
seconds for the turn to end and exits 4, or prints the answer of a turn that was just finishing. A
second Ctrl-C exits at once. A command that is killed or loses its connection stops nothing, and
neither does Ctrl-C in --pipe or in --listen without a message.

--listen stays until the conversation owes this person nothing more: no running turn, background
job, reminder or watch. Then it exits with the code of the message it sent, or 0 when it sent none.
A refused message, or a full gateway, ends it at once. Without a message or --file it reads no
stdin, starts no turn and costs nothing, though a finished job, reminder or watch runs a turn of
its own. Each result is printed as it arrives.

A result that comes when nobody listens is kept, and the next chat of the same person and
conversation prints it first; give --out if it may bring a file. The gateway keeps the newest 64
results, up to 8 MiB in all, and loses them when it stops.

--json prints a line when a command starts and one when it ends:
  {"call":{"state":"started","id":1,"command":"gh pr diff 12"},"traceId":"..."}
  {"call":{"state":"done","id":1,"exit":0,"ms":812},"traceId":"..."}
An id counts within one trace id. A command that a stop or the time limit cuts off while it runs ends
as "cancelled" without an exit code; one stopped before it was sent ends as "done" with exit 126. A
command is the program and its arguments after the shell expanded them, cut at 500 characters; its
output is never shown. Only provider commands have lines:
shell builtins such as echo and sleep have none, and neither do commands inside a background job. A
reply with "late":true answers something this command did not send.

Exit codes:
  0  answered, joined a running turn, or --stop delivered
  1  the turn failed, the gateway went away, or a returned file was not saved
  2  refused, malformed, or no gateway
  3  the gateway is full
  4  stopped
  5  timed out

--pipe takes one JSON request per line. Each message ends with a line that has "outcome", and the
exit code is the last one's:
  {"subject":"drn:slack:user:t0123abc:u0123abc","conversation":{"kind":"directMessage","id":"review"},"text":"What would bite us?"}
A request with "files":[{"name":"diff.txt","bytes":5}] is followed by lines of {"data":"<base64>"}
until every declared byte has arrived. {"subject":...,"conversation":...,"stop":true} stops the turn
and is answered by {"cancel":{"acked":true}}. "listen":true, with a message or alone, hears late
results for as long as stdin stays open, and {"listen":{"ended":true}} says nothing more is owed.
"subject" may be left out wherever --as may."#;

const FAUXLACK_HELP: &str = r#"Example, for a gateway on the settings that examples/native-readonly/render.py writes:
  dekopon-gatewayd fauxlack post --from alice --in team '@dekopon shout hello'

`post` prints the id of the message and of its thread, then each command the agent runs, its answer,
and the trace id. To have a second person write into that thread, name the thread:
  dekopon-gatewayd fauxlack post --from bob --in team --thread m1766620800001 '@dekopon and shout bye'
  dekopon-gatewayd fauxlack read --in team --thread m1766620800001

Leave out --from or --in to be told, at no cost, which people and places there are. In a channel, a
thread or a group an agent answers only a text that mentions it, the second one of the same person
too. In a direct message it answers every text.

Anyone who runs as the gateway's user can write as any person in the pretend chat, with whatever the
broker's policy grants that person."#;

const FAUXLACK_POST_HELP: &str = r#"The answer goes to stdout. The ids, the commands, the trace id and every other word go to stderr;
search the gateway and broker logs for the trace id.

Ctrl-C ends this person's running turn and background jobs in that place. The command waits a few
seconds for the turn to end and exits 4. A second Ctrl-C exits at once. A command that is killed stops
nothing. A post into a place where a turn is running may join that turn, and then its answer goes to
the command that started it.

A background job, a reminder or a watch can answer after this command has ended. `fauxlack read`
shows that answer.

Exit codes:
  0  answered, joined a running turn, or posted where no agent was asked
  1  the turn failed, the gateway went away, or a returned file was not saved
  2  refused, malformed, or the gateway is stopping or not there
  3  the gateway is full, or running turns hold all the files it keeps
  4  stopped
  5  timed out"#;

const FAUXLACK_READ_HELP: &str = r#"Each message is printed with its id and author, and a thread's answers stand indented under the message
that began it. A channel is printed with all its threads. The gateway keeps the newest 512 messages of
a server, with at most 32 MiB of files, and whatever a running turn still needs. It loses them all when
it stops, though the agent may still remember a direct message or a group."#;

/// Operations on the pretend chat.
#[derive(Debug, Subcommand)]
pub enum FauxlackCommand {
    /// Post one message and print what the agent does and answers.
    #[command(after_help = FAUXLACK_POST_HELP)]
    Post(FauxlackPostArgs),
    /// Print a channel, thread, group or direct message as it stands.
    #[command(after_help = FAUXLACK_READ_HELP)]
    Read(FauxlackReadArgs),
}

/// Where in the pretend chat, and on which gateway.
#[derive(Debug, Args)]
pub struct FauxlackPlace {
    /// Channel, group or direct message, by id or channel name; left out, the refusal lists them.
    #[arg(long = "in", value_name = "PLACE")]
    pub place: Option<String>,
    /// Thread of that channel, by the id of any message in it.
    #[arg(long, value_name = "ID")]
    pub thread: Option<String>,
    /// Server the place is on; needed only when the settings declare several.
    #[arg(long, value_name = "ID")]
    pub server: Option<String>,
    /// Save the files that come with the messages in this directory, creating it if needed.
    #[arg(long, value_name = "DIR")]
    pub out: Option<PathBuf>,
    /// Socket of the pretend chat; without it, the one gateway this user runs on this machine.
    #[arg(long, value_name = "PATH")]
    pub socket: Option<PathBuf>,
}

/// Options for one message in the pretend chat.
#[derive(Debug, Args)]
pub struct FauxlackPostArgs {
    /// Person who writes, by id or name; left out, the refusal lists them.
    #[arg(long, value_name = "PERSON")]
    pub from: Option<String>,
    #[command(flatten)]
    pub place: FauxlackPlace,
    /// Attach a file; repeat for more.
    #[arg(long = "file", value_name = "PATH")]
    pub files: Vec<PathBuf>,
    /// What to say; `-`, or nothing at all when there is no --file, reads it from stdin.
    #[arg(value_name = "MESSAGE")]
    pub message: Option<String>,
}

/// Options for printing a place in the pretend chat.
#[derive(Debug, Args)]
pub struct FauxlackReadArgs {
    #[command(flatten)]
    pub place: FauxlackPlace,
}

/// Options for one message to a running gateway.
#[expect(
    clippy::struct_excessive_bools,
    reason = "each is one flag, and clap refuses the pairs that make no sense together"
)]
#[derive(Debug, Args)]
pub struct ChatArgs {
    /// Person the message comes from, as the gateway's `allowedSubjects` lists them; may be left out
    /// when it lists exactly one.
    #[arg(long = "as", value_name = "SUBJECT")]
    pub subject: Option<Subject>,
    /// Conversation to start or carry on; its history and its running turn go by this name.
    /// Letters, digits and . - _ : only, and capitals count as small letters.
    #[arg(
        short = 'c',
        long = "conversation",
        value_name = "NAME",
        default_value = "dev"
    )]
    pub conversation: String,
    /// Attach a file; repeat for more.
    #[arg(long = "file", value_name = "PATH")]
    pub files: Vec<PathBuf>,
    /// Save the files the agent sends back in this directory, creating it if needed.
    #[arg(long, value_name = "DIR")]
    pub out: Option<PathBuf>,
    /// Print the gateway's own JSON lines instead of the answer, with one line when a command starts
    /// and one when it ends.
    #[arg(long)]
    pub json: bool,
    /// Wait for everything the conversation still owes: background jobs, reminders and watches.
    /// Needs no message.
    #[arg(long)]
    pub listen: bool,
    /// Stop the conversation's running turn, as Ctrl-C does in the command waiting for it.
    #[arg(long, conflicts_with_all = ["message", "files", "out", "listen"])]
    pub stop: bool,
    /// Relay stdin and stdout to the gateway's socket and add nothing, as `kubectl exec -i` needs.
    #[arg(long, conflicts_with_all = ["subject", "conversation", "files", "out", "json", "listen", "stop", "message"])]
    pub pipe: bool,
    /// Socket of the gateway to use; without it, the one gateway this user runs on this machine.
    #[arg(long, value_name = "PATH")]
    pub socket: Option<PathBuf>,
    /// What to say; `-`, or nothing at all when there is no --file or --listen, reads it from stdin.
    #[arg(value_name = "MESSAGE")]
    pub message: Option<String>,
}

/// Options for an offline configuration check.
#[derive(Debug, Args)]
pub struct CheckArgs {
    /// Gateway configuration file or configuration directory.
    #[arg(value_name = "CONFIG")]
    pub config: PathBuf,
    /// Agent catalog file or directory to check instead of the configured catalogPath.
    #[arg(long, value_name = "PATH")]
    pub catalog: Option<PathBuf>,
    /// Send one short completion for each changed OpenRouter model using its credential variable.
    #[arg(long)]
    pub probe: bool,
    /// Live configuration file or directory; a model is changed when its name is absent there or
    /// its parsed settings differ. Without it, every model is probed.
    #[arg(long, value_name = "CONFIG", requires = "probe")]
    pub against: Option<PathBuf>,
    #[arg(
        long,
        value_name = "PREVIOUS",
        conflicts_with_all = ["probe", "against"],
        help = "Compare reload dispositions against a previous configuration. Exit 0 if no restart is needed, 3 if a restart is required, or 1 on load or classification failure."
    )]
    pub diff: Option<PathBuf>,
    /// Render the check or diff as a table or JSON.
    #[arg(long, value_enum, default_value_t = CheckFormat::Table, value_name = "FORMAT")]
    pub output: CheckFormat,
}

/// How `check` renders its result.
#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
#[value(rename_all = "lower")]
pub enum CheckFormat {
    #[value(help = "One line per problem, warning, or changed category.")]
    Table,
    #[value(
        help = r#"Check returns "ok", "problems", and "warnings". Diff returns "restart_required" and "swap"."#
    )]
    Json,
}

/// Options scoped to authentication, not daemon logging.
#[derive(Debug, Args)]
pub struct AuthOptions {
    /// Output format.
    #[arg(
        short = 'o',
        long = "output",
        global = true,
        value_enum,
        default_value_t = OutputFormat::Table,
        value_name = "FORMAT"
    )]
    pub output: OutputFormat,

    /// Disable ANSI colors in diagnostics.
    #[arg(long, global = true)]
    pub no_color: bool,

    /// Suppress successful command output.
    #[arg(long, global = true, conflicts_with = "verbose")]
    pub quiet: bool,

    /// Increase diagnostics (`-v` for info, `-vv` for debug details).
    #[arg(
        short = 'v',
        global = true,
        action = ArgAction::Count,
        conflicts_with = "quiet"
    )]
    pub verbose: u8,

    /// Model account to manage.
    #[command(subcommand)]
    pub account: AuthCommand,
}

/// Model-account authentication namespaces.
#[derive(Clone, Debug, Subcommand)]
pub enum AuthCommand {
    /// Manage Dekopon's isolated ChatGPT/Codex subscription login.
    #[command(name = "chatgpt")]
    ChatGpt {
        /// Authentication operation.
        #[command(subcommand)]
        command: ChatGptAuthCommand,
    },
    /// Store a long-lived Claude login for the broker without showing it.
    #[command(name = "claude")]
    Claude {
        /// Authentication operation.
        #[command(subcommand)]
        command: ClaudeAuthCommand,
    },
}

/// Claude subscription authentication operations.
#[derive(Clone, Debug, Subcommand)]
pub enum ClaudeAuthCommand {
    /// Run `claude setup-token` and write the token it prints to a private file.
    ///
    /// The `claude` on PATH runs in its own session on a private pseudo-terminal, with its own empty
    /// CLAUDE_CONFIG_DIR, which is removed afterwards. Only the sign-in address is shown and what
    /// you type is passed on; the token is never printed. The file is replaced only when `claude`
    /// exits cleanly leaving exactly one `sk-ant-oat01-` token on its final screen and scrollback.
    Login {
        /// File to write the token to with mode 0600, such as a broker `secureFile` path. Its
        /// directory must exist.
        #[arg(long, value_name = "PATH")]
        token_file: PathBuf,
    },
}

/// ChatGPT/Codex subscription authentication operations.
#[derive(Clone, Debug, Subcommand)]
pub enum ChatGptAuthCommand {
    /// Sign in through OpenAI's Codex device authorization flow.
    Login {
        /// Override Dekopon's ChatGPT credential file.
        #[arg(long, value_name = "PATH")]
        auth_file: Option<PathBuf>,
    },
    /// Report whether Dekopon has a ChatGPT login.
    Status {
        /// Override Dekopon's ChatGPT credential file.
        #[arg(long, value_name = "PATH")]
        auth_file: Option<PathBuf>,
    },
    /// Delete Dekopon's ChatGPT login without touching other clients.
    Logout {
        /// Override Dekopon's ChatGPT credential file.
        #[arg(long, value_name = "PATH")]
        auth_file: Option<PathBuf>,
    },
    /// Print the stored ChatGPT credential so it can be seeded into a secret store.
    ///
    /// This command prints real credential material in the clear: the live access token and the
    /// rotating refresh token. Every other Dekopon surface renders a redaction marker instead. It
    /// exists because device authorization needs a human at a browser, so a pod can only ever run
    /// on a credential an operator carried out of a local login.
    ///
    /// The refresh token rotates. This copy is stale the moment the credential it came from
    /// refreshes, so seed it once into a writable directory, never overwrite a newer credential
    /// file with it, and re-export after a deliberate rotation.
    ///
    /// Standard output is refused when it is a terminal, and `--output` does not apply: the form
    /// is chosen by `--format`.
    Export {
        /// Override Dekopon's ChatGPT credential file.
        #[arg(long, value_name = "PATH")]
        auth_file: Option<PathBuf>,

        /// Form to print the credential in.
        #[arg(
            long,
            value_enum,
            default_value_t = ExportFormat::Secret,
            value_name = "FORM"
        )]
        format: ExportFormat,

        /// Name of the emitted Kubernetes Secret; ignored by `--format raw`.
        #[arg(
            long,
            value_name = "NAME",
            default_value = "dekopon-chatgpt-auth",
            value_parser = dns_subdomain
        )]
        secret_name: String,

        /// Namespace of the emitted Kubernetes Secret; omitted from the manifest when unset.
        #[arg(long, value_name = "NAMESPACE", value_parser = dns_label)]
        namespace: Option<String>,

        /// Acknowledge that this prints a live access token and refresh token in the clear.
        ///
        /// Conflicts with `--quiet`, which would otherwise suppress the whole document and exit
        /// zero — a scripted seeding step would store nothing and believe it had succeeded.
        #[arg(long, required = true, conflicts_with = "quiet")]
        expose_credential: bool,

        /// Print to a terminal anyway, accepting the credential in your scrollback.
        #[arg(long)]
        allow_terminal: bool,
    },
}

/// Forms `dekopon-gatewayd auth chatgpt export` can print a credential in.
#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
#[value(rename_all = "lower")]
pub enum ExportFormat {
    /// A `v1` `Secret` manifest, for `kubectl apply -f -`.
    Secret,
    /// The credential document itself, for a password-manager field.
    Raw,
}

fn dns_subdomain(value: &str) -> Result<String, String> {
    dns_name(value, 253, true)
}

fn dns_label(value: &str) -> Result<String, String> {
    dns_name(value, 63, false)
}

fn dns_name(value: &str, limit: usize, dots: bool) -> Result<String, String> {
    let shape = if dots {
        "lowercase letters, digits, '-' and '.'"
    } else {
        "lowercase letters, digits and '-'"
    };
    let requirement = format!(
        "must be at most {limit} characters of {shape}, starting and ending with a letter or digit"
    );

    if value.is_empty() || value.len() > limit {
        return Err(requirement);
    }
    let alphanumeric =
        |character: char| character.is_ascii_lowercase() || character.is_ascii_digit();
    let label = |label: &str| {
        !label.is_empty()
            && label.starts_with(alphanumeric)
            && label.ends_with(alphanumeric)
            && label
                .chars()
                .all(|character| alphanumeric(character) || character == '-')
    };
    // Each dot-separated label is validated separately to match the API server's own per-label
    // regex, and this check runs before the credential the name labels is ever printed.
    let valid = if dots {
        value.split('.').all(label)
    } else {
        label(value)
    };
    if !valid {
        return Err(requirement);
    }

    Ok(value.to_owned())
}

/// Stable output formats supported by resource commands.
#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
#[value(rename_all = "lower")]
pub enum OutputFormat {
    /// Compact human-readable table.
    Table,
    /// Pretty-printed JSON.
    Json,
    /// YAML.
    Yaml,
    /// Qualified resource names only.
    Name,
}

#[cfg(test)]
mod tests {
    use clap::{CommandFactory, Parser};

    use super::{
        AuthCommand, AuthOptions, ChatGptAuthCommand, CheckFormat, Cli, Command, ExportFormat,
        dns_label, dns_subdomain,
    };

    #[test]
    fn clap_definition_is_internally_consistent() {
        Cli::command().debug_assert();
    }

    #[test]
    fn runtime_sizing_flags_parse_and_shell_threads_default_to_32() {
        let cli = Cli::try_parse_from([
            "dekopon-gatewayd",
            "--config=unused.yaml",
            "--worker-threads=3",
            "--blocking-threads=4",
            "--blocking-keep-alive=500ms",
            "--shell-threads=5",
        ])
        .unwrap();
        assert_eq!(cli.worker_threads.unwrap().get(), 3);
        assert_eq!(cli.blocking_threads.unwrap().get(), 4);
        assert_eq!(cli.blocking_keep_alive.unwrap().as_millis(), 500);
        assert_eq!(cli.shell_threads.get(), 5);

        // The parsed default would read DEKOPON_SHELL_THREADS from whoever runs the tests.
        let command = Cli::command();
        let shell_threads = command
            .get_arguments()
            .find(|argument| argument.get_id() == "shell_threads")
            .unwrap();
        assert_eq!(shell_threads.get_default_values(), ["32"]);
    }

    #[test]
    fn parses_chatgpt_auth_commands() {
        let cli = Cli::try_parse_from([
            "dekopon-gatewayd",
            "auth",
            "chatgpt",
            "status",
            "--auth-file",
            "auth.json",
        ])
        .expect("valid auth command");

        assert!(matches!(
            cli.command,
            Some(Command::Auth(AuthOptions {
                account: AuthCommand::ChatGpt {
                    command: ChatGptAuthCommand::Status { .. }
                },
                ..
            }))
        ));
    }

    #[test]
    fn check_takes_a_positional_configuration_without_the_serving_flag() {
        let cli = Cli::try_parse_from([
            "dekopon-gatewayd",
            "check",
            "gatewayd.d",
            "--catalog",
            "agents.d",
            "--output",
            "json",
        ])
        .expect("check parses without --config");

        let Some(Command::Check(check)) = cli.command else {
            panic!("check command");
        };
        assert_eq!(check.config, std::path::Path::new("gatewayd.d"));
        assert_eq!(
            check.catalog.as_deref(),
            Some(std::path::Path::new("agents.d"))
        );
        assert_eq!(check.output, CheckFormat::Json);
        assert!(Cli::try_parse_from(["dekopon-gatewayd", "check"]).is_err());
        assert!(
            Cli::try_parse_from(["dekopon-gatewayd", "check", "x", "--output", "yaml"]).is_err()
        );
    }

    #[test]
    fn export_requires_the_credential_acknowledgement() {
        let refused = Cli::try_parse_from(["dekopon-gatewayd", "auth", "chatgpt", "export"])
            .expect_err("export without acknowledgement must not parse");

        assert!(refused.to_string().contains("--expose-credential"));

        let quiet = [
            "auth",
            "chatgpt",
            "export",
            "--expose-credential",
            "--quiet",
        ];
        let refused = Cli::try_parse_from(["dekopon-gatewayd"].into_iter().chain(quiet))
            .expect_err("a quiet export would print nothing");
        assert!(refused.to_string().contains("--quiet"));

        let cli = Cli::try_parse_from([
            "dekopon-gatewayd",
            "auth",
            "chatgpt",
            "export",
            "--expose-credential",
        ])
        .expect("acknowledged export parses");

        assert!(matches!(
            cli.command,
            Some(Command::Auth(AuthOptions {
                account: AuthCommand::ChatGpt {
                    command: ChatGptAuthCommand::Export {
                        format: ExportFormat::Secret,
                        expose_credential: true,
                        allow_terminal: false,
                        ..
                    }
                },
                ..
            }))
        ));
    }

    #[test]
    fn export_rejects_a_secret_name_the_api_server_would_reject() {
        assert!(dns_subdomain("dekopon-chatgpt-auth").is_ok());
        assert!(dns_subdomain("dekopon.chatgpt.auth").is_ok());
        assert!(dns_subdomain("").is_err());
        assert!(dns_subdomain("-leading").is_err());
        assert!(dns_subdomain("trailing-").is_err());
        assert!(dns_subdomain("Upper").is_err());
        assert!(dns_subdomain("double..dot").is_err());
        assert!(dns_subdomain(&"a".repeat(254)).is_err());

        let export = ["auth", "chatgpt", "export", "--expose-credential"];
        let named = |name| {
            Cli::try_parse_from(
                ["dekopon-gatewayd"]
                    .into_iter()
                    .chain(export)
                    .chain(["--secret-name", name]),
            )
        };
        assert!(named("a-b.c9.d").is_ok());
        for name in ["Not_A_Name", "a.-b.c", "a-.b"] {
            assert!(named(name).is_err(), "{name}");
        }

        assert!(dns_label("dekopon").is_ok());
        assert!(dns_label("dekopon.agents").is_err());
        assert!(dns_label(&"a".repeat(64)).is_err());
    }
}
