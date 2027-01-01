use dekopon_process::{ExitCode, LimitExceeded};
use serde_json::Value;
use std::collections::BTreeSet;

use crate::{CapabilityInvoker, limits::Budget};

pub(crate) mod awk;

pub(crate) mod cap;
pub(crate) mod encode;
pub(crate) mod jobs;
pub(crate) mod jq;
pub(crate) mod misc;
pub(crate) mod text;
pub(crate) mod xargs;

#[derive(Clone, Copy, Debug)]
pub(crate) enum Lookup {
    Found,
    Missing,
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) enum ExitMeaning {
    Status,
    FalseTest,
}

#[derive(Debug)]
pub(crate) struct CommandResult {
    pub lookup: Lookup,
    pub job: Option<jobs::Display>,
    pub value: Value,
    pub status: ExitCode,
    pub meaning: ExitMeaning,
    pub suppress_newline: bool,
    pub merged: crate::interp::CapturedBytes,
}

impl CommandResult {
    pub(crate) fn value(value: Value) -> Self {
        Self {
            value,
            ..Self::status(ExitCode::SUCCESS)
        }
    }

    pub(crate) fn status(status: ExitCode) -> Self {
        Self {
            value: Value::Null,
            status,
            meaning: ExitMeaning::Status,
            suppress_newline: false,
            lookup: Lookup::Found,
            job: None,
            merged: Default::default(),
        }
    }

    pub(crate) fn test(truth: bool) -> Self {
        if truth {
            Self::status(ExitCode::SUCCESS)
        } else {
            Self {
                meaning: ExitMeaning::FalseTest,
                ..Self::status(ExitCode::FAILURE)
            }
        }
    }

    pub(crate) fn missing() -> Self {
        Self {
            lookup: Lookup::Missing,
            ..Self::status(ExitCode::NOT_FOUND)
        }
    }

    pub(crate) fn without_newline(mut self) -> Self {
        self.suppress_newline = true;
        self
    }

    pub(crate) fn lines(lines: Vec<String>) -> Self {
        if lines.is_empty() {
            return Self::status(ExitCode::SUCCESS);
        }
        Self::value(Value::String(lines.join("\n")))
    }
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum CommandFailure {
    Status { message: String, status: ExitCode },
    Fatal(FatalError),
}

impl CommandFailure {
    pub(crate) fn cause(self) -> String {
        match self {
            Self::Status { message, .. } => message,
            Self::Fatal(fatal) => crate::interp::fatal_message(&fatal),
        }
    }

    pub(crate) fn usage(message: impl Into<String>) -> Self {
        Self::Status {
            message: message.into(),
            status: ExitCode::SYNTAX,
        }
    }

    pub(crate) fn failed(message: impl Into<String>) -> Self {
        Self::Status {
            message: message.into(),
            status: ExitCode::FAILURE,
        }
    }
}

impl CommandFailure {
    pub(crate) fn failed_as(self, failed: ExitCode) -> Self {
        match self {
            Self::Status { message, status } if status == ExitCode::FAILURE => Self::Status {
                message,
                status: failed,
            },
            other @ (Self::Status { .. } | Self::Fatal(_)) => other,
        }
    }

    pub(crate) fn naming(self, command: &str, path: &str) -> Self {
        let (message, status) = match self {
            Self::Status { message, status } => (message, status),
            Self::Fatal(fatal) => return Self::Fatal(fatal),
        };
        let cause = message
            .strip_prefix(command)
            .and_then(|rest| rest.strip_prefix(": "))
            .unwrap_or(&message);
        let named = cause
            .strip_prefix("fs: ")
            .unwrap_or(cause)
            .strip_prefix(path)
            .is_some_and(|rest| rest.starts_with([':', ' ']));
        let message = if named {
            format!("{command}: {cause}")
        } else {
            format!("{command}: {path}: {cause}")
        };
        Self::Status { message, status }
    }
}

impl From<LimitExceeded> for CommandFailure {
    fn from(limit: LimitExceeded) -> Self {
        Self::Fatal(FatalError::Limit(limit))
    }
}

impl From<LimitExceeded> for FatalError {
    fn from(limit: LimitExceeded) -> Self {
        Self::Limit(limit)
    }
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum FatalError {
    Asked,
    Limit(LimitExceeded),
    OutOfMemory,
    Process(crate::script_process::ProcessError),
    Unsupported(String),
    Assertion(String),
    IncompleteCapture { omitted: u64 },
}

impl FatalError {
    pub(crate) fn is_the_scripts_own(&self) -> bool {
        match self {
            Self::Unsupported(_) | Self::Assertion(_) | Self::IncompleteCapture { .. } => true,
            Self::Asked | Self::Limit(_) | Self::OutOfMemory | Self::Process(_) => false,
        }
    }

    pub(crate) fn after(self, first: Option<Self>) -> Self {
        match first {
            Some(first) if !first.is_the_scripts_own() || self.is_the_scripts_own() => first,
            Some(_) | None => self,
        }
    }
}

pub(crate) struct BuiltinContext<'a> {
    pub invoker: &'a dyn CapabilityInvoker,
    pub budget: &'a mut Budget,
    pub jobs: &'a mut crate::job::ScriptJobs,
    pub failures: &'a mut crate::interp::failures::Failures,
}

impl BuiltinContext<'_> {
    pub(crate) fn authorize(&self, capability: &str, input: Value) -> Result<(), CommandFailure> {
        crate::interp::check_host_action(self.invoker, capability, input, self.budget.tree())
            .map_err(CommandFailure::from)
    }
}

macro_rules! operands {
    ($example:literal) => {
        concat!(
            "Input operands are read in order, as many as you name: `",
            $example,
            "`. Each names a buffer from `> NAME` in this script, else a workspace path, read \
             through `fs cat PATH` under `fs.read` for one capability call."
        )
    };
}

macro_rules! one_operand {
    () => {
        "An input operand names a buffer from `> NAME` in this script, else a workspace path, read \
         through `fs cat PATH` under `fs.read`."
    };
}

macro_rules! patterns {
    ($example:literal) => {
        concat!(
            "\nWithout `-E` a pattern is a basic one and works as in GNU: `\\|`, `\\+`, `\\?`, `\\(` and \
             `\\{` are operators, and the bare characters are text. Where alternatives overlap, the \
             first one written wins: `",
            $example,
            "`."
        )
    };
}

macro_rules! builtins {
    ($($variant:ident => $name:expr, $help:expr;)*) => {
        #[derive(Clone, Copy, Debug, Eq, PartialEq)]
        pub(crate) enum Builtin {
            $($variant,)*
        }

        const BUILTINS: &[(Builtin, &str, &str)] = &[$((Builtin::$variant, $name, $help),)*];
    };
}

const BASH_HELP: &str = "run a script you saved: `bash FILE [ARG]...`. `sh` is the same.
`echo 'echo \"hi $1\"; exit 3' > hi.sh; bash hi.sh Ann; echo $?` prints `hi Ann`, then `3`.
FILE starts clean: it has its own `$0`, `$1` and `$@`, and none of your variables, functions or `set`
options. `exit` or an error ends only FILE. It sees your `> NAME` files, and you see those it writes.
Its commands need the same permissions as if you typed them, and share this script's time, output and
calls. To run it again in a later message, save it to the workspace: `CMD | fs put NAME`.
There are no flags: put `set -e` in the file. To keep its functions and variables, use `source FILE`.
In `case`, `[[ == ]]`, `[[ != ]]`, prefix and suffix removal and substitution, quote literal parts.
Unquoted `*`, `?` and brackets are globs. `f=a.tar.gz; echo \"${f%.*}\"` prints `a.tar`. Double the
`#` or `%` for the longest match. `${f/x/y}` replaces the first match, `${f//x/y}` all matches.
Compare saved output literally with `[[ $actual == \"$saved\" ]]`. Unquoted, `$saved` is a pattern
and the backslash in `\\\"` escapes the quote.";

const SOURCE_HELP: &str = "run a script you saved, in this shell: `source FILE [ARG]...` or `. FILE [ARG]...`. Its functions
and variables stay.
`echo 'greet() { echo \"hi $1\"; }' > lib.sh; source lib.sh; greet Ann` prints `hi Ann`.
`return` ends FILE; `exit` ends your script too. With an ARG, FILE has its own `$1` and `$@`, else yours.
`bash FILE` runs one apart from your variables.";

builtins! {
    Awk => "awk", "-F SEP -v NAME=VALUE";
    Echo => "echo", misc::ECHO_HELP;
    Printf => "printf", "";
    Test => "test", misc::TEST_HELP;
    TestBracket => "[", misc::TEST_HELP;
    True => "true", "";
    False => "false", "";
    Record => "record", "conversation history. In a journaled chat, run record --help for available actions.";
    Ask => "ask", crate::question::HELP;
    Wake => "wake", crate::wake::HELP;
    Progress => "progress", "--eta";
    Sleep => "sleep", "";
    Cat => "cat", misc::CAT_HELP;
    Command => "command", "-v NAME... lists available names without a capability call. A granted command can still be denied on use.
`if command -v echo >/dev/null; then echo yes; fi`
`command NAME ARGS` skips functions and pays the usual cost of NAME.";
    Type => "type", "NAME... describes each name without a capability call. `type -t echo` prints builtin.
-t prints function, builtin, keyword or file (a granted command).";
    Jobs => "jobs", "list the jobs you started in this chat, then the room left.
  -p          numbers only
  --result N  one job as JSON: id, exit, outcome, output (a window), truncated, bytes, lines,
              kept.spool or kept.nowhere, assets
While a job is running, --result shows output so far with outcome running and exit null.
After a restart, jobs that were cut are listed as interrupted. Nothing starts them again: read --result N, then run what's missing.
Example: `sleep 5 & jobs --result \"$!\"; wait`
Reading leaves the output for `wait` and does not cancel the completion notice.
Start one with `command &`. `$!` is its number, and `wait` prints what it wrote.
Bare `wait` returns 0 even if a check fails. Use the job number to match each result to its check.
```bash
declare -A checks
{
  sleep 2 && echo green & build=$!; checks[$build]=build
  sleep 1 && echo red && false & checks[$!]=lint
  checks[$build]=\"release ${checks[$build]}\"
  wait
} >/dev/null
for id in \"${!checks[@]}\"; do
  jobs --result \"$id\" | jq -c --arg name \"${checks[$id]}\" '[$name, .output, .exit]'
done | jq -sc .
```
In a pipeline, a stage waits for the jobs that write into its pipe, so
`for u in a b; do fetch $u & done | sort` sorts all of it.
Worth it for commands that take many seconds and don't need each other: a clone, a subagent, a long
python run. Together they take as long as the slowest.
Independent reads over the network gain too: `gh pr view 12 -R o/r & gh pr diff 12 -R o/r & wait`
takes about as long as the slowest, with slots free. Files in the workspace are read in milliseconds,
so `a; b` is as good.
Costs: jobs share this turn's capability calls, and all chats share the slots.
With no free slot, this job runs in the foreground. When it finishes, the script tries for a slot again at the next `&`.
A foreground job ends with the script and sends no notice.
Each job has 256 MiB of its own. One that needs more, is killed or runs out of time ends alone, and
--result still shows what it printed.
In chat, a background job you don't wait for keeps running after your reply, with the same permissions
and only the calls that are left. Its output starts another turn for you.
As a subagent, use `a & b & wait` for parallel work. Wait before answering. Your answer stops
unfinished jobs and they never start a chat turn.
In a watch script or a digest, jobs can run the commands policy allows for probes. They stop when the run ends.";
    Wait => "wait", "wait for every job this script started, or only the numbers given, and print what each wrote.
With numbers, the exit status is the last one's. With none it is 0, as in bash: `wait $!` gives one job's. Files a job wrote with `> NAME` can be read after its wait.
In a pipeline, a stage waits for the jobs that write into its pipe, so
`for u in a b; do fetch $u & done | sort` sorts all of it.
In chat, a background job can outlast the script and report back later.
With a free slot and a workspace you can write to,
`{ sleep 2; echo done; } | fs put report.md & wait` keeps the file even if this script's time runs out first.
As a subagent, wait before answering. Your answer stops unfinished jobs.";
    Kill => "kill", "use `jobs` to find IDs. `kill s7` stops one subagent and its work. Its command fails and the script can continue. `kill 4` stops the whole job and its descendants. Work already done stays done.";
    Cap => "cap", cap::USAGE;
    Head => "head", "-n N --lines N -N -c N --bytes N";
    Tail => "tail", "-n N --lines N -N -n +N -c N -c +N --bytes N";
    Grep => "grep", "-v -i -c -n -E -F -e PATTERN -o -q -l -m N -A N -B N -C N";
    Sed => "sed", "-n -e -E -r";
    Cut => "cut", "-d -f -c";
    Nl => "nl", text::nl::HELP;
    Tr => "tr", text::tr::HELP;
    Uniq => "uniq", "-c -d -u";
    Wc => "wc", "-l -w -c";
    Sort => "sort", "-r -n -u";
    Jq => "jq", jq::HELP;
    Base64 => "base64", encode::HELP;
    Xargs => xargs::NAME, xargs::HELP;
    Bash => "bash", BASH_HELP;
    Sh => "sh", BASH_HELP;
    Source => "source", SOURCE_HELP;
    Dot => ".", SOURCE_HELP;
}

impl Builtin {
    pub(crate) const fn name(self) -> &'static str {
        BUILTINS[self as usize].1
    }
    pub(crate) const fn help(self) -> &'static str {
        BUILTINS[self as usize].2
    }
    pub(crate) const fn operand_help(self) -> Option<&'static str> {
        match self {
            Self::Cat => Some(operands!("cat a.txt b.txt")),
            Self::Nl => Some(operands!("nl a.txt b.txt")),
            Self::Head => Some(operands!("head -n 5 a.txt b.txt")),
            Self::Tail => Some(operands!("tail -n 5 a.txt b.txt")),
            Self::Grep => Some(concat!(
                operands!("grep -n TODO a.rs b.rs"),
                patterns!("echo ab | grep -oE 'a|ab'` prints `a")
            )),
            Self::Wc => Some(operands!("wc -l a.txt b.txt")),
            Self::Jq => Some(operands!("jq -s length a.json b.json")),
            Self::Sed => Some(concat!(
                one_operand!(),
                "\nThe commands are `p`, `d`, `q` and `s/PATTERN/TEXT/FLAGS`, separated by `;`, a \
                 newline or another `-e`. An address before a command picks its lines: `2`, `$`, \
                 `/PATTERN/` or a range such as `2,/PATTERN/`; `!` after it picks the others. In TEXT \
                 `&` is the match and `\\1` a group. FLAGS are `g`, `i`, `p` and a number. \
                 `sed '/BEGIN/,/END/!d;/^#/d' notes.txt` prints the lines from BEGIN to END without \
                 the comments.",
                patterns!("echo ab | sed -E 's/a|ab/X/'` prints `Xb")
            )),
            Self::Sort => Some(concat!(
                one_operand!(),
                "\n`-n` reads only the leading decimal. `printf '1e3\\n5\\n' | sort -rn` puts 5 first \
                 because the key for 1e3 is 1. For JSON numbers, see `jq --help`."
            )),
            Self::Awk | Self::Cut | Self::Uniq => Some(one_operand!()),
            Self::Bash | Self::Sh | Self::Source | Self::Dot => Some(concat!(
                one_operand!(),
                " Reading it from the workspace costs one capability call each time it runs."
            )),
            Self::Tr
            | Self::Command
            | Self::Type
            | Self::Echo
            | Self::Printf
            | Self::Test
            | Self::TestBracket
            | Self::True
            | Self::False
            | Self::Record
            | Self::Ask
            | Self::Wake
            | Self::Progress
            | Self::Sleep
            | Self::Jobs
            | Self::Wait
            | Self::Kill
            | Self::Cap
            | Self::Base64
            | Self::Xargs => None,
        }
    }
    const fn offered_for(self) -> &'static [&'static str] {
        match self {
            Self::Ask => &[crate::question::CAPABILITY],
            Self::Wake => crate::wake::CAPABILITIES,
            Self::Record => &[],
            Self::Awk
            | Self::Echo
            | Self::Printf
            | Self::Test
            | Self::TestBracket
            | Self::True
            | Self::False
            | Self::Progress
            | Self::Sleep
            | Self::Cat
            | Self::Nl
            | Self::Tr
            | Self::Command
            | Self::Type
            | Self::Jobs
            | Self::Wait
            | Self::Kill
            | Self::Cap
            | Self::Head
            | Self::Tail
            | Self::Grep
            | Self::Sed
            | Self::Cut
            | Self::Uniq
            | Self::Wc
            | Self::Sort
            | Self::Jq
            | Self::Base64
            | Self::Xargs
            | Self::Bash
            | Self::Sh
            | Self::Source
            | Self::Dot => &[],
        }
    }
}

pub struct BuiltinPage {
    pub name: &'static str,
    pub text: String,
    pub offered_for: &'static [&'static str],
}

pub fn builtin_pages() -> impl Iterator<Item = BuiltinPage> {
    BUILTINS.iter().map(|(builtin, name, help)| BuiltinPage {
        name,
        text: help_text(name, help, builtin.operand_help()),
        offered_for: builtin.offered_for(),
    })
}

pub(crate) fn lookup(name: &str) -> Option<Builtin> {
    BUILTINS
        .iter()
        .find(|(_, row, _)| *row == name)
        .map(|(builtin, _, _)| *builtin)
}

#[cfg(test)]
pub(crate) fn names() -> Vec<&'static str> {
    let mut names: Vec<_> = BUILTINS.iter().map(|(_, name, _)| *name).collect();
    names.sort_unstable();
    names
}

pub(crate) fn record(
    context: &mut BuiltinContext<'_>,
    arguments: &[String],
    _: Option<Value>,
) -> Result<CommandResult, CommandFailure> {
    use dekopon_process::RecordFailure;
    if let Some(gateway) = context.budget.gateway() {
        return gateway.act(
            crate::script_process::HostWord::Record,
            arguments,
            context.budget.tree(),
        );
    }
    let Some(run) = &context.budget.tree().records else {
        if arguments == ["--help"] {
            return Ok(help_result(
                Builtin::Record.name(),
                Builtin::Record.help(),
                None,
            ));
        }
        return Err(CommandFailure::usage(
            "record: no journal in this turn. Use the visible conversation.",
        ));
    };
    (run.0)(arguments)
        .map(|text| CommandResult::value(text.into()))
        .map_err(|error| match error {
            RecordFailure::Usage(message) => CommandFailure::usage(message),
            RecordFailure::Failed(message) => CommandFailure::failed(message),
        })
}

pub(crate) type Run =
    fn(&mut BuiltinContext<'_>, &[String], Option<Value>) -> Result<CommandResult, CommandFailure>;

pub(crate) fn unsupported_flag(command: &str, flag: &str, supported: &str) -> CommandFailure {
    let suffix = if supported.is_empty() {
        String::new()
    } else {
        format!(" (supported: {supported})")
    };
    CommandFailure::usage(format!(
        "{command}: option not yet supported: {flag}{suffix}"
    ))
}

pub(crate) fn files() -> clap::Arg {
    clap::Arg::new("files")
        .num_args(0..)
        .action(clap::ArgAction::Append)
}

pub(crate) fn named_files(matches: &clap::ArgMatches) -> Vec<String> {
    matches
        .get_many::<String>("files")
        .unwrap_or_default()
        .cloned()
        .collect()
}

pub(crate) fn parse_flags(
    grammar: clap::Command,
    arguments: &[String],
    name: &str,
    help: &str,
) -> Result<clap::ArgMatches, CommandFailure> {
    parse_flags_or(grammar, arguments, name, |flag| {
        unsupported_flag(name, flag, help)
    })
}

// Clap strips a leading '=' from attached short values, so pass those values separately.
fn split_short_values<'a>(grammar: &clap::Command, arguments: &'a [String]) -> Vec<&'a str> {
    let trailing = grammar
        .get_positionals()
        .any(clap::Arg::is_trailing_var_arg_set);
    let mut words = arguments.iter().map(String::as_str);
    let mut result = Vec::with_capacity(arguments.len());
    while let Some(word) = words.next() {
        if word == "--" || (trailing && (word == "-" || !word.starts_with('-'))) {
            result.push(word);
            break;
        }
        let (option, value) = if let Some(long) = word.strip_prefix("--") {
            (
                grammar.get_opts().find(|arg| arg.get_long() == Some(long)),
                "",
            )
        } else if let Some(shorts) = word.strip_prefix('-') {
            let mut letters = shorts.chars();
            let option =
                letters.find_map(|c| grammar.get_opts().find(|arg| arg.get_short() == Some(c)));
            (option, letters.as_str())
        } else {
            result.push(word);
            continue;
        };
        if value.starts_with('=') {
            let (flags, value) = word.split_at(word.len() - value.len());
            result.extend([flags, value]);
        } else {
            result.push(word);
            if value.is_empty()
                && let Some(arg) = option
            {
                let count = arg.get_num_args().unwrap_or_default().min_values();
                result.extend(words.by_ref().take(count));
            }
        }
    }
    result.extend(words);
    result
}

pub(crate) fn parse_flags_or(
    mut grammar: clap::Command,
    arguments: &[String],
    name: &str,
    unsupported: impl Fn(&str) -> CommandFailure,
) -> Result<clap::ArgMatches, CommandFailure> {
    use clap::error::{ContextKind, ContextValue, ErrorKind};
    grammar = grammar
        .no_binary_name(true)
        .disable_help_flag(true)
        .args_override_self(true);
    grammar.build();
    let arguments = split_short_values(&grammar, arguments);
    grammar
        .try_get_matches_from_mut(arguments)
        .map_err(|mut error| {
            if error.kind() == ErrorKind::UnknownArgument
                && let Some(ContextValue::String(word)) = error.get(ContextKind::InvalidArg)
            {
                return if word.starts_with('-') {
                    unsupported(word)
                } else {
                    CommandFailure::usage(format!("{name}: unexpected argument {word:?}"))
                };
            }
            error = error.format(&mut grammar);
            CommandFailure::usage(format!("{name}: {}", error.render().to_string().trim_end()))
        })
}

fn help_text(name: &str, help: &str, operand: Option<&str>) -> String {
    let help = if help.is_empty() { "no flags" } else { help };
    match operand {
        Some(operand) => format!("{name}: {help}\n{operand}"),
        None => format!("{name}: {help}"),
    }
}

pub(crate) fn help_result(name: &str, help: &str, operand: Option<&str>) -> CommandResult {
    CommandResult::value(Value::String(help_text(name, help, operand)))
}

#[cfg(test)]
pub(crate) mod test_support {
    use crate::interp::telemetry::StageObservation;
    pub(crate) fn cancel_after_first_step<T>(
        run: impl FnOnce(
            &mut dekopon_process::pipe::PipeReader<StageObservation>,
            &mut crate::limits::Budget,
        ) -> T,
    ) -> T {
        use dekopon_process::{CallBudget, CancelSignal, Limits, TreeContext};
        let (handle, signal) = CancelSignal::pair();
        let limits = Limits::default();
        let tree = TreeContext::new(limits, CallBudget::new(32), crate::test_threads())
            .with_cancel(vec![signal]);
        let (mut writer, mut reader) = dekopon_process::pipe::pipe(
            None,
            None,
            crate::interp::telemetry::stage_read,
            crate::interp::telemetry::stage_write,
        );
        assert_eq!(
            writer.write(b"x\n"),
            dekopon_process::pipe::WriteOutcome::Accepted
        );
        let [permit] = tree.shell_threads().reserve().unwrap();
        std::thread::scope(|scope| {
            permit
                .spawn(
                    scope,
                    dekopon_process::ThreadName::new("sh-cancel-test"),
                    || {
                        while tree.steps() == 0 {
                            std::thread::yield_now();
                        }
                        handle.cancel();
                        let _outcome = writer.write(b"x\n");
                    },
                )
                .unwrap();
            let mut budget = crate::limits::Budget::start_tree(limits, tree.clone());
            run(&mut reader, &mut budget)
        })
    }

    use serde_json::Value;

    use crate::{CapabilityCallResult, CapabilityInvoker, limits::Budget};
    use dekopon_process::Limits;

    use super::{BuiltinContext, CommandFailure, CommandResult, Run};

    pub(crate) struct NoCapabilities;

    impl CapabilityInvoker for NoCapabilities {
        fn granted(&self) -> Vec<String> {
            Vec::new()
        }

        fn invoke(
            &self,
            _: crate::CommandProposal,
            _streams: crate::Streams,
            _tree: &dekopon_process::TreeContext,
        ) -> CapabilityCallResult {
            CapabilityCallResult::NotFound
        }
    }

    pub(crate) fn cat(
        context: &mut BuiltinContext<'_>,
        arguments: &[String],
        input: Option<Value>,
    ) -> Result<CommandResult, CommandFailure> {
        assert!(arguments.is_empty());
        let input = crate::value::display(&input.unwrap_or(Value::Null));
        let reader = dekopon_process::pipe::PipeReader::from_bytes(
            input.into_bytes(),
            None,
            crate::interp::telemetry::stage_read,
        );
        let outcome = crate::interp::run_with_tree(
            "cat",
            Some(reader),
            context.invoker,
            context
                .budget
                .fork()
                .read_by(crate::limits::Audience::Internal),
        );
        let mut result = CommandResult::value(Value::String(outcome.output)).without_newline();
        result.status = outcome.exit_code;
        Ok(result)
    }

    pub(crate) fn run_builtin(
        builtin: Run,
        arguments: &[&str],
        input: Option<Value>,
    ) -> Result<CommandResult, CommandFailure> {
        run_builtin_with(builtin, arguments, input, Limits::default())
    }

    pub(crate) fn run_builtin_with_invoker(
        builtin: Run,
        arguments: &[&str],
        invoker: &dyn CapabilityInvoker,
    ) -> Result<CommandResult, CommandFailure> {
        let mut budget = Budget::start(Limits::default());
        let mut context = BuiltinContext {
            invoker,
            budget: &mut budget,
            jobs: &mut Default::default(),
            failures: &mut Default::default(),
        };
        let arguments = arguments
            .iter()
            .map(|argument| (*argument).to_owned())
            .collect::<Vec<_>>();
        builtin(&mut context, &arguments, None)
    }

    pub(crate) fn run_builtin_with(
        builtin: Run,
        arguments: &[&str],
        input: Option<Value>,
        limits: Limits,
    ) -> Result<CommandResult, CommandFailure> {
        let invoker = NoCapabilities;
        let mut budget = Budget::start(limits);
        let mut context = BuiltinContext {
            invoker: &invoker,
            budget: &mut budget,
            jobs: &mut Default::default(),
            failures: &mut Default::default(),
        };
        let arguments = arguments
            .iter()
            .map(|argument| (*argument).to_owned())
            .collect::<Vec<_>>();
        builtin(&mut context, &arguments, input)
    }
}

#[cfg(test)]
mod tests {
    use crate::{CapabilityCallResult, CapabilityInvoker, in_place::Interpreter};
    use dekopon_process::ExitCode;
    use dekopon_process::Limits;

    use super::{lookup, names, test_support::NoCapabilities, xargs};

    #[test]
    fn the_registry_covers_every_documented_builtin() {
        let expected = [
            ".",
            "[",
            "ask",
            "awk",
            "base64",
            "bash",
            "cap",
            "cat",
            "command",
            "cut",
            "echo",
            "false",
            "grep",
            "head",
            "jobs",
            "jq",
            "kill",
            "nl",
            "printf",
            "progress",
            "record",
            "sed",
            "sh",
            "sleep",
            "sort",
            "source",
            "tail",
            "test",
            "tr",
            "true",
            "type",
            "uniq",
            "wait",
            "wake",
            "wc",
            xargs::NAME,
        ];
        let mut expected = expected.to_vec();
        expected.sort_unstable();
        assert_eq!(names(), expected);
        for name in expected {
            assert!(lookup(name).is_some(), "{name} must resolve");
        }
        assert!(lookup("definitely-not-a-builtin").is_none());
    }

    #[test]
    fn every_builtin_answers_help_at_exit_zero_before_its_own_usage_rules_apply() {
        for page in super::builtin_pages() {
            let name = page.name;
            let outcome = Interpreter::new(Limits::default(), crate::test_threads())
                .run(&format!("{name} --help"), &NoCapabilities);
            assert_eq!(outcome.output, page.text);
            assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{name}: {outcome:?}");
            assert!(
                outcome.output.starts_with(&format!("{name}: ")),
                "{name}: {}",
                outcome.output
            );
        }
    }

    #[test]
    fn help_names_the_exact_flags_a_few_representative_builtins_accept() {
        let run = |script: &str| {
            Interpreter::new(Limits::default(), crate::test_threads()).run(script, &NoCapabilities)
        };

        assert_eq!(
            run("grep --help").output,
            "grep: -v -i -c -n -E -F -e PATTERN -o -q -l -m N -A N -B N -C N\nInput operands are read in order, as many as you name: `grep -n TODO a.rs b.rs`. Each names a buffer from `> NAME` in this script, else a workspace path, read through `fs cat PATH` under `fs.read` for one capability call.\nWithout `-E` a pattern is a basic one and works as in GNU: `\\|`, `\\+`, `\\?`, `\\(` and `\\{` are operators, and the bare characters are text. Where alternatives overlap, the first one written wins: `echo ab | grep -oE 'a|ab'` prints `a`."
        );
        assert_eq!(
            run("sed --help").output,
            "sed: -n -e -E -r\nAn input operand names a buffer from `> NAME` in this script, else a workspace path, read through `fs cat PATH` under `fs.read`.\nThe commands are `p`, `d`, `q` and `s/PATTERN/TEXT/FLAGS`, separated by `;`, a newline or another `-e`. An address before a command picks its lines: `2`, `$`, `/PATTERN/` or a range such as `2,/PATTERN/`; `!` after it picks the others. In TEXT `&` is the match and `\\1` a group. FLAGS are `g`, `i`, `p` and a number. `sed '/BEGIN/,/END/!d;/^#/d' notes.txt` prints the lines from BEGIN to END without the comments.\nWithout `-E` a pattern is a basic one and works as in GNU: `\\|`, `\\+`, `\\?`, `\\(` and `\\{` are operators, and the bare characters are text. Where alternatives overlap, the first one written wins: `echo ab | sed -E 's/a|ab/X/'` prints `Xb`."
        );
        assert_eq!(run("true --help").output, "true: no flags");
        assert_eq!(
            run("tail --help").output,
            "tail: -n N --lines N -N -n +N -c N -c +N --bytes N\nInput operands are read in order, as many as you name: `tail -n 5 a.txt b.txt`. Each names a buffer from `> NAME` in this script, else a workspace path, read through `fs cat PATH` under `fs.read` for one capability call."
        );
        assert_eq!(
            run("cat --help").output,
            "cat: -n --number\nInput operands are read in order, as many as you name: `cat a.txt b.txt`. Each names a buffer from `> NAME` in this script, else a workspace path, read through `fs cat PATH` under `fs.read` for one capability call."
        );
        assert!(
            run("tr --help")
                .output
                .contains("characters instead of bytes")
        );
        let command = run("command --help").output;
        assert!(command.contains("without a capability call"));
        assert!(command.contains("can still be denied on use"));
        assert_eq!(run("progress --help").output, "progress: --eta");
        assert_eq!(
            run("xargs --help").output,
            "xargs: -I R -n 1\nMakes one call at a time, one for each word of the input: `echo a b | xargs echo` prints two lines. Bash without -n joins the words into one call; this never does, so a provider command spends one capability call a word. Empty input makes no call.\nExits 0 if every call worked and 123 if any failed, after trying them all. A call that exits 255 stops it with 124. 127: no such command.\nWords end at blanks and newlines; quotes and backslashes are read as in GNU xargs.\nWith -I each line is one call, and R in the command becomes the line as it is, quotes included: `echo \"it's here\" | xargs -I {} echo '<{}>'`"
        );
        assert_eq!(
            run("[ --help").output,
            "[: ! -z -n -v = == != < > -eq -ne -lt -le -gt -ge"
        );
    }

    #[test]
    fn every_command_that_reads_an_operand_says_a_workspace_path_will_do() {
        for name in [
            "awk", "bash", "cat", "cut", "grep", "head", "jq", "nl", "sed", "sort", "source",
            "tail", "uniq", "wc",
        ] {
            let outcome = Interpreter::new(Limits::default(), crate::test_threads())
                .run(&format!("{name} --help"), &NoCapabilities);
            assert!(
                outcome
                    .output
                    .contains("workspace path, read through `fs cat PATH`"),
                "{name}: {outcome:?}"
            );
        }
    }

    #[test]
    fn unsupported_flag_names_the_accepted_subset() {
        let result = Interpreter::new(Limits::default(), crate::test_threads())
            .run("grep -w a <<EOF\na\nEOF", &NoCapabilities);
        assert_eq!(result.exit_code, ExitCode::SYNTAX);
        assert!(
            result.output.contains(
                "grep: option not yet supported: -w (supported: -v -i -c -n -E -F -e PATTERN -o -q -l -m N -A N -B N -C N)"
            ),
            "{result:?}"
        );
    }

    struct HttpGranted;

    impl CapabilityInvoker for HttpGranted {
        fn granted(&self) -> Vec<String> {
            vec!["http-probe.fetch".to_owned()]
        }

        fn invoke(
            &self,
            proposal: crate::CommandProposal,
            _streams: crate::Streams,
            _tree: &dekopon_process::TreeContext,
        ) -> CapabilityCallResult {
            if proposal.secret_use.is_some() {
                return crate::secret_use_unsupported();
            }
            CapabilityCallResult::Failed {
                error: "curl reached a capability".to_owned(),
                detail: None,
            }
        }
    }

    #[test]
    fn curl_is_not_a_builtin_and_exits_127_even_with_an_http_capability_granted() {
        assert!(lookup("curl").is_none());
        let outcome = Interpreter::new(Limits::default(), crate::test_threads())
            .run("curl https://x", &HttpGranted);
        assert_eq!(outcome.exit_code, ExitCode::NOT_FOUND, "{}", outcome.output);
        assert_eq!(outcome.output, "dekopon-shell: curl: command not found");
        assert_eq!(outcome.capability_calls, 0);
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum RejectedCommand {
    Eval,
    Exec,
    Trap,
    Fg,
    Bg,
    Export,
}
impl RejectedCommand {
    pub(crate) fn lookup(word: &str) -> Option<Self> {
        match word {
            "eval" => Some(Self::Eval),
            "exec" => Some(Self::Exec),
            "trap" => Some(Self::Trap),
            "fg" => Some(Self::Fg),
            "bg" => Some(Self::Bg),
            "export" => Some(Self::Export),
            _ => None,
        }
    }
    #[cfg(test)]
    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::Eval => "eval",
            Self::Exec => "exec",
            Self::Trap => "trap",
            Self::Fg => "fg",
            Self::Bg => "bg",
            Self::Export => "export",
        }
    }
    pub(crate) const fn reason(self) -> &'static str {
        match self {
            Self::Eval => "`eval` is not supported; write the command out",
            Self::Exec => {
                "`exec` is excluded: this shell never replaces a process image and has no processes to replace"
            }
            Self::Trap => "`trap` is excluded: this shell has no signals",
            Self::Fg => {
                "`fg` is excluded: jobs run detached and report when they finish; use `wait %N`"
            }
            Self::Bg => {
                "`bg` is excluded: jobs run detached and report when they finish; use `wait %N`"
            }
            Self::Export => "`export` is excluded: there is no process environment to export into",
        }
    }
    #[cfg(test)]
    pub(crate) const ALL: &[Self] = &[
        Self::Eval,
        Self::Exec,
        Self::Trap,
        Self::Fg,
        Self::Bg,
        Self::Export,
    ];
}

pub(crate) enum Resolution {
    Function,
    Builtin(Builtin),
    ProviderCommand,
    Rejected(&'static str),
    NotFound,
}

pub(crate) fn resolve(
    word: &str,
    functions: &BTreeSet<String>,
    invoker: &dyn CapabilityInvoker,
) -> Resolution {
    if let Some(rejected) = RejectedCommand::lookup(word) {
        return Resolution::Rejected(rejected.reason());
    }
    if functions.contains(word) {
        return Resolution::Function;
    }
    if word == "progress" {
        if invoker.has_command_word(word) {
            return Resolution::ProviderCommand;
        }
        if !invoker.has_local_progress() {
            return Resolution::NotFound;
        }
    }
    if let Some(builtin) = lookup(word) {
        return Resolution::Builtin(builtin);
    }
    if invoker.has_command_word(word) {
        return Resolution::ProviderCommand;
    }
    Resolution::NotFound
}

#[cfg(test)]
mod resolution_tests;

#[derive(Clone, Copy)]
pub(crate) enum ControlWord {
    Break,
    Continue,
    Declare,
    Exit,
    Local,
    Read,
    Return,
    Set,
    Shift,
    Unset,
    Colon,
}
impl ControlWord {
    pub(crate) fn lookup(word: &str) -> Option<Self> {
        match word {
            "break" => Some(Self::Break),
            "continue" => Some(Self::Continue),
            "declare" => Some(Self::Declare),
            "exit" => Some(Self::Exit),
            "local" => Some(Self::Local),
            "read" => Some(Self::Read),
            "return" => Some(Self::Return),
            "set" => Some(Self::Set),
            "shift" => Some(Self::Shift),
            "unset" => Some(Self::Unset),
            ":" => Some(Self::Colon),
            _ => None,
        }
    }
    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::Break => "break",
            Self::Continue => "continue",
            Self::Declare => "declare",
            Self::Exit => "exit",
            Self::Local => "local",
            Self::Read => "read",
            Self::Return => "return",
            Self::Set => "set",
            Self::Shift => "shift",
            Self::Unset => "unset",
            Self::Colon => ":",
        }
    }
    #[cfg(test)]
    pub(crate) const ALL: &[Self] = &[
        Self::Break,
        Self::Continue,
        Self::Declare,
        Self::Exit,
        Self::Local,
        Self::Read,
        Self::Return,
        Self::Set,
        Self::Shift,
        Self::Unset,
        Self::Colon,
    ];
}

#[cfg(test)]
impl Builtin {
    pub(crate) fn parse_text(
        self,
        arguments: &[String],
    ) -> Result<text::stream::Operation, CommandFailure> {
        match self {
            Self::Grep => text::stream::grep(arguments, None).map(|(grep, _)| grep),
            Self::Sed => text::stream::sed(arguments, None).map(|(sed, _)| sed),
            Self::Awk
            | Self::Echo
            | Self::Printf
            | Self::Test
            | Self::TestBracket
            | Self::True
            | Self::False
            | Self::Record
            | Self::Ask
            | Self::Wake
            | Self::Progress
            | Self::Sleep
            | Self::Cat
            | Self::Nl
            | Self::Tr
            | Self::Command
            | Self::Type
            | Self::Jobs
            | Self::Wait
            | Self::Kill
            | Self::Cap
            | Self::Head
            | Self::Tail
            | Self::Cut
            | Self::Uniq
            | Self::Wc
            | Self::Sort
            | Self::Jq
            | Self::Base64
            | Self::Xargs
            | Self::Bash
            | Self::Sh
            | Self::Source
            | Self::Dot => panic!("not a grep/sed test"),
        }
    }
    pub(crate) fn run_text(
        self,
        arguments: &[String],
        reader: &mut dekopon_process::pipe::PipeReader<crate::interp::telemetry::StageObservation>,
        budget: &mut Budget,
        mut emit: impl FnMut(&[u8]) -> Result<bool, CommandFailure>,
    ) -> Result<dekopon_process::ExitCode, CommandFailure> {
        match self {
            Self::Grep | Self::Sed => {
                text::stream::run_parsed(&self.parse_text(arguments)?, None, reader, budget, emit)
            }
            Self::Nl => text::nl::parse(arguments)?
                .0
                .number(reader, budget, &mut emit)
                .map(|()| ExitCode::SUCCESS),
            Self::Tr => text::tr::parse(arguments)?
                .run(reader, budget, &mut emit)
                .map(|()| ExitCode::SUCCESS),
            Self::Cut => {
                text::extra::run_parsed(text::extra::cut(arguments)?.0, reader, budget, emit)
            }
            Self::Uniq => {
                text::extra::run_parsed(text::extra::uniq(arguments)?.0, reader, budget, emit)
            }
            Self::Wc => {
                let columns = text::extra::wc(arguments)?.0;
                let operation = text::extra::Operation::Wc(columns);
                text::extra::run_parsed(operation, reader, budget, emit)
            }
            Self::Sort => {
                text::extra::run_parsed(text::extra::sort(arguments)?.0, reader, budget, emit)
            }
            Self::Awk
            | Self::Echo
            | Self::Printf
            | Self::Test
            | Self::TestBracket
            | Self::True
            | Self::False
            | Self::Record
            | Self::Ask
            | Self::Wake
            | Self::Progress
            | Self::Sleep
            | Self::Cat
            | Self::Command
            | Self::Type
            | Self::Jobs
            | Self::Wait
            | Self::Kill
            | Self::Cap
            | Self::Head
            | Self::Tail
            | Self::Jq
            | Self::Base64
            | Self::Xargs
            | Self::Bash
            | Self::Sh
            | Self::Source
            | Self::Dot => panic!("not a streaming text test"),
        }
    }
}
