use dekopon_provider_sdk::Reuse;
use dekopon_provider_sdk::clap::{self, Args, Parser, Subcommand};
use dekopon_provider_sdk::provider::{
    Bounded, Code, Failure, Proposal, Provider, Row, Rows, SdkFailure, Stdout, Table, Usage, stdin,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::io::{Read, Write};

struct CliProbe;
const MAX_TEXT_BYTES: usize = 16 * 1024;

#[derive(Parser)]
#[command(name = "probe", version = "0.1.0")]
struct Probe {
    #[command(subcommand)]
    transform: Transform,
}

#[derive(Subcommand)]
enum Transform {
    /// Upper-case the text
    Upper(TextSource),
    /// Count the characters in the text
    Count(TextSource),
    /// Reverse the text
    Reverse(TextSource),
}

#[derive(Args)]
struct TextSource {
    /// The text to transform
    #[arg(
        long,
        value_name = "TEXT",
        conflicts_with = "piped",
        required_unless_present = "piped"
    )]
    text: Option<Bounded<MAX_TEXT_BYTES>>,
    /// Read the text piped into the word instead
    #[arg(value_name = "-", value_parser = ["-"])]
    piped: Option<String>,
}

#[derive(Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct TextInput {
    text: Bounded<MAX_TEXT_BYTES>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    piped: bool,
}

#[derive(Debug)]
enum ProbeError {
    PipedInput,
    Io(std::io::Error),
    UnknownCapability,
}
impl std::fmt::Display for ProbeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::PipedInput => {
                f.write_str("probe: piped input is empty, too large or unavailable")
            }
            Self::Io(error) => error.fmt(f),
            Self::UnknownCapability => SdkFailure::UnknownCapability.fmt(f),
        }
    }
}
impl Failure for ProbeError {
    fn code(&self) -> Code {
        match self {
            Self::PipedInput | Self::Io(_) => Code::USAGE,
            Self::UnknownCapability => Code::UNKNOWN_CAPABILITY,
        }
    }
}

struct Transforms;

const fn row(name: &'static str, description: &'static str) -> Row {
    Row {
        name,
        description,
        reuse: Reuse::Never,
    }
}

const UPPER: Row = row("upper", "Upper-case the text");
const COUNT: Row = row("count", "Count the characters in the text");
const REVERSE: Row = row("reverse", "Reverse the text");

impl Rows for Transforms {
    type Provider = CliProbe;
    type Input = TextInput;
    type Needs = ();
    type Error = ProbeError;

    fn rows() -> &'static [Row] {
        &[UPPER, COUNT, REVERSE]
    }

    fn run(
        row: &'static Row,
        input: TextInput,
        (): (),
        out: &mut Stdout,
    ) -> Result<(), Self::Error> {
        let mut text = input.text.as_str().to_owned();
        if input.piped {
            let reader = stdin().ok_or(ProbeError::PipedInput)?;
            reader
                .take((MAX_TEXT_BYTES + 1) as u64)
                .read_to_string(&mut text)
                .map_err(ProbeError::Io)?;
            if text.is_empty() || text.len() > MAX_TEXT_BYTES {
                return Err(ProbeError::PipedInput);
            }
        }
        let value = match row.name {
            name if name == UPPER.name => json!({"text": text.to_uppercase()}),
            name if name == COUNT.name => json!({"characters": text.chars().count()}),
            name if name == REVERSE.name => json!({"text": text.chars().rev().collect::<String>()}),
            _ => return Err(ProbeError::UnknownCapability),
        };
        writeln!(out, "{value}").map_err(ProbeError::Io)
    }
}

impl Provider for CliProbe {
    const ID: &'static str = "cli-probe";
    const DESCRIPTION: &'static str =
        "Command-line provider fixture: help, usage errors, stdin, proposals";
    const COMMAND_WORDS: &'static [&'static str] = &["probe"];
    type Args = Probe;
    type Capabilities = Table<Transforms>;

    fn propose(args: Probe, stdin_piped: bool) -> Result<Proposal<Self>, Usage> {
        let (row, source) = match args.transform {
            Transform::Upper(source) => (&UPPER, source),
            Transform::Count(source) => (&COUNT, source),
            Transform::Reverse(source) => (&REVERSE, source),
        };
        let name = row.name;
        let input = match (source.text, source.piped) {
            (Some(text), _) => TextInput { text, piped: false },
            (None, Some(_)) if stdin_piped => TextInput {
                text: Bounded::new("").map_err(|error| Usage::new(error.to_string()))?,
                piped: true,
            },
            (None, Some(_)) => {
                return Err(Usage::new(format!("probe {name} -: nothing was piped in")));
            }
            (None, None) => {
                return Err(Usage::new(format!(
                    "probe {name} takes `--text <TEXT>` or `-`"
                )));
            }
        };
        Ok(Proposal::row::<Transforms>(row, input))
    }
}

dekopon_provider_sdk::export!(CliProbe);

#[cfg(test)]
#[allow(clippy::disallowed_types)]
mod tests {
    use super::*;
    use dekopon_provider_sdk::CommandRunOutcome;
    use dekopon_provider_sdk::provider;

    #[derive(Clone, Default)]
    struct Capture(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);
    impl Write for Capture {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    fn invoke(id: &str, input: &str) -> (provider::NativeExit, Vec<u8>) {
        let capture = Capture::default();
        let result = provider::invoke_native::<CliProbe>(
            id,
            input,
            provider::NativeStdio {
                stdin: None,
                stdout: Box::new(capture.clone()),
            },
        );
        let bytes = capture.0.lock().unwrap().clone();
        (result, bytes)
    }

    fn argv(words: &[&str]) -> Vec<String> {
        words.iter().map(|word| (*word).to_owned()).collect()
    }

    #[test]
    fn dispatch_and_manifest_share_the_declared_capabilities() {
        let manifest = provider::manifest::<CliProbe>().unwrap();
        assert_eq!(manifest.command_words, ["probe"]);
        assert_eq!(manifest.capabilities.len(), 3);
        for (name, expected) in [
            ("upper", json!({"text":"HELLO"})),
            ("count", json!({"characters":5})),
            ("reverse", json!({"text":"olleh"})),
        ] {
            let id = format!("cli-probe.{name}");
            assert!(
                manifest
                    .capabilities
                    .iter()
                    .any(|cap| cap.id.as_str() == id)
            );
            let (result, stdout) = invoke(&id, r#"{"text":"hello"}"#);
            assert_eq!(result.status, 0, "{}", result.stderr);
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&stdout).unwrap(),
                expected
            );
            let proposal = provider::command::<CliProbe>(&argv(&[name, "--text", "hello"]), false);
            assert!(
                matches!(proposal, CommandRunOutcome::Proposed { capability, .. } if capability.as_str() == id)
            );
        }
    }

    #[test]
    fn help_usage_stdin_and_bounded_input() {
        for flag in ["--help", "-h", "--version"] {
            assert!(
                matches!(provider::command::<CliProbe>(&argv(&[flag]), false), CommandRunOutcome::Rendered { stdout, stderr, status: 0 } if !stdout.contains('\u{1b}') && stderr.is_empty())
            );
        }
        assert!(
            matches!(provider::command::<CliProbe>(&argv(&["bogus"]), false), CommandRunOutcome::Rendered { stdout, stderr, status: 2 } if stdout.is_empty() && stderr.contains("unrecognized subcommand") && !stderr.contains('\u{1b}'))
        );
        assert!(
            matches!(provider::command::<CliProbe>(&argv(&["upper", "-"]), true), CommandRunOutcome::Proposed { input, .. } if input == json!({"text":"","piped":true}))
        );
        assert!(
            matches!(provider::command::<CliProbe>(&argv(&["upper", "-"]), false), CommandRunOutcome::Failed { error } if error.code == "usage" && error.message.contains("nothing was piped"))
        );
        let too_long = "x".repeat(MAX_TEXT_BYTES + 1);
        assert!(matches!(
            provider::command::<CliProbe>(&argv(&["upper", "--text", &too_long]), false),
            CommandRunOutcome::Rendered { status: 2, .. }
        ));
        assert_eq!(
            invoke("cli-probe.upper", &json!({"text":too_long}).to_string())
                .0
                .status,
            2
        );
        for input in [
            json!({}),
            json!({"text":1}),
            json!({"text":"a","extra":true}),
        ] {
            assert_eq!(invoke("cli-probe.upper", &input.to_string()).0.status, 2);
        }
    }
}
