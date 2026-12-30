#![cfg(test)]

use std::cell::RefCell;
use std::convert::Infallible;
use std::fmt;
use std::io::{self, Write};
use std::marker::PhantomData;
use std::rc::Rc;
use std::sync::LazyLock;

use clap::{Parser, Subcommand};
use dekopon_provider_sdk::provider::{
    Alias, Capability, Code, Failure, ManifestError, NativeExit, NativeStdio, Port, Proposal,
    Provider, Row, Rows, SchemaFault, SdkFailure, Stdout, Table, Usage, command, invoke_native,
    manifest, stdin, with_port,
};
use dekopon_provider_sdk::{CommandRunOutcome, ComponentFailure, Reuse, SecretUseProposal};
use schemars::JsonSchema;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

const DRN: &str = "drn:secret:api/token";

struct Fixture;

#[derive(Parser)]
#[command(
    name = "fixture",
    version = "0.1.0",
    about = "Transforms text",
    arg_required_else_help = true
)]
struct Args {
    #[command(subcommand)]
    verb: Verb,
}

#[derive(Subcommand)]
enum Verb {
    /// Upper-case the text
    Upper {
        /// The text; omit it to read piped input
        #[arg(long)]
        text: Option<String>,
    },
    /// Count the characters of the text
    Count {
        /// The text to count
        text: String,
        /// A secret to present as a bearer token
        #[arg(long)]
        bearer: Option<String>,
    },
    /// Propose a capability the provider does not list
    Stray,
}

impl Provider for Fixture {
    const ID: &'static str = "fixture";
    const COMMAND_WORDS: &'static [&'static str] = &["fixture"];
    const ALIASES: &'static [Alias] = &[Alias {
        name: "shout",
        word: "fixture",
        args: &["upper"],
    }];
    const DESCRIPTION: &'static str = "Transforms text";
    type Args = Args;
    type Capabilities = (Upper, Count);

    fn propose(args: Args, stdin_piped: bool) -> Result<Proposal<Self>, Usage> {
        match args.verb {
            Verb::Upper { text } => {
                if text.is_none() && !stdin_piped {
                    return Err(Usage::new("fixture upper: pass --text or pipe input"));
                }
                Ok(Proposal::to::<Upper>(UpperInput { text }))
            }
            Verb::Count { text, bearer } => {
                let proposal = Proposal::to::<Count>(CountInput { text, limit: 8 });
                match bearer {
                    None => Ok(proposal),
                    Some(drn) => {
                        let Ok(secret) = drn.parse() else {
                            return Err(Usage::new("fixture count: --bearer takes a DRN"));
                        };
                        Ok(proposal.with_secret_use(SecretUseProposal::HttpBearer { secret }))
                    }
                }
            }
            Verb::Stray => Ok(Proposal::to::<Stray>(UpperInput { text: None })),
        }
    }
}

#[derive(Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct UpperInput {
    /// The text to transform; absent to transform piped lines
    #[serde(default)]
    text: Option<String>,
}

#[derive(Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct CountInput {
    /// The text to count
    text: String,
    /// The largest count that succeeds
    #[serde(default)]
    limit: u32,
}

enum CountFailure {
    TooLong,
    EmptyLine,
    NothingPiped,
    Gone,
}

impl fmt::Display for CountFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::TooLong => "the text is longer than the limit",
            Self::EmptyLine => "fixture upper: a piped line is empty",
            Self::NothingPiped => "fixture upper: nothing was piped in",
            Self::Gone => "fixture upper: stdout is closed",
        })
    }
}

impl From<io::Error> for CountFailure {
    fn from(_: io::Error) -> Self {
        Self::Gone
    }
}

const TOO_LONG: Code = Code::new("too-long").exiting(3);

impl Failure for CountFailure {
    fn code(&self) -> Code {
        match self {
            Self::TooLong => TOO_LONG,
            Self::EmptyLine | Self::NothingPiped => Code::USAGE,
            Self::Gone => Code::new("gone"),
        }
    }
}

struct Gone;

impl fmt::Display for Gone {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("stdout is closed")
    }
}

impl Failure for Gone {
    fn code(&self) -> Code {
        Code::new("gone")
    }
}

impl From<io::Error> for Gone {
    fn from(_: io::Error) -> Self {
        Self
    }
}

struct Upper;

impl Capability for Upper {
    type Provider = Fixture;
    const NAME: &'static str = "upper";
    const DESCRIPTION: &'static str = "Upper-cases text";
    type Input = UpperInput;
    type Needs = ();
    type Error = CountFailure;

    fn run(input: UpperInput, (): (), out: &mut Stdout) -> Result<(), CountFailure> {
        if let Some(text) = input.text {
            writeln!(out, "{}", text.to_uppercase())?;
            return Ok(());
        }
        let mut lines = 0;
        for line in stdin().ok_or(CountFailure::NothingPiped)?.lines() {
            let line = line?;
            if line.is_empty() {
                return Err(CountFailure::EmptyLine);
            }
            writeln!(out, "{}", line.to_uppercase())?;
            lines += 1;
        }
        if lines == 0 {
            return Err(CountFailure::NothingPiped);
        }
        Ok(())
    }
}

struct Count;

impl Capability for Count {
    type Provider = Fixture;
    const NAME: &'static str = "count";
    const DESCRIPTION: &'static str = "Counts characters";
    const REUSE: Reuse = Reuse::Derived;
    type Input = CountInput;
    type Needs = ();
    type Error = CountFailure;

    fn run(input: CountInput, (): (), out: &mut Stdout) -> Result<(), CountFailure> {
        let count = u32::try_from(input.text.chars().count())
            .ok()
            .filter(|count| *count <= input.limit)
            .ok_or(CountFailure::TooLong)?;
        writeln!(out, "{count}")?;
        Ok(())
    }
}

struct Stray;

impl Capability for Stray {
    type Provider = Fixture;
    const NAME: &'static str = "stray";
    const DESCRIPTION: &'static str = "Is not listed by its provider";
    type Input = UpperInput;
    type Needs = ();
    type Error = CountFailure;

    fn run(_: UpperInput, (): (), _: &mut Stdout) -> Result<(), CountFailure> {
        Ok(())
    }
}

struct ClockFixture;

#[derive(Parser)]
struct ClockArgs {}

impl Provider for ClockFixture {
    const ID: &'static str = "clock-fixture";
    const COMMAND_WORDS: &'static [&'static str] = &["clock-fixture"];
    const DESCRIPTION: &'static str = "Clock fixture";
    type Args = ClockArgs;
    type Capabilities = (ClockRead,);
    fn propose(_: ClockArgs, _: bool) -> Result<Proposal<Self>, Usage> {
        Ok(Proposal::to::<ClockRead>(ClockInput {}))
    }
}

#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct ClockInput {}

struct ClockRead;
impl Capability for ClockRead {
    type Provider = ClockFixture;
    const NAME: &'static str = "read";
    const DESCRIPTION: &'static str = "Reads the clock";
    type Input = ClockInput;
    type Needs = dekopon_provider_sdk::provider::Clock;
    type Error = Gone;
    fn run(_: ClockInput, clock: Self::Needs, out: &mut Stdout) -> Result<(), Gone> {
        writeln!(out, "{}", clock.now_unix_millis())?;
        Ok(())
    }
}

enum FakePort {
    Clock,
    Http,
    Settings,
}

impl Port for FakePort {
    fn now_unix_millis(&mut self) -> u64 {
        match self {
            Self::Clock | Self::Http => 123,
            Self::Settings => unreachable!(),
        }
    }

    fn now_nanos(&mut self) -> u64 {
        match self {
            Self::Clock | Self::Http => 0,
            Self::Settings => unreachable!(),
        }
    }

    fn fill_random(&mut self, out: &mut [u8]) {
        match self {
            Self::Clock | Self::Http => out.fill(0xa5),
            Self::Settings => unreachable!(),
        }
    }

    fn settings(&mut self) -> Option<String> {
        match self {
            Self::Clock | Self::Http => None,
            Self::Settings => Some("\"valid\"".to_owned()),
        }
    }

    fn send(
        &mut self,
        request: dekopon_provider_sdk::provider::Request,
    ) -> Result<dekopon_provider_sdk::provider::Response, dekopon_provider_sdk::provider::HttpError>
    {
        match self {
            Self::Http => {
                assert_eq!(request.uri, "https://example.test/");
                Ok(dekopon_provider_sdk::provider::Response {
                    status: 202,
                    headers: vec![],
                    body: vec![],
                })
            }
            Self::Clock | Self::Settings => unreachable!(),
        }
    }

    fn stream(
        &mut self,
        _: dekopon_provider_sdk::provider::StreamedRequest<'_>,
    ) -> Result<
        dekopon_provider_sdk::provider::StreamedResponse,
        dekopon_provider_sdk::provider::HttpError,
    > {
        unreachable!()
    }
}

#[test]
fn a_native_clock_read_without_a_port_reports_the_missing_host() {
    let exit = call::<ClockFixture>("clock-fixture.read", "{}");
    assert_eq!(exit.status, 1);
    assert!(exit.stdout.is_empty());
    assert_eq!(
        exit.stderr,
        "install a native Port with with_port before invoking this capability\n"
    );
}

#[test]
fn native_fake_port_reaches_typed_dispatch_and_restores_after_return() {
    assert_eq!(
        with_port(FakePort::Clock, || call::<ClockFixture>(
            "clock-fixture.read",
            "{}"
        ))
        .stdout,
        "123\n"
    );
}

macro_rules! refused_native_import {
    ($provider:ident, $capability:ident, $needs:ty) => {
        struct $provider;
        struct $capability;
        impl Provider for $provider {
            const ID: &'static str = "native-import";
            const COMMAND_WORDS: &'static [&'static str] = &["native-import"];
            const DESCRIPTION: &'static str = "Native import fixture";
            type Args = ClockArgs;
            type Capabilities = ($capability,);
            fn propose(_: ClockArgs, _: bool) -> Result<Proposal<Self>, Usage> {
                Ok(Proposal::to::<$capability>(ClockInput {}))
            }
        }
        impl Capability for $capability {
            type Provider = $provider;
            const NAME: &'static str = "read";
            const DESCRIPTION: &'static str = "Import request";
            type Input = ClockInput;
            type Needs = $needs;
            type Error = Infallible;
            fn run(_: ClockInput, _: Self::Needs, _: &mut Stdout) -> Result<(), Infallible> {
                panic!("the unsupported native import must be rejected before run")
            }
        }
    };
}
refused_native_import!(
    DurableFixture,
    DurableCall,
    dekopon_provider_sdk::provider::Storage<dekopon_provider_sdk::provider::DurableFiles>
);
refused_native_import!(
    AssetsFixture,
    AssetsCall,
    dekopon_provider_sdk::provider::Assets
);
refused_native_import!(
    HttpAssetsFixture,
    HttpAssetsCall,
    (
        dekopon_provider_sdk::provider::Http,
        dekopon_provider_sdk::provider::Assets
    )
);
refused_native_import!(
    TupleFixture,
    TupleCall,
    (
        dekopon_provider_sdk::provider::Settings<String>,
        dekopon_provider_sdk::provider::Assets
    )
);

#[test]
fn optional_imports_stay_in_the_component_but_only_required_interfaces_reach_the_manifest() {
    use dekopon_provider_sdk::provider::{
        Capabilities, Http, ImportSet, Optional, Storage, Workspace,
    };

    refused_native_import!(Mixed, MixedCall, (Optional<Http>, Storage<Workspace>));
    refused_native_import!(Web, WebCall, (Http, Optional<Storage<Workspace>>));
    let imports = <<Mixed as Provider>::Capabilities as Capabilities<Mixed>>::IMPORTS;
    assert!(imports.contains(ImportSet::HTTP));
    let needs = |manifest: dekopon_provider_sdk::ProviderManifest| {
        serde_json::to_value(manifest).expect("fixture manifest")["capabilities"][0]["needs"]
            .clone()
    };
    assert_eq!(
        needs(manifest::<Mixed>().expect("fixture manifest")),
        json!([{"storage": "workspace"}])
    );
    assert_eq!(
        needs(manifest::<Web>().expect("fixture manifest")),
        json!(["http"])
    );
    assert_eq!(
        needs(manifest::<DurableFixture>().expect("fixture manifest")),
        json!([{"storage": "durable-files"}])
    );
    assert_eq!(
        needs(manifest::<HttpAssetsFixture>().expect("fixture manifest")),
        json!(["http"])
    );
}

struct HttpFixture;
struct HttpCall;
struct HttpClockFixture;
struct HttpClockCall;

macro_rules! http_provider {
    ($provider:ident, $capability:ident, $needs:ty, $body:expr) => {
        impl Provider for $provider {
            const ID: &'static str = "native-http";
            const COMMAND_WORDS: &'static [&'static str] = &["native-http"];
            const DESCRIPTION: &'static str = "Native HTTP fixture";
            type Args = ClockArgs;
            type Capabilities = ($capability,);
            fn propose(_: ClockArgs, _: bool) -> Result<Proposal<Self>, Usage> {
                Ok(Proposal::to::<$capability>(ClockInput {}))
            }
        }
        impl Capability for $capability {
            type Provider = $provider;
            const NAME: &'static str = "send";
            const DESCRIPTION: &'static str = "Sends a request";
            type Input = ClockInput;
            type Needs = $needs;
            type Error = Gone;
            fn run(_: ClockInput, needs: Self::Needs, out: &mut Stdout) -> Result<(), Gone> {
                writeln!(out, "{}", ($body)(needs))?;
                Ok(())
            }
        }
    };
}

fn fake_http_send(http: dekopon_provider_sdk::provider::Http) -> u64 {
    let request = dekopon_provider_sdk::provider::Request::new("GET", "https://example.test/")
        .expect("valid request");
    u64::from(http.send(request).expect("fake port responds").status)
}
http_provider!(
    HttpFixture,
    HttpCall,
    dekopon_provider_sdk::provider::Http,
    fake_http_send
);
http_provider!(
    HttpClockFixture,
    HttpClockCall,
    (
        dekopon_provider_sdk::provider::Http,
        dekopon_provider_sdk::provider::Clock
    ),
    |(http, clock): (
        dekopon_provider_sdk::provider::Http,
        dekopon_provider_sdk::provider::Clock
    )| { fake_http_send(http) + clock.now_unix_millis() }
);

#[test]
fn native_http_and_http_clock_tuple_reach_the_fake_port() {
    assert_eq!(
        with_port(FakePort::Http, || call::<HttpFixture>(
            "native-http.send",
            "{}"
        ))
        .stdout,
        "202\n"
    );
    assert_eq!(
        with_port(FakePort::Http, || call::<HttpClockFixture>(
            "native-http.send",
            "{}"
        ))
        .stdout,
        "325\n"
    );
}

#[test]
fn native_storage_and_assets_require_the_real_component_harness_even_in_a_tuple() {
    fn requires_harness<P: Provider>() {
        let exit = call::<P>("native-import.read", "{}");
        assert_eq!(exit.status, 1);
        assert_eq!(
            exit.stderr,
            "this capability needs the component harness (Harness<P>)\n"
        );
    }
    requires_harness::<DurableFixture>();
    requires_harness::<AssetsFixture>();
    requires_harness::<HttpAssetsFixture>();
    with_port(FakePort::Settings, requires_harness::<TupleFixture>);
}

fn run(words: &[&str], stdin_piped: bool) -> CommandRunOutcome {
    let argv: Vec<String> = words.iter().map(|word| (*word).to_owned()).collect();
    command::<Fixture>(&argv, stdin_piped)
}

#[derive(Clone, Default)]
struct Captured(Rc<RefCell<Vec<u8>>>);

impl Write for Captured {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.borrow_mut().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

struct Closed;

impl Write for Closed {
    fn write(&mut self, _: &[u8]) -> io::Result<usize> {
        Err(io::ErrorKind::BrokenPipe.into())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[derive(Debug, PartialEq)]
struct Exit {
    status: u8,
    stdout: String,
    stderr: String,
}

fn call_with<P: Provider>(capability: &str, input: &str, piped: Option<&'static str>) -> Exit {
    let captured = Captured::default();
    let NativeExit { status, stderr } = invoke_native::<P>(
        capability,
        input,
        NativeStdio {
            stdin: piped.map(|text| Box::new(text.as_bytes()) as Box<dyn io::Read>),
            stdout: Box::new(captured.clone()),
        },
    );
    let stdout = String::from_utf8(captured.0.take()).expect("UTF-8 stdout");
    Exit {
        status,
        stdout,
        stderr,
    }
}

fn call<P: Provider>(capability: &str, input: &str) -> Exit {
    call_with::<P>(capability, input, None)
}

fn walk(schema: &Value, visit: &mut impl FnMut(&serde_json::Map<String, Value>)) {
    match schema {
        Value::Object(object) => {
            visit(object);
            object.values().for_each(|value| walk(value, visit));
        }
        Value::Array(items) => items.iter().for_each(|value| walk(value, visit)),
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {}
    }
}

#[test]
fn the_manifest_derives_capability_ids_from_the_provider_and_capability_names() {
    let manifest = manifest::<Fixture>().expect("the fixture identifiers are valid");
    assert_eq!(manifest.id.as_str(), "fixture");
    assert_eq!(manifest.description, "Transforms text");
    assert_eq!(manifest.command_words, ["fixture"]);
    let ids: Vec<&str> = manifest
        .capabilities
        .iter()
        .map(|capability| capability.id.as_str())
        .collect();
    assert_eq!(ids, ["fixture.upper", "fixture.count"]);
    assert_eq!(manifest.capabilities[1].description, "Counts characters");
    let declared = serde_json::to_value(&manifest).expect("the manifest serializes");
    assert_eq!(declared["capabilities"][0].get("reuse"), None);
    assert_eq!(declared["capabilities"][1]["reuse"], "derived");
}

#[test]
fn a_declared_alias_reaches_the_manifest_and_a_provider_without_one_publishes_no_aliases_key() {
    let aliased = manifest::<Fixture>().expect("the fixture identifiers are valid");
    let declared = serde_json::to_value(&aliased).expect("the manifest serializes");
    assert_eq!(
        declared["aliases"],
        json!([{"name": "shout", "word": "fixture", "args": ["upper"]}])
    );
    let target = aliased
        .command_target("shout")
        .expect("the alias names a command");
    assert_eq!(target.word, "fixture");
    let rest = ["--text".to_owned(), "hi".to_owned()];
    let argv = target.argv(&rest);
    assert_eq!(*argv, ["upper", "--text", "hi"]);
    assert_eq!(
        command::<Fixture>(&argv, false),
        command::<Fixture>(
            &["upper".to_owned(), "--text".to_owned(), "hi".to_owned()],
            false
        )
    );

    let plain = manifest::<ClockFixture>().expect("the clock fixture identifiers are valid");
    assert!(plain.aliases.is_empty());
    let encoded = serde_json::to_value(&plain).expect("the manifest serializes");
    assert_eq!(encoded.get("aliases"), None, "{encoded}");
    assert_eq!(
        serde_json::from_value::<dekopon_provider_sdk::ProviderManifest>(encoded)
            .expect("an alias-free manifest decodes"),
        plain
    );
}

#[test]
fn every_input_schema_is_closed_and_inline() {
    let manifest = manifest::<Fixture>().expect("the fixture identifiers are valid");
    for capability in &manifest.capabilities {
        let schema = &capability.input_schema;
        assert_eq!(schema["type"], "object", "{schema}");
        walk(schema, &mut |object| {
            for key in ["$ref", "$defs", "$schema", "definitions", "title"] {
                assert!(!object.contains_key(key), "{key} in {schema}");
            }
            if object.get("type") == Some(&json!("object")) {
                assert_eq!(object.get("additionalProperties"), Some(&json!(false)));
            }
        });
    }
    let count = &manifest.capabilities[1].input_schema;
    assert_eq!(count["required"], json!(["text"]));
    assert_eq!(
        count["properties"]["limit"]["description"],
        "The largest count that succeeds"
    );
}

#[test]
fn a_call_dispatches_to_the_named_capability_and_writes_its_stdout() {
    let exit = call::<Fixture>("fixture.upper", r#"{"text":"hello"}"#);
    assert_eq!(
        (exit.status, exit.stdout.as_str(), exit.stderr.as_str()),
        (0, "HELLO\n", "")
    );
    let exit = call::<Fixture>("fixture.count", r#"{"text":"hello","limit":5}"#);
    assert_eq!((exit.status, exit.stdout.as_str()), (0, "5\n"));
}

#[test]
fn piped_lines_stream_to_stdout_and_a_usage_failure_exits_2_with_its_message_on_stderr() {
    let exit = call_with::<Fixture>("fixture.upper", "{}", Some("a\nb\n"));
    assert_eq!(
        (exit.status, exit.stdout.as_str(), exit.stderr.as_str()),
        (0, "A\nB\n", "")
    );

    let exit = call_with::<Fixture>("fixture.upper", "{}", Some("a\n\nb\n"));
    assert_eq!(exit.status, 2);
    assert_eq!(exit.stdout, "A\n");
    assert_eq!(exit.stderr, "fixture upper: a piped line is empty\n");
}

#[test]
fn zero_byte_piped_input_differs_from_nothing_piped_and_both_are_usage_errors() {
    let empty = call_with::<Fixture>("fixture.upper", "{}", Some(""));
    let absent = call::<Fixture>("fixture.upper", "{}");
    assert_eq!(
        (empty.status, empty.stderr.as_str()),
        (2, "fixture upper: nothing was piped in\n")
    );
    assert_eq!(
        (absent.status, absent.stderr.as_str()),
        (2, "fixture upper: nothing was piped in\n")
    );
    assert!(
        invoke_native::<Fixture>(
            "fixture.stray",
            "{}",
            NativeStdio {
                stdin: None,
                stdout: Box::new(io::sink()),
            },
        )
        .status
            != 0
    );
}

#[test]
fn a_write_to_a_closed_stdout_exits_141_whatever_the_capability_returns() {
    let exit = invoke_native::<Fixture>(
        "fixture.upper",
        "{}",
        NativeStdio {
            stdin: Some(Box::new(&b"a\nb\n"[..])),
            stdout: Box::new(Closed),
        },
    );
    assert_eq!(
        exit,
        NativeExit {
            status: 141,
            stderr: String::new()
        }
    );
}

#[test]
fn a_capability_failure_exits_with_its_code_s_status_and_display_message() {
    let exit = call::<Fixture>("fixture.count", r#"{"text":"hello"}"#);
    assert_eq!(exit.status, TOO_LONG.status().get());
    assert_eq!(exit.status, 3);
    assert_eq!(exit.stdout, "");
    assert_eq!(exit.stderr, format!("{}\n", CountFailure::TooLong));
    assert_eq!(Code::new("default").status().get(), 1);
    assert_eq!(Code::USAGE.status().get(), 2);
}

#[test]
fn an_unknown_capability_fails_with_the_sdk_status_and_static_message() {
    for capability in ["fixture.stray", "other.upper", "fixture", "Not Valid"] {
        let exit = call::<Fixture>(capability, r#"{"text":"x"}"#);
        assert_eq!(
            exit.status,
            SdkFailure::UnknownCapability.code().status().get()
        );
        assert_eq!(exit.stderr, format!("{}\n", SdkFailure::UnknownCapability));
    }
}

#[test]
fn a_null_for_a_string_field_names_the_field() {
    let exit = call::<Fixture>("fixture.count", r#"{"text":null}"#);
    assert_eq!(
        (exit.status, exit.stdout.as_str(), exit.stderr.as_str()),
        (2, "", "invalid input: text: wrong type\n")
    );
}

#[test]
fn an_unknown_input_field_names_the_field() {
    let exit = call::<Fixture>("fixture.count", r#"{"text":"x","extra":null}"#);
    assert_eq!(
        (exit.status, exit.stdout.as_str(), exit.stderr.as_str()),
        (2, "", "invalid input: extra: unknown field\n")
    );
}

#[test]
fn a_missing_input_field_names_the_field() {
    let exit = call::<Fixture>("fixture.count", r#"{"limit":1}"#);
    assert_eq!(
        (exit.status, exit.stdout.as_str(), exit.stderr.as_str()),
        (2, "", "invalid input: text: missing field\n")
    );
}

#[test]
fn a_nested_input_field_names_its_path() {
    let exit = call::<Faulty<Tree>>(
        "faulty.take",
        r#"{"children":[{"children":[]},{"children":[]},{"children":null}]}"#,
    );
    assert_eq!(
        (exit.status, exit.stdout.as_str(), exit.stderr.as_str()),
        (2, "", "invalid input: children[2].children: wrong type\n")
    );
}

#[test]
fn an_input_refusal_never_echoes_a_sentinel_value() {
    for (input, expected) in [
        (
            r#"{"text":"x","limit":"SENTINEL-INPUT-VALUE"}"#,
            "invalid input: limit: wrong type\n",
        ),
        (
            r#"{"text":"x","extra":"SENTINEL-INPUT-VALUE"}"#,
            "invalid input: extra: unknown field\n",
        ),
        (
            "{SENTINEL-INPUT-VALUE",
            "the input does not match the capability's input schema\n",
        ),
        (
            r#"{"text":"x","text":"SENTINEL-INPUT-VALUE","limit":100}"#,
            "the input does not match the capability's input schema\n",
        ),
    ] {
        let exit = call::<Fixture>("fixture.count", input);
        assert_eq!(
            (exit.status, exit.stdout.as_str(), exit.stderr.as_str()),
            (2, "", expected)
        );
    }
}

#[test]
fn the_sdk_owns_distinct_codes_for_its_own_failures() {
    let codes = [
        SdkFailure::UnknownCapability,
        SdkFailure::InvalidInput,
        SdkFailure::InvalidSettings,
        SdkFailure::SerializationFailed,
    ]
    .map(|failure| failure.code().as_str());
    assert_eq!(
        codes,
        [
            "unknown-capability",
            "invalid-input",
            "invalid-settings",
            "serialization-failed"
        ]
    );
}

#[test]
fn help_and_usage_render_from_the_args_with_no_escape_byte() {
    let CommandRunOutcome::Rendered {
        stdout,
        stderr,
        status,
    } = run(&["--help"], false)
    else {
        panic!("help renders");
    };
    assert_eq!(status, 0);
    assert!(stderr.is_empty(), "{stderr:?}");
    assert!(stdout.contains("Usage: fixture <COMMAND>"), "{stdout:?}");
    assert!(stdout.contains("upper"), "{stdout:?}");

    for words in [
        &["--help"][..],
        &["upper", "--help"],
        &["bogus"],
        &["count"],
    ] {
        let CommandRunOutcome::Rendered { stdout, stderr, .. } = run(words, false) else {
            panic!("{words:?} renders");
        };
        assert!(!stdout.contains('\u{1b}'), "{words:?}: {stdout:?}");
        assert!(!stderr.contains('\u{1b}'), "{words:?}: {stderr:?}");
    }

    let CommandRunOutcome::Rendered {
        stdout,
        stderr,
        status,
    } = run(&["count"], false)
    else {
        panic!("a missing argument renders a usage error");
    };
    assert_eq!(status, 2);
    assert!(stdout.is_empty(), "{stdout:?}");
    assert!(stderr.contains("Usage: fixture count"), "{stderr:?}");
}

#[test]
fn implicit_clap_help_is_rendered_once_without_appended_usage_help() {
    let error = Args::try_parse_from(["fixture"])
        .err()
        .expect("missing subcommand");
    assert_eq!(
        error.kind(),
        clap::error::ErrorKind::DisplayHelpOnMissingArgumentOrSubcommand
    );
    let original = error.render().to_string();
    let CommandRunOutcome::Rendered {
        stdout,
        stderr,
        status,
    } = run(&[], false)
    else {
        panic!("implicit help must render");
    };
    assert_eq!(status, 2);
    assert!(stdout.is_empty(), "{stdout}");
    assert_eq!(
        stderr, original,
        "implicit clap help must not be appended twice"
    );
}

#[test]
fn a_bad_flag_keeps_clap_error_and_appends_the_matched_help() {
    let CommandRunOutcome::Rendered {
        stdout,
        stderr,
        status,
    } = run(&["count", "--bearer", DRN, "abc", "--not-an-option"], false)
    else {
        panic!("bad flag must render");
    };
    assert_eq!(status, 2);
    assert!(stdout.is_empty());
    assert!(
        stderr.starts_with("error: unexpected argument '--not-an-option'"),
        "{stderr}"
    );
    assert!(stderr.contains("Usage: fixture count"), "{stderr}");
    assert!(
        stderr.contains("Count the characters of the text"),
        "{stderr}"
    );
    assert!(stderr.contains("--bearer <BEARER>"), "{stderr}");
    assert!(!stderr.contains("Upper-case the text"), "{stderr}");
    assert!(stderr.contains("--help"), "{stderr}");
}

#[test]
fn a_command_proposes_the_capability_with_its_typed_input() {
    assert_eq!(
        run(&["upper", "--text", "hi"], false),
        CommandRunOutcome::Proposed {
            capability: "fixture.upper".parse().expect("valid id"),
            input: json!({"text": "hi"}),
            memory: None,
            secret_use: None,
        }
    );
    assert_eq!(
        run(&["upper"], true),
        CommandRunOutcome::Proposed {
            capability: "fixture.upper".parse().expect("valid id"),
            input: json!({"text": null}),
            memory: None,
            secret_use: None,
        }
    );
}

#[test]
fn a_proposal_carries_its_secret_use() {
    assert_eq!(
        run(&["count", "abc", "--bearer", DRN], false),
        CommandRunOutcome::Proposed {
            capability: "fixture.count".parse().expect("valid id"),
            input: json!({"text": "abc", "limit": 8}),
            memory: None,
            secret_use: Some(SecretUseProposal::HttpBearer {
                secret: DRN.parse().expect("canonical DRN"),
            }),
        }
    );
}

#[test]
fn a_provider_usage_error_is_a_failed_run_with_the_usage_code() {
    assert_eq!(
        run(&["upper"], false),
        CommandRunOutcome::Failed {
            error: ComponentFailure {
                code: Code::USAGE.as_str().to_owned(),
                message: "fixture upper: pass --text or pipe input".to_owned(),
            },
        }
    );
}

#[test]
fn a_proposal_for_an_unlisted_capability_is_refused() {
    let CommandRunOutcome::Failed { error } = run(&["stray"], false) else {
        panic!("an unlisted capability cannot be proposed");
    };
    assert_eq!(error.code, SdkFailure::UnknownCapability.code().as_str());
}

#[derive(Parser)]
#[command(name = "faulty")]
struct NoArgs;

struct Faulty<I>(PhantomData<I>);

impl<I: Faulted> Provider for Faulty<I> {
    const ID: &'static str = "faulty";
    const COMMAND_WORDS: &'static [&'static str] = &["faulty"];
    const DESCRIPTION: &'static str = "Declares an input schema the SDK refuses";
    type Args = NoArgs;
    type Capabilities = (Take<I>,);

    fn propose(_: NoArgs, _: bool) -> Result<Proposal<Self>, Usage> {
        Err(Usage::new("faulty takes no proposal"))
    }
}

trait Faulted: DeserializeOwned + Serialize + JsonSchema + 'static {}

#[derive(Deserialize, Serialize, JsonSchema)]
struct Open {
    text: String,
}

impl Faulted for Open {}

#[derive(Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct Tree {
    children: Vec<Tree>,
}

impl Faulted for Tree {}

struct Take<I>(PhantomData<I>);

impl<I: Faulted> Capability for Take<I> {
    type Provider = Faulty<I>;
    const NAME: &'static str = "take";
    const DESCRIPTION: &'static str = "Takes the input";
    type Input = I;
    type Needs = ();
    type Error = Infallible;

    fn run(_: I, (): (), _: &mut Stdout) -> Result<(), Infallible> {
        Ok(())
    }
}

#[test]
fn a_manifest_refuses_an_input_schema_that_is_open_or_holds_a_reference() {
    assert!(matches!(
        manifest::<Faulty<Open>>(),
        Err(ManifestError::Schema {
            capability: "take",
            fault: SchemaFault::Open
        })
    ));
    assert!(matches!(
        manifest::<Faulty<Tree>>(),
        Err(ManifestError::Schema {
            capability: "take",
            fault: SchemaFault::Reference
        })
    ));
}

#[derive(Default, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct Link {
    #[serde(rename = "$ref")]
    target: String,
}

#[derive(Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct Linked {
    #[serde(default)]
    link: Link,
}

impl Faulted for Linked {}

#[test]
fn a_ref_named_property_or_default_is_data_not_a_reference() {
    let manifest = manifest::<Faulty<Linked>>().expect("a closed inline schema is published");
    let link = &manifest.capabilities[0].input_schema["properties"]["link"];
    assert_eq!(link["default"], json!({"$ref": ""}));
    assert_eq!(link["properties"]["$ref"]["type"], "string");
}

struct SpawnFixture;
struct SpawnCall;

type SpawnNeeds = (
    dekopon_provider_sdk::provider::Http,
    dekopon_provider_sdk::provider::Clock,
    dekopon_provider_sdk::provider::Monotonic,
    dekopon_provider_sdk::provider::Random,
    dekopon_provider_sdk::provider::Spawn,
);

impl Provider for SpawnFixture {
    const ID: &'static str = "native-spawn";
    const COMMAND_WORDS: &'static [&'static str] = &["native-spawn"];
    const DESCRIPTION: &'static str = "Native spawn fixture";
    type Args = ClockArgs;
    type Capabilities = (SpawnCall,);
    fn propose(_: ClockArgs, _: bool) -> Result<Proposal<Self>, Usage> {
        Ok(Proposal::to::<SpawnCall>(ClockInput {}))
    }
}

impl Capability for SpawnCall {
    type Provider = SpawnFixture;
    const NAME: &'static str = "run";
    const DESCRIPTION: &'static str = "Runs a child script";
    type Input = ClockInput;
    type Needs = SpawnNeeds;
    type Error = Gone;
    fn run(_: ClockInput, needs: SpawnNeeds, out: &mut Stdout) -> Result<(), Gone> {
        use dekopon_provider_sdk::provider::{ChildStdin, Exit, SpawnError};
        let (_, _, _, _, spawn) = needs;
        let mut child = spawn
            .run("gh pr list | rg x", ChildStdin::Inherit)
            .map_err(|SpawnError::Busy| Gone)?;
        io::copy(&mut child.stdout, out)?;
        let Exit { status, stderr, .. } = child.wait();
        writeln!(out, "{status} {stderr}")?;
        Ok(())
    }
}

#[test]
fn spawn_signatures_compile_and_declare_the_spawn_import() {
    use dekopon_provider_sdk::provider::{ImportSet, Needs};
    let imports = <SpawnNeeds as Needs>::IMPORTS;
    assert!(imports.contains(ImportSet::SPAWN));
    assert!(imports.contains(ImportSet::RANDOM));
    assert!(!ImportSet::RANDOM.contains(ImportSet::SPAWN));
    assert_eq!(
        <<SpawnFixture as Provider>::Capabilities as dekopon_provider_sdk::provider::Capabilities<SpawnFixture>>::IMPORTS,
        imports
    );
}

struct WideFixture;

impl Provider for WideFixture {
    const ID: &'static str = "wide";
    const COMMAND_WORDS: &'static [&'static str] = &["wide"];
    const DESCRIPTION: &'static str = "Sixty-four capabilities";
    type Args = ClockArgs;
    type Capabilities = (
        W1,
        W2,
        W3,
        W4,
        W5,
        W6,
        W7,
        W8,
        W9,
        W10,
        W11,
        W12,
        W13,
        W14,
        W15,
        W16,
        W17,
        W18,
        W19,
        W20,
        W21,
        W22,
        W23,
        W24,
        W25,
        W26,
        W27,
        W28,
        W29,
        W30,
        W31,
        W32,
        W33,
        W34,
        W35,
        W36,
        W37,
        W38,
        W39,
        W40,
        W41,
        W42,
        W43,
        W44,
        W45,
        W46,
        W47,
        W48,
        W49,
        W50,
        W51,
        W52,
        W53,
        W54,
        W55,
        W56,
        W57,
        W58,
        W59,
        W60,
        W61,
        W62,
        W63,
        W64,
    );
    fn propose(_: ClockArgs, _: bool) -> Result<Proposal<Self>, Usage> {
        Ok(Proposal::to::<W1>(ClockInput {}))
    }
}

macro_rules! wide {
    ($($capability:ident = $name:literal),+) => {$(
        struct $capability;
        impl Capability for $capability {
            type Provider = WideFixture;
            const NAME: &'static str = $name;
            const DESCRIPTION: &'static str = "Writes its own name";
            type Input = ClockInput;
            type Needs = ();
            type Error = Gone;
            fn run(_: ClockInput, (): (), out: &mut Stdout) -> Result<(), Gone> {
                writeln!(out, "{}", Self::NAME)?;
                Ok(())
            }
        }
    )+};
}

wide!(
    W1 = "w1",
    W2 = "w2",
    W3 = "w3",
    W4 = "w4",
    W5 = "w5",
    W6 = "w6",
    W7 = "w7",
    W8 = "w8",
    W9 = "w9",
    W10 = "w10",
    W11 = "w11",
    W12 = "w12",
    W13 = "w13",
    W14 = "w14",
    W15 = "w15",
    W16 = "w16",
    W17 = "w17",
    W18 = "w18",
    W19 = "w19",
    W20 = "w20",
    W21 = "w21",
    W22 = "w22",
    W23 = "w23",
    W24 = "w24",
    W25 = "w25",
    W26 = "w26",
    W27 = "w27",
    W28 = "w28",
    W29 = "w29",
    W30 = "w30",
    W31 = "w31",
    W32 = "w32",
    W33 = "w33",
    W34 = "w34",
    W35 = "w35",
    W36 = "w36",
    W37 = "w37",
    W38 = "w38",
    W39 = "w39",
    W40 = "w40",
    W41 = "w41",
    W42 = "w42",
    W43 = "w43",
    W44 = "w44",
    W45 = "w45",
    W46 = "w46",
    W47 = "w47",
    W48 = "w48",
    W49 = "w49",
    W50 = "w50",
    W51 = "w51",
    W52 = "w52",
    W53 = "w53",
    W54 = "w54",
    W55 = "w55",
    W56 = "w56",
    W57 = "w57",
    W58 = "w58",
    W59 = "w59",
    W60 = "w60",
    W61 = "w61",
    W62 = "w62",
    W63 = "w63",
    W64 = "w64"
);

#[test]
fn a_provider_with_sixty_four_capabilities_lists_them_in_order_and_dispatches_the_last() {
    let manifest = manifest::<WideFixture>().expect("the wide identifiers are valid");
    let ids: Vec<&str> = manifest
        .capabilities
        .iter()
        .map(|capability| capability.id.as_str())
        .collect();
    let expected: Vec<String> = (1..=64).map(|index| format!("wide.w{index}")).collect();
    assert_eq!(ids, expected);
    let exit = call::<WideFixture>("wide.w64", "{}");
    assert_eq!(
        (exit.status, exit.stdout.as_str(), exit.stderr.as_str()),
        (0, "w64\n", "")
    );
}

struct RowFixture<T>(PhantomData<T>);

impl<T: Rows<Provider = Self, Input = CountInput>> Provider for RowFixture<T> {
    const ID: &'static str = "fixture";
    const COMMAND_WORDS: &'static [&'static str] = &["fixture"];
    const DESCRIPTION: &'static str = "A table of actions";
    type Args = ClockArgs;
    type Capabilities = Table<T>;

    fn propose(_: ClockArgs, _: bool) -> Result<Proposal<Self>, Usage> {
        const STRAY: Row = Row {
            name: "stray",
            description: "Not listed",
            reuse: Reuse::Never,
        };
        Ok(Proposal::row::<T>(
            &STRAY,
            CountInput {
                text: "x".into(),
                limit: 1,
            },
        ))
    }
}

struct Actions;

impl Rows for Actions {
    type Provider = RowFixture<Self>;
    type Input = CountInput;
    type Needs = dekopon_provider_sdk::provider::Http;
    type Error = Gone;

    fn rows() -> &'static [Row] {
        static LABELS: LazyLock<[(String, String); 200]> = LazyLock::new(|| {
            std::array::from_fn(|i| (format!("action{i}"), format!("Action {i}")))
        });
        static ROWS: LazyLock<Vec<Row>> = LazyLock::new(|| {
            LABELS
                .iter()
                .map(|(name, description)| Row {
                    name,
                    description,
                    reuse: Reuse::Derived,
                })
                .collect()
        });
        &ROWS
    }

    fn run(
        row: &'static Row,
        input: CountInput,
        _: Self::Needs,
        out: &mut Stdout,
    ) -> Result<(), Gone> {
        writeln!(out, "{} {}", row.name, input.text)?;
        Ok(())
    }
}

#[test]
fn a_table_lists_two_hundred_actions_in_order_and_runs_the_last() {
    use dekopon_provider_sdk::provider::{Capabilities, Needs};

    let table = manifest::<RowFixture<Actions>>().expect("valid table");
    let tuple = manifest::<Fixture>().expect("valid tuple");
    let schema = &tuple.capabilities[1].input_schema;
    assert_eq!(
        <Table<Actions> as Capabilities<RowFixture<Actions>>>::IMPORTS,
        <Actions as Rows>::Needs::IMPORTS
    );
    assert_eq!(table.capabilities.len(), 200);
    for (i, action) in table.capabilities.iter().enumerate() {
        assert_eq!(action.id.as_str(), format!("fixture.action{i}"));
        assert_eq!(action.description, format!("Action {i}"));
        assert_eq!(&action.input_schema, schema);
        assert_eq!(action.needs, [dekopon_provider_sdk::CapabilityNeed::Http]);
        assert_eq!(action.reuse, Reuse::Derived);
    }
    let exit = call::<RowFixture<Actions>>("fixture.action199", r#"{"text":"last"}"#);
    assert_eq!(
        (exit.status, exit.stdout.as_str(), exit.stderr.as_str()),
        (0, "action199 last\n", "")
    );
}

#[test]
fn a_table_refuses_an_unlisted_proposal_and_call_like_a_tuple() {
    assert_eq!(
        command::<RowFixture<Actions>>(&[], false),
        run(&["stray"], false)
    );
    let input = r#"{"text":"x"}"#;
    assert_eq!(
        call::<RowFixture<Actions>>("fixture.stray", input),
        call::<Fixture>("fixture.stray", input)
    );
}

#[test]
fn a_table_reports_the_same_input_errors_as_a_tuple() {
    for input in [
        r#"{"text":null}"#,
        r#"{"text":"x","extra":null}"#,
        r#"{"limit":1}"#,
    ] {
        assert_eq!(
            call::<RowFixture<Actions>>("fixture.action0", input),
            call::<Fixture>("fixture.count", input)
        );
    }
}

#[test]
fn a_table_rejects_an_invalid_name_like_a_tuple() {
    struct Invalid;

    impl Provider for Invalid {
        const ID: &'static str = "fixture";
        const COMMAND_WORDS: &'static [&'static str] = &["fixture"];
        const DESCRIPTION: &'static str = "Invalid name";
        type Args = ClockArgs;
        type Capabilities = (Self,);
        fn propose(_: ClockArgs, _: bool) -> Result<Proposal<Self>, Usage> {
            Err(Usage::new("invalid name"))
        }
    }

    impl Capability for Invalid {
        type Provider = Self;
        const NAME: &'static str = "bad name";
        const DESCRIPTION: &'static str = "Invalid name";
        type Input = CountInput;
        type Needs = ();
        type Error = Infallible;
        fn run(_: CountInput, (): (), _: &mut Stdout) -> Result<(), Infallible> {
            Ok(())
        }
    }

    impl Rows for Invalid {
        type Provider = RowFixture<Self>;
        type Input = CountInput;
        type Needs = ();
        type Error = Infallible;
        fn rows() -> &'static [Row] {
            &[Row {
                name: Self::NAME,
                description: <Self as Capability>::DESCRIPTION,
                reuse: Self::REUSE,
            }]
        }
        fn run(
            _: &'static Row,
            input: CountInput,
            (): (),
            out: &mut Stdout,
        ) -> Result<(), Infallible> {
            <Self as Capability>::run(input, (), out)
        }
    }

    let error = manifest::<Invalid>().expect_err("invalid tuple identifier");
    assert!(matches!(error, ManifestError::Identifier(_)));
    assert_eq!(
        manifest::<RowFixture<Invalid>>().expect_err("invalid row identifier"),
        error
    );
}
