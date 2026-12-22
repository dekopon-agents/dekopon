#![allow(clippy::unwrap_used)]
use std::{fmt, io::Write};

use dekopon_provider_sdk::{
    EffectKind, RiskLevel,
    clap::Parser,
    provider::{
        Capability, Code, Failure, Proposal, Provider, Stdout, Storage, Usage, Workspace,
        workspace::{EntryKind, Expect, Failure as Refused, Op, StageFrom, StorageError},
    },
};
use dekopon_provider_sdk_testkit::{Native, StorageAccess, Workspace as Pool};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

struct Files;
struct Step;

#[derive(Parser)]
struct NoArgs {}

#[derive(Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct StepInput {
    step: Name,
}

#[derive(Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "kebab-case")]
enum Name {
    Exercise,
    CommitThenFail,
    Read,
    Batch,
    ReadBatch,
    Queue,
    ReadQueue,
    Conflict,
}

enum Broke {
    Storage(StorageError),
    Deliberate,
    Output,
}

impl fmt::Display for Broke {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Storage(error) => write!(formatter, "{error:?}"),
            Self::Deliberate => formatter.write_str("failed after a commit"),
            Self::Output => formatter.write_str("stdout is closed"),
        }
    }
}

impl Failure for Broke {
    fn code(&self) -> Code {
        Code::new(match self {
            Self::Storage(_) => "storage",
            Self::Deliberate => "deliberate",
            Self::Output => "output",
        })
    }
}

impl From<StorageError> for Broke {
    fn from(error: StorageError) -> Self {
        Self::Storage(error)
    }
}

impl Provider for Files {
    const ID: &'static str = "files";
    const COMMAND_WORDS: &'static [&'static str] = &["files"];
    const DESCRIPTION: &'static str = "Workspace conformance fixture";
    type Args = NoArgs;
    type Capabilities = (Step,);
    fn propose(_: NoArgs, _: bool) -> Result<Proposal<Self>, Usage> {
        Ok(Proposal::to::<Step>(StepInput { step: Name::Read }))
    }
}

impl Capability for Step {
    type Provider = Files;
    const NAME: &'static str = "step";
    const DESCRIPTION: &'static str = "Runs one workspace step";
    const EFFECT: EffectKind = EffectKind::LocalWrite;
    const RISK: RiskLevel = RiskLevel::Medium;
    type Input = StepInput;
    type Needs = Storage<Workspace>;
    type Error = Broke;
    fn run(input: StepInput, pool: Storage<Workspace>, out: &mut Stdout) -> Result<(), Broke> {
        let value = match input.step {
            Name::Exercise => exercise(&pool)?,
            Name::CommitThenFail => {
                let staged = pool.stage("notes/a.txt", StageFrom::Empty)?;
                staged.write_at(0, b"lost")?;
                staged.commit(Expect::Any)?;
                return Err(Broke::Deliberate);
            }
            Name::Queue => queued(&pool)?,
            Name::ReadQueue => json!([
                read(&pool, "dir/x")?,
                read(&pool, "deferred")?,
                read(&pool, "leak")?
            ]),
            Name::Conflict => {
                let file = pool.open("dir/x")?;
                pool.queue(&[
                    Op::Write {
                        path: "leak".into(),
                        bytes: b"no".to_vec(),
                        expect: Expect::Any,
                    },
                    Op::remove("dir/x", file),
                ])?;
                publish(&pool, "dir/x", b"new")?;
                json!({})
            }
            Name::Batch => {
                let ops = BATCH.map(|path| Op::Write {
                    path: path.to_owned(),
                    bytes: path.as_bytes().to_vec(),
                    expect: Expect::Absent,
                });
                let limit = pool.usage().max_call_bytes;
                pool.queue_batched(&ops)?;
                json!(limit)
            }
            Name::ReadBatch => json!(BATCH.map(|path| read(&pool, path).unwrap())),
            Name::Read => {
                let files = ["notes/a.txt", "notes/b.txt", "notes/d.txt", "scratch.txt"]
                    .map(|path| read(&pool, path).unwrap());
                json!({"files": files, "write": refusal(pool.create_directory("denied"))})
            }
        };
        writeln!(out, "{value}").map_err(|_closed| Broke::Output)
    }
}

const BATCH: [&str; 3] = ["batch-a.txt", "batch-b.txt", "batch-c.txt"];

fn read(pool: &Storage<Workspace>, path: &str) -> Result<Option<String>, StorageError> {
    match pool.open(path) {
        Ok(file) => Ok(Some(text(file.read_at(0, 1024)?))),
        Err(StorageError {
            failure: Refused::NotFound,
            ..
        }) => Ok(None),
        Err(error) => Err(error),
    }
}

fn publish(pool: &Storage<Workspace>, path: &str, bytes: &[u8]) -> Result<(), StorageError> {
    let staged = pool.stage(path, StageFrom::Empty)?;
    staged.write_at(0, bytes)?;
    staged.publish()
}

fn text(bytes: Vec<u8>) -> String {
    String::from_utf8(bytes).unwrap()
}

fn refusal<T>(result: Result<T, StorageError>) -> &'static str {
    match result.map(drop).map_err(|error| error.failure) {
        Ok(()) => "ok",
        Err(Refused::NotFound) => "not-found",
        Err(Refused::AlreadyExists) => "already-exists",
        Err(Refused::InvalidPath) => "invalid-path",
        Err(Refused::NameTooLong) => "name-too-long",
        Err(Refused::NotADirectory) => "not-a-directory",
        Err(Refused::IsADirectory) => "is-a-directory",
        Err(Refused::NotEmpty) => "not-empty",
        Err(Refused::PermissionDenied) => "permission-denied",
        Err(Refused::QuotaExceeded(_)) => "quota-exceeded",
        Err(Refused::Closed) => "closed",
        Err(Refused::Io) => "io",
        Err(Refused::Changed) => "changed",
    }
}

fn queued(pool: &Storage<Workspace>) -> Result<Value, StorageError> {
    pool.queue(&[
        Op::CreateDirectory("dir".into()),
        Op::Write {
            path: "dir/x".into(),
            bytes: b"old".to_vec(),
            expect: Expect::Absent,
        },
        Op::Write {
            path: "deferred".into(),
            bytes: b"later".to_vec(),
            expect: Expect::Absent,
        },
    ])?;
    let old = pool.open("dir/x")?;
    let staged = pool.stage("dir/x", StageFrom::Current)?;
    staged.write_at(0, b"new")?;
    assert_eq!(refusal(staged.commit(Expect::Absent)), "already-exists");
    staged.commit(Expect::Unchanged(&old))?;
    assert_eq!(
        refusal(pool.queue(&[
            Op::Write {
                path: "leak".into(),
                bytes: b"no".to_vec(),
                expect: Expect::Any
            },
            Op::CreateDirectory("dir/tmp".into()),
            Op::remove("dir/x", old),
        ])),
        "changed"
    );
    assert!(pool.stat("dir/tmp")?.is_none());
    pool.queue_directory("dir/child/nested")?;
    assert!(pool.stat("dir/child/nested")?.is_some());
    pool.queue(&[Op::remove_any("dir/child/nested")])?;
    publish(pool, "dir/child/file", b"inside")?;
    pool.rename("dir/child/file", "dir/moved")?;
    pool.remove("dir/moved")?;
    pool.queue(&[Op::PruneDirectory("dir/child".into())])?;
    assert_eq!(pool.list("dir", None, 8)?.entries.len(), 1);
    Ok(json!([read(pool, "dir/x")?, read(pool, "deferred")?]))
}

fn exercise(pool: &Storage<Workspace>) -> Result<Value, StorageError> {
    let before = pool.usage();
    pool.create_directory("notes")?;

    let staged = pool.stage("notes/a.txt", StageFrom::Empty)?;
    staged.write_at(0, b"hello")?;
    let staged_bytes = text(staged.read_at(0, 64)?);
    let staged_size = staged.stat()?.size;
    staged.publish()?;
    let file = pool.open("notes/a.txt")?;
    let published = text(file.read_at(0, 64)?);
    let file_stat = file.stat()?;

    let staged = pool.stage("notes/a.txt", StageFrom::Current)?;
    staged.write_at(5, b" world")?;
    let appended = text(staged.read_at(0, 64)?);
    staged.commit(Expect::Any)?;
    let committed = read(pool, "notes/a.txt")?;

    let staged = pool.stage("notes/b.txt", StageFrom::Empty)?;
    staged.write_at(0, b"never")?;
    staged.discard();

    publish(pool, "notes/c.txt", b"moved")?;
    pool.rename("notes/c.txt", "notes/d.txt")?;
    publish(pool, "scratch.txt", b"gone")?;
    pool.remove("scratch.txt")?;

    let first = pool.list("notes", None, 1)?;
    let rest = pool.list("notes", first.next_cursor.as_deref(), 16)?;
    let names = |listing: &dekopon_provider_sdk::provider::workspace::Listing| {
        listing
            .entries
            .iter()
            .map(|entry| (entry.name.clone(), entry.stat.kind == EntryKind::File))
            .collect::<Vec<_>>()
    };
    let notes = pool
        .stat("notes")?
        .map(|stat| stat.kind == EntryKind::Directory);
    let after = pool.usage();
    Ok(json!({
        "usageBefore": [before.used_bytes, before.files],
        "staged": [staged_bytes, staged_size],
        "published": [published, file_stat.size, file_stat.kind == EntryKind::File],
        "appended": appended,
        "committedReadsOld": committed,
        "discarded": pool.stat("notes/b.txt")?.is_none(),
        "renamedAway": pool.stat("notes/c.txt")?.is_none(),
        "removed": pool.stat("scratch.txt")?.is_none(),
        "notesIsDirectory": notes,
        "pages": [names(&first), first.next_cursor.is_some(), names(&rest), rest.next_cursor],
        "missing": refusal(pool.open("missing.txt")),
        "escape": refusal(pool.stat("notes/../a.txt")),
        "longName": refusal(pool.stat(&"x".repeat(256))),
        "notEmpty": refusal(pool.remove("notes")),
        "usageGrew": after.used_bytes > before.used_bytes && after.files > before.files,
    }))
}

fn step(
    pool: &Pool,
    access: StorageAccess,
    step: &str,
) -> dekopon_provider_sdk_testkit::NativeOutput {
    Native::<Files>::new()
        .workspace(pool, access)
        .call("files.step", &json!({ "step": step }).to_string())
}

fn stdout(output: &dekopon_provider_sdk_testkit::NativeOutput) -> Value {
    assert_eq!(output.status, 0, "{}", output.stderr);
    serde_json::from_slice(&output.stdout).unwrap()
}

#[test]
fn native_workspace_ops_run_against_the_real_host_and_commit_only_on_success() {
    let pool = Pool::new().unwrap();
    assert_eq!(
        stdout(&step(&pool, StorageAccess::ReadWrite, "exercise")),
        json!({
            "usageBefore": [0, 0],
            "staged": ["hello", 5],
            "published": ["hello", 5, true],
            "appended": "hello world",
            "committedReadsOld": "hello",
            "discarded": true,
            "renamedAway": true,
            "removed": true,
            "notesIsDirectory": true,
            "pages": [[["a.txt", true]], true, [["d.txt", true]], null],
            "missing": "not-found",
            "escape": "invalid-path",
            "longName": "name-too-long",
            "notEmpty": "not-empty",
            "usageGrew": true,
        })
    );
    let committed = json!({
        "files": ["hello world", null, "moved", null],
        "write": "permission-denied",
    });
    assert_eq!(
        stdout(&step(&pool, StorageAccess::ReadOnly, "read")),
        committed
    );

    let failed = step(&pool, StorageAccess::ReadWrite, "commit-then-fail");
    assert_ne!(failed.status, 0);
    assert_eq!(
        stdout(&step(&pool, StorageAccess::ReadOnly, "read")),
        committed
    );
}

#[test]
fn native_workspace_need_without_a_pool_still_requires_the_component_harness() {
    let output = Native::<Files>::new().call("files.step", r#"{"step":"read"}"#);
    assert_ne!(output.status, 0);
    assert!(output.stdout.is_empty());
}

#[test]
fn batches_use_the_deployed_call_limit_and_count_paths_and_payloads() {
    for (limit, calls) in [(44, 4), (11, 11)] {
        let pool = Pool::with_call_limit(limit).unwrap();
        let output = step(&pool, StorageAccess::ReadWrite, "batch");
        assert_eq!(stdout(&output), json!(limit));
        assert_eq!(output.workspace_calls, Some(calls));
        assert_eq!(
            stdout(&step(&pool, StorageAccess::ReadOnly, "read-batch")),
            json!(BATCH)
        );
    }
}

#[test]
fn native_queue_reads_private_changes_and_reports_a_late_refusal() {
    let pool = Pool::new().unwrap();
    let read = || stdout(&step(&pool, StorageAccess::ReadOnly, "read-queue"));
    assert_eq!(
        stdout(&step(&pool, StorageAccess::ReadWrite, "queue")),
        json!(["new", null])
    );
    assert_eq!(read(), json!(["new", "later", null]));
    let failed = step(&pool, StorageAccess::ReadWrite, "conflict");
    assert_ne!(failed.status, 0);
    assert_eq!(failed.stderr, "changed: /dir/x");
    assert_eq!(read(), json!(["new", "later", null]));
}
