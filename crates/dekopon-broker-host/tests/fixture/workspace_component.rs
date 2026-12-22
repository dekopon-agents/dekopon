use serde_json::json;

pub const PROVIDER: &str = "ws-probe";
pub const CAPABILITY: &str = "ws-probe.put";
pub const WORD: &str = "put";
pub const PATH: &str = "out";
pub const SECOND_PATH: &str = "out-2";
pub const RUN_TEXT: &str = "new";
pub const MEMORY_BYTES: usize = 4 * 65_536;

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("\\{byte:02x}")).collect()
}

#[derive(Clone, Copy)]
pub enum Writes {
    Staged,
    Queue(&'static str),
}

pub fn wat(writes: Writes) -> String {
    let manifest = json!({
        "apiVersion": "dekopon.dev/provider/v1alpha1",
        "id": PROVIDER,
        "description": "Commits its input JSON to a workspace file",
        "commandWords": [WORD],
        "capabilities": [{
            "id": CAPABILITY,
            "description": "Stages, writes and commits one file",
            "effect": "local-write",
            "risk": "Low",
            "inputSchema": {"type": "object"}
        }]
    })
    .to_string();
    let proposal = json!({
        "outcome": "proposed",
        "capability": CAPABILITY,
        "input": {"text": RUN_TEXT}
    })
    .to_string();
    assert!(manifest.len() < 960 && proposal.len() < 512);
    let descriptor = hex(&[64_u32.to_le_bytes(), (manifest.len() as u32).to_le_bytes()].concat());
    let (import, lower, core_import, invoke, provide) = match writes {
        Writes::Staged => (
            STAGED_IMPORT,
            STAGED_LOWER,
            STAGED_CORE_IMPORT,
            STAGED_INVOKE,
            STAGED_PROVIDE,
        ),
        Writes::Queue(body) => (
            QUEUE_IMPORT,
            QUEUE_LOWER,
            QUEUE_CORE_IMPORT,
            body,
            QUEUE_PROVIDE,
        ),
    };
    format!(
        r#"(component
    (import "dekopon:storage/workspace@0.2.0" (instance $ws
        (type $ql (enum "file-bytes" "pool-bytes" "pool-files" "total-bytes" "free-disk"))
        (export "quota-limit" (type $quota-limit (eq $ql)))
        (type $qr (record (field "limit" $quota-limit) (field "used" u64) (field "cap" u64) (field "requested" u64)))
        (export "quota-refusal" (type $quota-refusal (eq $qr)))
        (type $f (variant (case "not-found") (case "already-exists") (case "invalid-path") (case "name-too-long") (case "not-a-directory") (case "is-a-directory") (case "not-empty") (case "permission-denied") (case "quota-exceeded" $quota-refusal) (case "closed") (case "io") (case "changed")))
        (export "failure" (type $failure (eq $f)))
        (type $se (record (field "path" string) (field "failure" $failure)))
        (export "storage-error" (type $storage-error (eq $se)))
        (type $sf (enum "empty" "current"))
        (export "stage-from" (type $stage-from (eq $sf)))
        (export "file" (type $file (sub resource)))
        (type $ex (variant (case "any") (case "absent") (case "unchanged" (borrow $file))))
        (export "expect" (type $expect (eq $ex)))
{import}
    ))
    (core module $libc
        (memory (export "memory") {memory_pages})
        (global $next (mut i32) (i32.const 65536))
        (func (export "realloc") (param i32 i32 i32 i32) (result i32)
            (local $at i32)
            global.get $next
            local.get 2 i32.const 1 i32.sub i32.add
            local.get 2 i32.const 1 i32.sub i32.const -1 i32.xor i32.and
            local.tee $at
            local.get 3 i32.add
            global.set $next
            local.get $at))
    (core instance $libc (instantiate $libc))
    (alias core export $libc "memory" (core memory $memory))
    (alias core export $libc "realloc" (core func $realloc))
{lower}
    (core module $guest
        (import "libc" "memory" (memory {memory_pages}))
{core_import}
        (data (i32.const 0) "{descriptor}")
        (data (i32.const 64) "{manifest}")
        (data (i32.const 1024) "{path}")
        (data (i32.const 1040) "{second_path}")
        (data (i32.const 1056) "out/x")
        (data (i32.const 3072) "{proposal}")
        (func $failed (param i32) (result i32)
            i32.const 16 i32.const 1 i32.store8
            i32.const 17 local.get 0 i32.store8
            i32.const 16)
        (func (export "describe") (result i32) i32.const 0)
        (func (export "run-command") (param i32 i32 i32) (result i32)
            i32.const 128 i32.const 3072 i32.store
            i32.const 132 i32.const {proposal_len} i32.store
            i32.const 128)
        (func (export "invoke") (param i32 i32 i32 i32) (result i32)
{invoke}
            i32.const 16 i32.const 0 i32.store8
            i32.const 16))
    (core instance $guest (instantiate $guest
        (with "libc" (instance $libc))
        (with "host" (instance {provide}))))
    (func (export "describe") (result string)
        (canon lift (core func $guest "describe") (memory $memory)))
    (func (export "run-command") (param "argv" (list string)) (param "stdin-piped" bool) (result string)
        (canon lift (core func $guest "run-command") (memory $memory) (realloc $realloc)))
    (func (export "invoke") (param "capability" string) (param "input-json" string) (result (result (error u8)))
        (canon lift (core func $guest "invoke") (memory $memory) (realloc $realloc)))
)"#,
        manifest = hex(manifest.as_bytes()),
        path = hex(PATH.as_bytes()),
        second_path = hex(SECOND_PATH.as_bytes()),
        invoke = invoke
            .replace("{path_len}", &PATH.len().to_string())
            .replace("{second_path_len}", &SECOND_PATH.len().to_string()),
        proposal = hex(proposal.as_bytes()),
        proposal_len = proposal.len(),
        memory_pages = MEMORY_BYTES / 65_536,
    )
}

const STAGED_IMPORT: &str = r#"        (export "staged-file" (type $staged-file (sub resource)))
        (export "[method]staged-file.write-at" (func (param "self" (borrow $staged-file)) (param "offset" u64) (param "bytes" (list u8)) (result (result (error $storage-error)))))
        (export "[method]staged-file.commit" (func (param "self" (borrow $staged-file)) (param "expect" $expect) (result (result (error $storage-error)))))
        (export "stage" (func (param "path" string) (param "start" $stage-from) (result (result (own $staged-file) (error $storage-error)))))"#;

const STAGED_LOWER: &str = r#"    (core func $stage (canon lower (func $ws "stage") (memory $memory) (realloc $realloc)))
    (core func $write (canon lower (func $ws "[method]staged-file.write-at") (memory $memory) (realloc $realloc)))
    (core func $commit (canon lower (func $ws "[method]staged-file.commit") (memory $memory) (realloc $realloc)))"#;

const STAGED_CORE_IMPORT: &str = r#"        (import "host" "stage" (func $stage (param i32 i32 i32 i32)))
        (import "host" "write" (func $write (param i32 i64 i32 i32 i32)))
        (import "host" "commit" (func $commit (param i32 i32 i32 i32)))"#;

const STAGED_INVOKE: &str = r#"            i32.const 1024 i32.const {path_len} i32.const 0 i32.const 2048 call $stage
            i32.const 2048 i32.load8_u if i32.const 3 call $failed return end
            i32.const 2056 i32.load i64.const 0 local.get 2 local.get 3 i32.const 2112 call $write
            i32.const 2112 i32.load8_u if i32.const 4 call $failed return end
            i32.const 2056 i32.load i32.const 0 i32.const 0 i32.const 2176 call $commit
            i32.const 2176 i32.load8_u if i32.const 5 call $failed return end
            ;; Leave a second resource uncommitted so the host must clean it up.
            i32.const 1024 i32.const {path_len} i32.const 0 i32.const 2240 call $stage
            i32.const 2240 i32.load8_u if i32.const 6 call $failed return end"#;

const STAGED_PROVIDE: &str = r#"(export "stage" (func $stage)) (export "write" (func $write)) (export "commit" (func $commit))"#;

pub const BATCH_INVOKE: &str = r#"            i32.const 2304 i32.const 1 i32.store8
            i32.const 2308 i32.const 1024 i32.store
            i32.const 2312 i32.const {path_len} i32.store
            i32.const 2316 local.get 2 i32.store
            i32.const 2320 local.get 3 i32.store
            i32.const 2332 i32.const 1 i32.store8
            i32.const 2336 i32.const 1040 i32.store
            i32.const 2340 i32.const {second_path_len} i32.store
            i32.const 2344 local.get 2 i32.store
            i32.const 2348 local.get 3 i32.store
            i32.const 2304 i32.const 2 i32.const 2112 call $queue
            i32.const 2112 i32.load8_u if i32.const 7 call $failed return end"#;

const QUEUE_IMPORT: &str = r#"        (type $qw (record (field "path" string) (field "bytes" (list u8)) (field "expect" $expect)))
        (export "queued-write" (type $queued-write (eq $qw)))
        (type $qr2 (record (field "path" string) (field "unchanged" (option (borrow $file)))))
        (export "queued-remove" (type $queued-remove (eq $qr2)))
        (type $o (variant (case "create-directory" string) (case "write" $queued-write) (case "remove" $queued-remove) (case "prune-directory" string)))
        (export "op" (type $op (eq $o)))
        (export "queue" (func (param "ops" (list $op)) (result (result (error $storage-error)))))
        (export "open" (func (param "path" string) (result (result (own $file) (error $storage-error)))))
        (export "[method]file.read-at" (func (param "self" (borrow $file)) (param "offset" u64) (param "max-bytes" u32) (result (result (list u8) (error $storage-error)))))"#;

const QUEUE_LOWER: &str = r#"    (core func $queue (canon lower (func $ws "queue") (memory $memory) (realloc $realloc)))
    (core func $open (canon lower (func $ws "open") (memory $memory) (realloc $realloc)))
    (core func $read (canon lower (func $ws "[method]file.read-at") (memory $memory) (realloc $realloc)))"#;

const QUEUE_CORE_IMPORT: &str = r#"        (import "host" "queue" (func $queue (param i32 i32 i32)))
        (import "host" "open" (func $open (param i32 i32 i32)))
        (import "host" "read" (func $read (param i32 i64 i32 i32)))"#;

const QUEUE_PROVIDE: &str =
    r#"(export "queue" (func $queue)) (export "open" (func $open)) (export "read" (func $read))"#;
