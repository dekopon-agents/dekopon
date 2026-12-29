use std::io::Write as _;

use serde_json::json;

pub const WORD: &str = "cost";
pub const CAPABILITIES: [&str; 5] = ["run", "small", "large", "fails", "times-out"];
pub const EXIT_BYTES: usize = 48;

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("\\{byte:02x}")).collect()
}

fn manifest(provider: &str) -> String {
    json!({
        "apiVersion": "dekopon.dev/provider/v1alpha1",
        "id": provider,
        "description": "Child script cost fixture",
        "commandWords": [WORD],
        "capabilities": CAPABILITIES.map(|name| json!({
            "id": format!("{provider}.{name}"),
            "description": name,
            "effect": "read-only",
            "risk": "Low",
            "inputSchema": {"type": "object"}
        }))
    })
    .to_string()
}

// `run` writes the `exit` record exactly as the canonical ABI laid it out in guest memory.
pub fn component(provider: &str) -> tempfile::NamedTempFile {
    let manifest = manifest(provider);
    let proposal = |name: &str, input: serde_json::Value| {
        json!({"outcome": "proposed", "capability": format!("{provider}.{name}"), "input": input})
            .to_string()
    };
    let mut data = format!(r#"(data (i32.const 4096) "{}")"#, hex(manifest.as_bytes()));
    let mut choose = String::new();
    for (index, (first, proposal)) in [
        ("s", proposal("small", json!({}))),
        ("l", proposal("large", json!({}))),
        ("f", proposal("fails", json!({}))),
        ("t", proposal("times-out", json!({}))),
        ("n", proposal("run", json!({"script": "cost small"}))),
    ]
    .into_iter()
    .enumerate()
    {
        let (descriptor, at) = (64 + index * 8, 1024 + index * 256);
        assert!(proposal.len() <= 256);
        let header = [
            u32::try_from(at).unwrap().to_le_bytes(),
            u32::try_from(proposal.len()).unwrap().to_le_bytes(),
        ]
        .concat();
        data.push_str(&format!(
            r#"(data (i32.const {descriptor}) "{}") (data (i32.const {at}) "{}")"#,
            hex(&header),
            hex(proposal.as_bytes())
        ));
        choose.push_str(&format!(
            "local.get $first i32.const {} i32.eq if i32.const {descriptor} return end\n",
            first.as_bytes()[0]
        ));
    }
    data.push_str(&format!(
        r#"(data (i32.const 0) "{}")"#,
        hex(&[
            4096_u32.to_le_bytes(),
            u32::try_from(manifest.len()).unwrap().to_le_bytes(),
        ]
        .concat())
    ));
    let is = |first: char| format!("local.get $first i32.const {} i32.eq", u32::from(first));
    let wat = format!(
        r#"(component
    (import "dekopon:stdio/streams@0.1.0" (instance $streams
        (export "reader" (type $reader (sub resource)))
        (export "writer" (type $writer (sub resource)))
        (type $write-error-enum (enum "closed"))
        (export "write-error" (type $write-error (eq $write-error-enum)))
        (export "[method]writer.write" (func (param "self" (borrow $writer)) (param "bytes" (list u8)) (result (result (error $write-error)))))
        (export "stdout" (func (result (own $writer))))
    ))
    (alias export $streams "reader" (type $reader))
    (import "dekopon:spawn/run@0.2.0" (instance $spawn
        (export "status" (type $status (sub resource)))
        (type $exit-record (record (field "status" u8) (field "stderr" string) (field "wall-micros" u64) (field "fuel" u64) (field "peak-memory-bytes" u64) (field "calls" u32)))
        (export "exit" (type $exit (eq $exit-record)))
        (alias outer 1 $reader (type $outer-reader))
        (export "reader" (type $child-reader (eq $outer-reader)))
        (type $stdin-variant (variant (case "none") (case "inherit") (case "reader" (own $child-reader))))
        (export "stdin" (type $stdin (eq $stdin-variant)))
        (type $child-record (record (field "stdout" (own $child-reader)) (field "status" (own $status))))
        (export "child" (type $child (eq $child-record)))
        (type $error-enum (enum "busy"))
        (export "spawn-error" (type $spawn-error (eq $error-enum)))
        (export "[static]status.wait" (func (param "this" (own $status)) (result $exit)))
        (export "run" (func (param "script" string) (param "stdin" $stdin) (result (result $child (error $spawn-error)))))
    ))
    (core module $mem
        (memory (export "memory") 2)
        (global $bump (mut i32) (i32.const 65536))
        (func (export "realloc") (param i32 i32 i32 i32) (result i32) (local $at i32)
            global.get $bump i32.const 7 i32.add i32.const -8 i32.and local.tee $at
            local.get 3 i32.add global.set $bump
            local.get $at))
    (core instance $mem (instantiate $mem))
    (alias core export $mem "memory" (core memory $memory))
    (alias core export $mem "realloc" (core func $realloc))
    (core func $run (canon lower (func $spawn "run") (memory $memory) (realloc $realloc)))
    (core func $wait (canon lower (func $spawn "[static]status.wait") (memory $memory) (realloc $realloc)))
    (core func $write (canon lower (func $streams "[method]writer.write") (memory $memory)))
    (core func $stdout (canon lower (func $streams "stdout")))
    (core module $guest
        (import "memory" "memory" (memory 2))
        (import "host" "run" (func $run (param i32 i32 i32 i32 i32)))
        (import "host" "wait" (func $wait (param i32 i32)))
        (import "host" "write" (func $write (param i32 i32 i32 i32)))
        (import "host" "stdout" (func $stdout (result i32)))
        {data}
        (func $burn (param $turns i32)
            (loop $again
                local.get $turns i32.const 1 i32.sub local.tee $turns br_if $again))
        (func (export "describe") (result i32) i32.const 0)
        (func (export "run-command") (param i32 i32 i32) (result i32) (local $first i32)
            local.get 0 i32.load i32.load8_u local.set $first
            {choose}
            i32.const 64)
        (func (export "invoke") (param i32 i32 i32 i32) (result i32) (local $first i32) (local $out i32)
            local.get 0 i32.load8_u offset={name_at} local.set $first
            {small} if i32.const 100 call $burn i32.const 16 return end
            {large} if
                i32.const 3 memory.grow drop
                i32.const 2000 call $burn
                i32.const 16 return
            end
            {fails} if
                i32.const 1 memory.grow drop
                i32.const 500 call $burn
                i32.const 16 i32.const 1 i32.store8
                i32.const 17 i32.const 9 i32.store8
                i32.const 16 return
            end
            {times_out} if
                i32.const 2 memory.grow drop
                (loop $spin br $spin)
            end
            i32.const 8 memory.grow drop
            i32.const 50000 call $burn
            local.get 2 i32.const {script_at} i32.add
            local.get 3 i32.const {script_around} i32.sub
            i32.const 0 i32.const 0 i32.const 2560 call $run
            i32.const 2560 i32.load8_u if unreachable end
            i32.const 2568 i32.load i32.const 2576 call $wait
            call $stdout local.tee $out i32.const 2576 i32.const {EXIT_BYTES} i32.const 2640 call $write
            local.get $out i32.const 2580 i32.load i32.const 2584 i32.load i32.const 2640 call $write
            i32.const 16))
    (core instance $guest (instantiate $guest
        (with "memory" (instance $mem))
        (with "host" (instance (export "run" (func $run)) (export "wait" (func $wait))
            (export "write" (func $write)) (export "stdout" (func $stdout))))))
    (func (export "describe") (result string)
        (canon lift (core func $guest "describe") (memory $memory)))
    (func (export "run-command") (param "argv" (list string)) (param "stdin-piped" bool) (result string)
        (canon lift (core func $guest "run-command") (memory $memory) (realloc $realloc)))
    (func (export "invoke") (param "capability" string) (param "input-json" string) (result (result (error u8)))
        (canon lift (core func $guest "invoke") (memory $memory) (realloc $realloc)))
)"#,
        name_at = provider.len() + 1,
        small = is('s'),
        large = is('l'),
        fails = is('f'),
        times_out = is('t'),
        script_at = r#"{"script":""#.len(),
        script_around = r#"{"script":""}"#.len(),
    );
    let mut file = tempfile::NamedTempFile::new().expect("temporary component");
    file.write_all(&wat::parse_str(wat).expect("valid inline component"))
        .expect("write inline component");
    file
}
