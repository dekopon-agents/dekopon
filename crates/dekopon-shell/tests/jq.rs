#![allow(clippy::disallowed_types, reason = "tests and examples use raw locks")]
#![allow(
    clippy::disallowed_methods,
    clippy::unwrap_used,
    reason = "tests spawn, join and build runtimes freely; production sites carry their own expectation"
)]
use parking_lot::Mutex;
use std::{
    sync::mpsc,
    time::{Duration, Instant},
};

use dekopon_process::Limits;
use dekopon_shell::{CapabilityCallResult, CapabilityInvoker, Interpreter};
use serde_json::{Value, json};

const JQ_TEST: dekopon_process::ThreadName = dekopon_process::ThreadName::new("jq-test");

fn shell_threads() -> dekopon_process::ShellThreads {
    let _already_set =
        dekopon_shell::set_worker_executable(env!("CARGO_BIN_EXE_dekopon-script-process").into());
    dekopon_test_support::shell_threads()
}

struct Invoker;
impl CapabilityInvoker for Invoker {
    fn granted(&self) -> Vec<String> {
        Vec::new()
    }
    fn invoke(
        &self,
        _: dekopon_shell::CommandProposal,
        _streams: dekopon_shell::Streams,
        _tree: &dekopon_process::TreeContext,
    ) -> CapabilityCallResult {
        CapabilityCallResult::NotFound
    }
}

fn filter(source: &str, input: Value) -> dekopon_shell::ScriptOutcome {
    Interpreter::new(Limits::default(), shell_threads())
        .run(&format!("echo '{}' | jq '{}'", input, source), &Invoker)
}

fn assert_filter(source: &str, input: Value, expected: Value) {
    let outcome = filter(source, input);
    assert_eq!(outcome.exit_code.get(), 0, "{source}: {outcome:?}");
    assert_eq!(
        serde_json::from_str::<Value>(&outcome.output).unwrap(),
        expected,
        "{source}"
    );
}

#[test]
fn numbers_and_standard_filters_keep_their_json_values() {
    for (source, input, expected) in [
        (".a", json!({"a": 1}), json!(1)),
        ("map(. * 2)", json!([1, 2, 3]), json!([2, 4, 6])),
        ("3 / 2", json!(null), json!(1.5)),
        ("1e3", json!(null), json!(1000.0)),
        (
            "10000000000000000000 + 1",
            json!(null),
            json!(10_000_000_000_000_000_001_u64),
        ),
        (
            "to_entries | map(.key) | sort",
            json!({"b":2,"a":1}),
            json!(["a", "b"]),
        ),
        (".[0]", json!([1, 2, 3]), json!(1)),
    ] {
        assert_filter(source, input, expected);
    }
}

#[test]
fn flatten_preserves_empty_batches_and_stops_at_the_requested_depth() {
    assert_filter(
        "[.[] | flatten(1)]",
        json!([[], [["red"], ["blue"]]]),
        json!([[], ["red", "blue"]]),
    );
    assert_filter("flatten(1)", json!([[[1]], [], null]), json!([[1], null]));
    assert_filter("flatten(2)", json!([[[]], []]), json!([]));
}

#[test]
fn map_values_keeps_only_the_first_result_per_array_entry() {
    let batches = json!([["red", "blue"], [], ["green"]]);
    assert_filter("map_values(.[]?)", batches.clone(), json!(["red", "green"]));
    assert_filter("map(.[]?)", batches, json!(["red", "blue", "green"]));
    assert_filter(
        r#"map_values(., error("unused"))"#,
        json!([null, false]),
        json!([null, false]),
    );
}

#[test]
fn iterator_updates_drop_empty_results_and_keep_the_first_alias_even_when_null() {
    let rows = json!([{"aliases":["a","b"]},{"aliases":[]},{"aliases":[null,"c"]}]);
    for source in [".[] |= .aliases[]", ".[]? |= .aliases[]"] {
        assert_filter(source, rows.clone(), json!(["a", null]));
    }
    for source in [".rows[] |= .aliases[]", ".rows[]? |= .aliases[]"] {
        assert_filter(source, json!({"rows": rows}), json!({"rows": ["a", null]}));
    }
}

#[test]
fn iterator_updates_stop_after_the_first_result_per_item() {
    for source in [
        ".[] |= (., .+10)",
        r#".[] |= (., error("unused"))"#,
        "def first(f): 42; .[] |= (., .+10)",
    ] {
        assert_filter(source, json!([1, 2, 3]), json!([1, 2, 3]));
    }
}

#[test]
fn flattened_batches_yield_one_value_each_in_order_like_jq_1_7() {
    assert_filter(
        "[.[] | flatten(1)] | map_values(.[]?)",
        json!([[], [["red"], ["blue"]], [["green"]]]),
        json!(["red", "green"]),
    );
}

#[test]
fn assignments_build_missing_objects_like_jq_1_7() {
    for input in [json!({}), json!(null), json!({"a": null})] {
        for source in [
            ".a.b = 1",
            ".a.b? = 1",
            ".a.b |= (. + 1)",
            ".a.b += 1",
            ".a.b //= 1",
            r#"setpath(["a","b"];1)"#,
        ] {
            assert_filter(source, input.clone(), json!({"a":{"b":1}}));
        }
    }
    for input in [json!({}), json!(null)] {
        assert_filter(".count += 1", input, json!({"count":1}));
    }
    let outcome =
        Interpreter::new(Limits::default(), shell_threads()).run("jq -n '.count += 1'", &Invoker);
    assert_eq!(outcome.exit_code.get(), 0, "{outcome:?}");
    assert_eq!(outcome.output, r#"{"count":1}"#);
}

#[test]
fn assignments_grow_arrays_and_read_the_original_input() {
    for source in [
        r#".list[0].name = "x""#,
        r#"setpath(["list",0,"name"];"x")"#,
    ] {
        assert_filter(source, json!({}), json!({"list":[{"name":"x"}]}));
    }
    assert_filter(
        ".list[3] = .n",
        json!({"list":[{"k":1}],"n":3}),
        json!({"list":[{"k":1},null,null,3],"n":3}),
    );
    assert_filter(".[2].a += 1", json!(null), json!([null,null,{"a":1}]));
    assert_filter(
        ".list[.n/2] = .n",
        json!({"n":4}),
        json!({"n":4,"list":[null,null,4]}),
    );
    assert_filter(
        r#"setpath(["a",2.0];1)"#,
        json!({}),
        json!({"a":[null,null,1]}),
    );
    assert_filter(".[2/2] += 1", json!([1, 2]), json!([1, 3]));
    assert_filter(".[1] |= . + 1", json!([2]), json!([2, 1]));
    assert_filter(".[-1] += 1", json!([2]), json!([3]));
    assert_filter(".[0,0] += 1", json!(null), json!([2]));
    assert_filter(".a[0].b |= (1,2)", json!({}), json!({"a":[{"b":1}]}));
    assert_filter(r#".["0"].x = 1"#, json!({}), json!({"0":{"x":1}}));
    assert_filter(".a.b? = 1", json!({"a":3}), json!({"a":3}));
}

#[test]
fn assignments_accumulate_computed_keys_and_append_at_length() {
    let items = json!(["a", "b", "a"]);
    assert_filter(
        "reduce .[] as $k ({}; .counts[$k] += 1)",
        items.clone(),
        json!({"counts":{"a":2,"b":1}}),
    );
    assert_filter(
        "reduce .[] as $k ([]; .[length] = $k)",
        items.clone(),
        items,
    );
    assert_filter(
        "to_entries | map(.value += 1) | from_entries",
        json!({"a":1,"b":2}),
        json!({"a":2,"b":3}),
    );
}

#[test]
fn assignments_store_null_but_empty_updates_leave_missing_paths_alone() {
    assert_filter(".a.b = null", json!({}), json!({"a":{"b":null}}));
    assert_filter(".a.b |= null", json!({}), json!({"a":{"b":null}}));
    assert_filter(".[2] |= null", json!([]), json!([null, null, null]));
    assert_filter("[.a.b = empty]", json!({}), json!([]));
    assert_filter(r#"getpath(["a","b"]) |= empty"#, json!({}), json!({}));
    for input in [json!({}), json!(null), json!({"a":null}), json!({"a":[]})] {
        for source in [".a[2].b |= empty", "del(.a[2].b)"] {
            assert_filter(source, input.clone(), input.clone());
        }
    }
    for source in [
        ".a.b |= empty",
        "del(.a.b)",
        "(.a | .b) |= empty",
        "del(.a | .b)",
    ] {
        assert_filter(source, json!({}), json!({}));
        assert_filter(source, json!({"a":{"b":1}}), json!({"a":{}}));
    }
}

#[test]
fn assignments_only_build_paths_selected_by_the_whole_filter() {
    assert_filter(
        "(.[].a.b | select(. != null)) += 1",
        json!([{},{"a":{"b":1}}]),
        json!([{},{"a":{"b":2}}]),
    );
    assert_filter("(.[2] | select(.)) = 1", json!([]), json!([]));
    assert_filter(".a[]? = 1", json!({}), json!({}));
    assert_filter(r#"del(.a | getpath(["b"]))"#, json!({}), json!({}));
    assert_filter("del(.[])", json!([1, 2, 3]), json!([]));
    assert_filter(
        "def leaf: .a | .b | select(. == null); leaf = null",
        json!({}),
        json!({"a":{"b":null}}),
    );
}

#[test]
fn assignments_before_the_start_only_fail_when_storing_a_value() {
    for source in ["del(.[-1]?)", ".[-1] |= empty", ".[-1]? |= empty"] {
        assert_filter(source, json!([]), json!([]));
    }
    assert_filter("del(.[-2])", json!([1]), json!([1]));
    assert_filter(".[-1]? += 1", json!([1]), json!([2]));
    for (source, reason) in [
        (".[-1]? = 2", "index -1 out of bounds"),
        (r#".[-1] |= error("failed")"#, "failed"),
    ] {
        let outcome = filter(source, json!([]));
        assert_eq!(outcome.exit_code.get(), 1, "{source}: {outcome:?}");
        assert_eq!(outcome.output, format!("jq: {}", json!(reason)));
    }
}

#[test]
fn assignments_validate_computed_keys_before_updating_null() {
    assert_filter(
        "map(.counts[.k]? += 1)",
        json!([{},{"k":"a"}]),
        json!([{},{"k":"a","counts":{"a":1}}]),
    );
    assert_filter(r#".a[true]? |= error("failed")"#, json!({}), json!({}));
    assert_filter("has(null)", json!(null), json!(false));
    for source in ["del(.a[.key])", r#".a[.key] |= error("failed")"#] {
        let outcome = filter(source, json!({}));
        assert_eq!(outcome.exit_code.get(), 1, "{source}: {outcome:?}");
        assert_eq!(outcome.output, r#"jq: "Cannot index null with null""#);
    }
}

#[test]
fn assignments_build_large_tallies_within_the_script_limits() {
    assert_filter(
        "reduce range(35000) as $i ({}; .counts[$i|tostring] += 1) | .counts | length",
        json!(null),
        json!(35000),
    );
}

#[test]
fn assignments_preserve_index_and_arithmetic_errors() {
    for (source, input, reason) in [
        (".a.b = 1", json!({"a":3}), r#"cannot index 3 with "b""#),
        (
            ".a[0] = 1",
            json!({"a":{"0":2}}),
            r#""Cannot index object with number""#,
        ),
        (
            r#".a["x",0] = 1"#,
            json!({}),
            r#""Cannot index object with number""#,
        ),
        (".[-1] = 1", json!(null), r#""index -1 out of bounds""#),
        (r#".a.b |= error("failed")"#, json!({}), r#""failed""#),
    ] {
        let outcome = filter(source, input);
        assert_eq!(outcome.exit_code.get(), 1, "{source}: {outcome:?}");
        assert_eq!(outcome.output, format!("jq: {reason}"), "{source}");
    }
    for (op, expected) in [("-", 4), ("*", 12), ("/", 3), ("%", 0)] {
        let source = format!(".a.b {op}= 2");
        let outcome = filter(&source, json!({}));
        assert_eq!(outcome.exit_code.get(), 1, "{source}: {outcome:?}");
        assert_eq!(outcome.output, format!("jq: cannot calculate null {op} 2"));
        assert_filter(&source, json!({"a":{"b":6}}), json!({"a":{"b":expected}}));
    }
}

#[test]
fn empty_updates_keep_later_writes_on_the_selected_rows() {
    assert_filter(
        "(.[] | select(.id < 3)) |= if .id == 1 then empty else .counts.x += 1 end",
        json!([{"id":1},{"id":2},{"id":3}]),
        json!([{"id":2,"counts":{"x":1}},{"id":3}]),
    );
    assert_filter(
        ".a[]? |= tonumber?",
        json!({"a":["bad","2"]}),
        json!({"a":[2]}),
    );
    assert_filter(
        "(.[] | select(. <= 2)) |= if . == 1 then empty else null end",
        json!([1, 2, 3, 4]),
        json!([null, 3, 4]),
    );
}

#[test]
fn empty_updates_remove_each_selected_slot_once_in_each_array() {
    assert_filter(
        "(.[-1][0],.[1][-2],.[0][0]) |= empty",
        json!([[1, 2], [3, 4]]),
        json!([[2], [4]]),
    );
    for source in [
        "(.[] | select(. <= 2)) |= empty",
        "del(.[] | select(. <= 2))",
        "def rows: .[] | select(. <= 2); del(rows)",
    ] {
        assert_filter(source, json!([1, 2, 3, 4]), json!([3, 4]));
    }
    for source in ["del(.a | .[])", "del(.a[]?)"] {
        assert_filter(source, json!({"a":[1,2,3]}), json!({"a":[]}));
    }
    assert_filter(
        "del(.. | select(. == null))",
        json!({"a":[1,null,null,2]}),
        json!({"a":[1,2]}),
    );
    for source in [
        "(.a[].b[] | select(. < 3)) |= empty",
        "del(.a[].b[] | select(. < 3))",
    ] {
        assert_filter(
            source,
            json!({"a":[{"b":[1,2,3]},{"b":[2,1,4]}]}),
            json!({"a":[{"b":[3]},{"b":[4]}]}),
        );
    }
}

#[test]
fn empty_updates_keep_selected_parents_readable_until_descendants_finish() {
    assert_filter(
        "(.. | objects | select(.id)) |= if .id == 1 then empty else .counts.x += 1 end",
        json!({"old":{"id":1,"child":{"id":2}},"keep":{"id":3}}),
        json!({"keep":{"id":3,"counts":{"x":1}}}),
    );
    assert_filter(
        "(.. | objects | select(.id)) |= if .id == 1 then empty else .id *= 2 end",
        json!([{"id":1,"child":{"id":2}},{"id":3}]),
        json!([{"id":6}]),
    );
    assert_filter(
        "(., .id) |= if type == \"object\" then empty else . * 2 end",
        json!({"id":1}),
        json!(null),
    );
}

#[test]
fn repeated_paths_read_the_last_stored_value_even_after_empty() {
    assert_filter(
        r#".[0,0,0] |= if . == 1 then 2 elif . == 2 then empty else error("lost value") end"#,
        json!([1, 3]),
        json!([3]),
    );
}

#[test]
fn empty_updates_resolve_slice_indices_before_removing_rows() {
    assert_filter(
        "(.items[-3:][] | select(.done)) |= empty",
        json!({"items":[{"id":1},{"id":2,"done":true},{"id":3,"done":true},{"id":4}]}),
        json!({"items":[{"id":1},{"id":4}]}),
    );
    assert_filter(
        ".a[-2:][]? |= tonumber?",
        json!({"a":["1","2","bad","x"]}),
        json!({"a":["1","2"]}),
    );
    assert_filter(
        "(.[-3:][0:2][], .[2]) |= empty",
        json!([1, 2, 3, 4]),
        json!([1, 4]),
    );
}

#[test]
fn removing_a_whole_slice_keeps_updates_on_the_original_rows_like_jq_1_7() {
    for (source, expected) in [
        ("(.[2],.[:1]) |= empty", json!([2, 4])),
        ("(.[:1],.[2]) |= empty", json!([2, 4])),
        ("(.[:0],.[2]) |= empty", json!([1, 2, 4])),
        ("(.[-3:-1],.[3]) |= empty", json!([1])),
        (
            r#"(.[:1],.[2]) |= if type == "array" then empty else . * 10 end"#,
            json!([2, 30, 4]),
        ),
        (
            r#"(.[:1],.[2]) |= if type == "array" then empty else null end"#,
            json!([2, null, 4]),
        ),
        (
            r#"try ((.[:1],.[2],.[1]) |= if type == "array" then empty else error(tostring) end) catch ."#,
            json!("3"),
        ),
    ] {
        assert_filter(source, json!([1, 2, 3, 4]), expected);
    }
    assert_filter(
        "(.[:1],(.[]|select(.==4))) |= empty",
        json!([1, 2, 3, 4, 5]),
        json!([2, 3, 5]),
    );
    assert_filter(
        "(.rows[:1],.rows[2]) |= empty",
        json!({"rows":[1,2,3,4]}),
        json!({"rows":[2,4]}),
    );
}

#[test]
fn overlapping_slices_remove_each_underlying_slot_once() {
    assert_filter(
        "(.[0:2][], .[1:3][]) |= empty",
        json!([1, 2, 3, 4]),
        json!([4]),
    );
}

#[test]
fn file_updates_evaluate_selected_rows_in_order_before_removing_slots() {
    let outcome = Interpreter::new(Limits::default(), shell_threads()).run(
        r#"echo '[1,2,3,4]' > rows
jq 'try (.[0,2,3,1] |= if . == 1 then empty else error(tostring) end) catch .' rows"#,
        &Invoker,
    );
    assert_eq!(outcome.exit_code.get(), 0, "{outcome:?}");
    assert_eq!(
        serde_json::from_str::<Value>(&outcome.output).unwrap(),
        json!("3"),
    );
}

#[test]
fn deletions_use_each_calls_original_positions_like_jq_1_7() {
    let document = |a: Value| json!({"a":a,"ok":false,"o":{},"empty":[]});
    let nested = document(json!([1,null,{"b":"hi"}]));
    let last = document(json!([{"b":"hi"}]));
    let letters = json!(["a", "b", "c"]);
    for (source, input, expected) in [
        ("del(.a[0],.a[1])", &nested, last.clone()),
        (r#"delpaths([["a",0],["a",1]])"#, &nested, last.clone()),
        (r#"delpaths([["a",1],["a",0]])"#, &nested, last),
        ("del(.a[1,2])", &nested, document(json!([1]))),
        (
            "del(.a[] | select(.==null))",
            &nested,
            document(json!([1,{"b":"hi"}])),
        ),
        ("del(.[0,1])", &letters, json!(["c"])),
        ("delpaths([[1],[0]])", &letters, json!(["c"])),
        ("del(.[1,1])", &letters, json!(["a", "c"])),
        ("del(.[0]) | del(.[1])", &letters, json!(["b"])),
        ("del(.[-1,2,0])", &letters, json!(["b"])),
        ("del(.[0,1,3]?)", &letters, json!(["c"])),
        ("delpaths([])", &letters, letters.clone()),
        (
            "delpaths([[-1,-1],[1,0],[0]])",
            &json!([[0, 1, 2], [3, 4, 5]]),
            json!([[4]]),
        ),
    ] {
        assert_filter(source, input.clone(), expected);
    }
}

#[test]
fn deletions_keep_unfinished_rows_when_the_oldest_is_done() {
    let queue = json!([
        {"id":1,"done":true},
        {"id":2,"done":false},
        {"id":3,"done":true},
        {"id":4,"done":false}
    ]);
    for source in [
        "del(.[:1],(.[]|select(.done)))",
        "del((.[]|select(.done)),.[:1])",
        "(.[:1],(.[]|select(.done))) |= empty",
    ] {
        assert_filter(
            source,
            queue.clone(),
            json!([{"id":2,"done":false},{"id":4,"done":false}]),
        );
    }
}

#[test]
fn deletions_remove_overlapping_positions_once_per_call_like_jq_1_7() {
    for (source, expected) in [
        ("del(.[:2],.[1])", json!([3, 4, 5])),
        (r#"delpaths([[{"start":0,"end":2}],[1]])"#, json!([3, 4, 5])),
        ("del(.[0:3],.[2:4])", json!([5])),
        ("del(.[0:2],.[2:4])", json!([5])),
        ("del(.[:2]) | del(.[1])", json!([3, 5])),
    ] {
        assert_filter(source, json!([1, 2, 3, 4, 5]), expected);
    }
    assert_filter(
        r#"delpaths([["rows",{"start":0,"end":2}],["rows",1],["missing",{"start":0,"end":2}]])"#,
        json!({"rows":[1,2,3,4,5]}),
        json!({"rows":[3,4,5]}),
    );
}

#[test]
fn deletions_resolve_disjoint_slices_and_indices_together() {
    for (source, expected) in [
        ("del(.[2],.[:1])", json!([2, 4, 5])),
        (r#"delpaths([[2],[{"start":0,"end":1}]])"#, json!([2, 4, 5])),
        ("del(.[:1],.[-1])", json!([2, 3, 4])),
        ("del(.[-1],.[:1])", json!([2, 3, 4])),
        ("del(.[:2],.[-1])", json!([3, 4])),
        ("del(.[3],.[0:2])", json!([3, 5])),
        ("del(.[:-2],.[-1:])", json!([4])),
        ("del(.[:0],.[-1])", json!([1, 2, 3, 4])),
        ("del(.[-99:2],.[4])", json!([3, 4])),
        ("del(.[1:3][0],.[-1])", json!([1, 3, 4])),
        ("del(.[1:][-2:],.[0])", json!([2, 3])),
    ] {
        assert_filter(source, json!([1, 2, 3, 4, 5]), expected);
    }
}

#[test]
fn missing_and_null_slices_read_as_null_and_delete_nothing_like_jq_1_7() {
    for input in [json!({"rows":[1,2]}), json!({"rows":[1,2],"missing":null})] {
        assert_filter(".missing[:1]", input.clone(), Value::Null);
        assert_filter("del(.missing[:1])", input.clone(), input);
    }
    assert_filter(
        "def null: 5; [.rows[:.n],.missing[.n:],.missing[0:1]?,path(.missing[:.n]),.missing[]?]",
        json!({"rows":[1,2],"n":1}),
        json!([[1],null,null,["missing",{"start":null,"end":1}]]),
    );
    assert_filter(
        "[.[] | .a[:1]?]",
        json!([{},{"a":null},{"a":[1,2]},{"a":"éé"},{"a":42}]),
        json!([null, null, [1], "é"]),
    );
}

#[test]
fn deleting_an_optional_slice_preserves_other_selections_like_jq_1_7() {
    for source in [
        "del(.rows[0],.missing[:1])",
        "del(.missing[:1],.rows[0])",
        "(.rows[0],.missing[:1]) |= empty",
        "(.missing[:1],.rows[0]) |= empty",
        r#"delpaths([["rows",0],["missing",{"start":null,"end":1}]])"#,
        r#"delpaths([["missing",{"start":null,"end":1}],["rows",0]])"#,
    ] {
        assert_filter(source, json!({"rows":[1,2]}), json!({"rows":[2]}));
        assert_filter(
            source,
            json!({"rows":[1,2],"missing":null}),
            json!({"rows":[2],"missing":null}),
        );
        assert_filter(
            source,
            json!({"rows":[1,2],"missing":[3,4]}),
            json!({"rows":[2],"missing":[4]}),
        );
        let failed = filter(source, json!({"rows":[1,2],"missing":5}));
        assert_ne!(failed.exit_code.get(), 0, "{source}: {failed:?}");
        assert!(failed.output.starts_with("jq: "), "{source}: {failed:?}");
        assert_eq!(failed.output.lines().count(), 1, "{source}: {failed:?}");
    }
}

#[test]
fn empty_updates_keep_null_slices_in_both_selector_orders() {
    for source in [
        "(.rows[0],.missing[:1]?) |= empty",
        "(.missing[:1]?,.rows[0]) |= empty",
    ] {
        assert_filter(
            source,
            json!({"rows":[1,2],"missing":null}),
            json!({"rows":[2],"missing":null}),
        );
    }
    assert_filter(
        r#"try ((.rows[0],.missing[:1]?) |= if . == null then error("null slice") else empty end) catch ."#,
        json!({"rows":[1,2],"missing":null}),
        json!("null slice"),
    );
}

#[test]
fn empty_updates_keep_null_slices_across_records() {
    for source in [
        "(.[] | .t[:1]?) |= empty",
        "(.[] | .t[:1]) |= empty",
        "def trim: .t[:1]?; (.[] | trim) |= empty",
        r#"(.[] | if has("t") then .t[:1]? else empty end) |= empty"#,
    ] {
        assert_filter(
            source,
            json!([{"t":[1,2]},{"t":null},{}]),
            json!([{"t":[2]},{"t":null},{}]),
        );
    }
}

#[test]
fn deletions_skip_optional_lookups_through_null() {
    assert_filter(
        "del(.[][0]?)",
        json!([null, [1, 2, 3]]),
        json!([null, [2, 3]]),
    );
    assert_filter(
        "del(.a[] | .b?)",
        json!({"a":[1,null,{"b":"hi"}],"ok":false,"o":{},"empty":[]}),
        json!({"a":[1,null,{}],"ok":false,"o":{},"empty":[]}),
    );
}

#[test]
fn from_entries_matches_jq_1_7_for_named_rows_and_value_precedence() {
    let check = |source: &str, input: Value, expected: Value| {
        let outcome = filter(source, input);
        assert_eq!(outcome.exit_code.get(), 0, "{source}: {outcome:?}");
        assert_eq!(
            serde_json::from_str::<Value>(&outcome.output).unwrap(),
            expected,
            "{source}"
        );
    };
    let object = json!({"a":1,"b":false,"c":null});
    for (source, expected) in [
        (
            "to_entries | map({Name:.key,Value:.value}) | from_entries | length",
            json!(3),
        ),
        (
            "to_entries | map({name:.key,value:.value}) | from_entries | keys",
            json!(["a", "b", "c"]),
        ),
        (
            "to_entries | map({key:.key,Value:.value}) | from_entries",
            object.clone(),
        ),
        ("with_entries({Name:.key,Value:.value})", object.clone()),
        ("to_entries | from_entries", object.clone()),
    ] {
        check(source, object.clone(), expected);
    }
    for (input, expected) in [
        (
            json!([
                {"Key":"x","Value":1},
                {"name":"y","value":false,"Value":9},
                {"Name":"z","value":null,"Value":4}
            ]),
            json!({"x":1,"y":false,"z":null}),
        ),
        (
            json!([{"key":"a","Name":"b","value":1},{"Key":"a","Value":2}]),
            json!({"a":2}),
        ),
        (
            json!([
                {"key":"w","Key":"x","value":0},
                {"key":false,"Key":"x","name":"y","Value":1},
                {"key":null,"Key":false,"name":"y","Name":"z"}
            ]),
            json!({"w":0,"x":1,"y":null}),
        ),
        (json!([]), json!({})),
    ] {
        check("from_entries", input, expected);
    }
}

#[test]
fn from_entries_rejects_invalid_keys_before_length_and_allows_catch() {
    for (input, kind) in [
        (json!([{"value":7}]), "null"),
        (json!([{"key":3,"value":7}]), "number"),
        (
            json!([{"key":"ok"},{"key":true,"Name":"ignored"}]),
            "boolean",
        ),
    ] {
        let failed = filter("from_entries | length", input.clone());
        assert_eq!(failed.exit_code.get(), 1, "{failed:?}");
        assert!(
            failed.output.starts_with(&format!("jq: \"{kind} (")),
            "{failed:?}"
        );
        assert_eq!(failed.output.lines().count(), 1, "{failed:?}");

        let caught = filter(r#"try from_entries catch "bad key""#, input);
        assert_eq!(caught.exit_code.get(), 0, "{caught:?}");
        assert_eq!(caught.output, r#""bad key""#);
    }
}

#[test]
fn an_object_index_error_reaches_the_shell_through_command_substitution() {
    let outcome = Interpreter::new(Limits::default(), shell_threads()).run(
        r#"page='{"message":"Bad credentials"}'
if n=$(echo "$page" | jq -r '.[0].number // "none"'); then echo "newest: $n"; else echo 'unexpected answer'; fi"#,
        &Invoker,
    );
    assert_eq!(outcome.exit_code.get(), 0, "{outcome:?}");
    assert_eq!(
        outcome.output,
        "jq: \"Cannot index object with number\"\nunexpected answer"
    );
}

#[test]
fn non_string_object_indices_fail_with_the_key_type() {
    for (source, kind) in [
        (".[0]", "number"),
        (".[-1]", "number"),
        ("first", "number"),
        ("last", "number"),
        ("nth(1)", "number"),
        ("getpath([0])", "number"),
        ("has(0)", "number"),
        ("del(.[0])", "number"),
        ("delpaths([[-2]])", "number"),
        ("path(.[0])", "number"),
        ("module {}; .[0]", "number"),
        ("0 as $i | .[$i]", "number"),
        ("def at(i): .[i]; at(0)", "number"),
        ("[.] | .[][0]", "number"),
        (". as [$x] | $x", "number"),
        ("reduce . as {(.a):$x} (0; .+$x)", "number"),
        (".[null]", "null"),
        (".[true]", "boolean"),
        (".[[]]", "array"),
        (".[{}]", "object"),
    ] {
        let outcome = filter(source, json!({"a": 1}));
        assert_eq!(outcome.exit_code.get(), 1, "{source}: {outcome:?}");
        assert_eq!(
            outcome.output,
            format!("jq: \"Cannot index object with {kind}\""),
            "{source}"
        );
    }
}

#[test]
fn object_index_errors_and_valid_lookups_match_jq_1_7() {
    for (source, expected) in [
        ("[.[0]?]", json!([])),
        (r#"try .[0] catch "caught""#, json!("caught")),
        (r#"try .[error("key")]? catch ."#, json!("key")),
        (r#"[.["a",0,"b"]?]"#, json!([1, null])),
        ("del(.[0]?)", json!({"a": 1})),
        (r#"[null | .[0], .["a"], first]"#, json!([null, null, null])),
        ("[[] | .[0], first, last]", json!([null, null, null])),
        (r#"[{"0":"z"} | .["0"], .missing]"#, json!(["z", null])),
        (
            r#"[has("a"), has("b"), ([1] | has(0))]"#,
            json!([true, false, true]),
        ),
        (r#"{k:"a", row:{a:1}} | .row[.k]"#, json!(1)),
        ("[[[1,2],[3,4]] | .[][0,1]]", json!([1, 3, 2, 4])),
    ] {
        let outcome = filter(source, json!({"a": 1}));
        assert_eq!(outcome.exit_code.get(), 0, "{source}: {outcome:?}");
        assert_eq!(
            serde_json::from_str::<Value>(&outcome.output).unwrap(),
            expected,
            "{source}"
        );
    }
}

#[test]
fn a_computed_whole_number_prints_without_a_fraction_and_a_written_one_as_written() {
    for (input, arguments, expected) in [
        ("10", "'./5'", "2"),
        ("[2,4]", "add/length", "3"),
        ("[4]", "'map(-./2)'", "[-2]"),
        (r#"{"a":4}"#, "'{b:(.a/2)}'", r#"{"b":2}"#),
        (r#"{"a":4}"#, r#"-r '"n=\(.a/2)"'"#, "n=2"),
        (r#"{"a":4}"#, r#"-r '"\("\(.a/2)")é\(.a/8)"'"#, "2é0.5"),
        (r#"{"a2":7}"#, r#"'."a\(4/2)"'"#, "7"),
        (
            "[4]",
            "-r '.[0]/2 | tostring, tojson, @text, @json'",
            "2\n2\n2\n2",
        ),
        (
            "[4]",
            r#"-r '@sh "\(.[0]/2)", @base64 "\(.[0]/2)"'"#,
            "2\nMg==",
        ),
        (
            "[4,3]",
            "-r 'map(./2) | join(\"-\"), tojson'",
            "2-1.5\n[2,1.5]",
        ),
        ("1e17", "'.+0, .*10'", "100000000000000000\n1e+18"),
        (
            "100000000000000018",
            r#"-r './2, "\(./2)"'"#,
            "50000000000000010\n50000000000000010",
        ),
        ("-0.0", "'., 1.5'", "-0.0\n1.5"),
        (
            "100000000000000000001",
            "'., .+0'",
            "100000000000000000001\n1e+20",
        ),
        ("9007199254740993", ".", "9007199254740993"),
        (r#"{"v":1.0}"#, "-c .", r#"{"v":1.0}"#),
        ("1.0", r#"-r '., "\(.)", tojson, .+0'"#, "1.0\n1.0\n1.0\n1"),
    ] {
        let outcome = Interpreter::new(Limits::default(), shell_threads())
            .run(&format!("echo '{input}' | jq {arguments}"), &Invoker);
        assert_eq!(outcome.output, expected, "{input} | {arguments}");
        assert_eq!(outcome.exit_code.get(), 0, "{outcome:?}");
    }
}

#[test]
fn join_matches_jq_1_7_for_missing_fields_scalars_and_each_separator() {
    for (script, expected) in [
        (
            r#"echo '[{"first":"Ann","mid":null,"last":"Lee"}]' | jq -r '.[] | [.first,.mid,.last] | join("|")'"#,
            "Ann||Lee",
        ),
        (
            r#"jq -n '([], [null], [1,null,true,1.50]) | join(",")'"#,
            "\"\"\n\"\"\n\"1,,true,1.50\"",
        ),
        (
            r#"jq -nr '[null,false,null,null] | join("a","b")'"#,
            "afalseaa\nbfalsebb",
        ),
        (r#"jq -nr '[null,1,"a b"] | @sh'"#, "null 1 'a b'"),
    ] {
        let outcome = Interpreter::new(Limits::default(), shell_threads()).run(script, &Invoker);
        assert_eq!(outcome.exit_code.get(), 0, "{script}: {outcome:?}");
        assert_eq!(outcome.output, expected, "{script}");
    }
}

#[test]
fn join_rejects_nested_values_without_printing_a_result() {
    for (input, field) in [
        (json!([["a"], {"b":1}]), r#"array (["a"])"#),
        (json!(["ok", {"b":1}]), r#"object ({"b":1})"#),
    ] {
        let outcome = filter(r#"join(",")"#, input);
        assert_eq!(outcome.exit_code.get(), 1, "{outcome:?}");
        let reason = format!("{field} cannot be joined. Use an array of scalars.");
        assert_eq!(outcome.output, format!("jq: {}", json!(reason)));
    }
}

#[test]
fn row_filters_match_jq_1_7_for_text_numbers_and_interpolation() {
    for (script, expected) in [
        (
            r#"echo '[{"number":1,"title":"Hi"},{"number":2,"title":"Bye"}]' | jq -r '.[] | [.number, .title] | @tsv'"#,
            "1\tHi\n2\tBye",
        ),
        (
            r#"echo '["a\tb\nc\rd\\e,f\"g","é"]' | jq -r '@tsv, @csv'"#,
            "a\\tb\\nc\\rd\\\\e,f\"g\té\n\"a\tb\nc\rd\\e,f\"\"g\",\"é\"",
        ),
        (
            r#"echo '"\"x\"" "y\"\"z"' > rows; jq -sr '@csv' rows"#,
            r#""""x""","y""""z""#,
        ),
        (
            r#"echo '[null,true,false,98765432109876543210,1.20,-0,4,"",null]' | jq -r '.[6] /= 2 | @tsv, @csv'"#,
            concat!(
                "\ttrue\tfalse\t98765432109876543210\t1.20\t-0\t2\t\t\n",
                ",true,false,98765432109876543210,1.20,-0,2,\"\","
            ),
        ),
        (
            r#"jq -n '[1,"a"] | @tsv, @csv'"#,
            "\"1\\ta\"\n\"1,\\\"a\\\"\"",
        ),
        (
            r#"jq -nr '[[],[1,"a"]] | .[] | @tsv, @csv'"#,
            "\n\n1\ta\n1,\"a\"",
        ),
        (
            r#"echo '{"x":[1,2],"y":["a,b","c"]}' | jq -r '@tsv "pre\(.x)/\(.y)post", @csv "pre\(.x)/\(.y)post"'"#,
            "pre1\t2/a,b\tcpost\npre1,2/\"a,b\",\"c\"post",
        ),
        (
            r#"echo '[["ok"],[1,[2]],["next"]]' | jq -r '.[] | try @tsv catch .'"#,
            "ok\narray ([2]) is not valid in a csv row\nnext",
        ),
    ] {
        let outcome = Interpreter::new(Limits::default(), shell_threads()).run(script, &Invoker);
        assert_eq!(outcome.exit_code.get(), 0, "{script}: {outcome:?}");
        assert_eq!(outcome.output, expected, "{script}");
    }
}

#[test]
fn invalid_rows_exit_one_with_jq_1_7_reasons() {
    for format in ["tsv", "csv"] {
        for (input, reason) in [
            (json!([1, [2]]), "array ([2]) is not valid in a csv row"),
            (
                json!([1,{"k":"hi"}]),
                r#"object ({"k":"hi"}) is not valid in a csv row"#,
            ),
            (
                json!([1,{"id":1234567890}]),
                r#"object ({"id":12345...) is not valid in a csv row"#,
            ),
            (
                json!(null),
                &format!("null (null) cannot be {format}-formatted, only array"),
            ),
            (
                json!("foo"),
                &format!(r#"string ("foo") cannot be {format}-formatted, only array"#),
            ),
            (
                json!({}),
                &format!("object ({{}}) cannot be {format}-formatted, only array"),
            ),
            (
                json!(true),
                &format!("boolean (true) cannot be {format}-formatted, only array"),
            ),
        ] {
            let outcome = filter(&format!("@{format}"), input);
            assert_eq!(outcome.exit_code.get(), 1, "{format}: {outcome:?}");
            assert_eq!(outcome.output, format!("jq: {}", json!(reason)));
        }
        let outcome = filter(&format!(r#"@{format} "pre\(.x)post""#), json!({"x":5}));
        assert_eq!(outcome.exit_code.get(), 1, "{outcome:?}");
        assert_eq!(
            outcome.output,
            format!(r#"jq: "number (5) cannot be {format}-formatted, only array""#)
        );
    }
}

#[test]
fn number_spellings_survive_selection_slurp_and_text_conversion() {
    let document = r#"{"v":1.10,"id":100000000000000000001}"#;
    let numbers = "[-0,1.10,1e3,1.20E-04,100000000000000000001]";
    for (script, expected) in [
        (format!("echo '{document}' | jq -c .").as_str(), document),
        (&format!("echo '{document}' | jq .v"), "1.10"),
        (
            "echo '-0 1.10 1e3 1.20E-04 100000000000000000001' > doc; jq -s . doc",
            numbers,
        ),
        (&format!("jq -nc '{numbers}'"), numbers),
        (
            "jq -nc '[100000000000000000001 + 0, 9007199254740993-0]'",
            "[1e+20,9007199254740993]",
        ),
        (
            r#"jq -nc '"100000000000000000001" | tonumber + 0'"#,
            "1e+20",
        ),
        (
            "jq -nc '[100000000000000000001,0,1.10] | .[0] += .[1]'",
            "[1e+20,0,1.10]",
        ),
        ("jq -nc '[100000000000000000001,1] | add'", "1e+20"),
        ("jq -nc '[1.10,2] | .[-0], .[-0:]'", "1.10\n[1.10,2]"),
        (&format!(r#"jq -nc '"{numbers}" | fromjson'"#), numbers),
        (r#"jq -nc '"1.10 -0 1e3" | fromjson'"#, "1.10\n-0\n1e3"),
        (r#"jq -nc '"1# note\r\n2[3]" | fromjson'"#, "1\n2\n[3]"),
        (&format!("echo '{numbers}' | jq -r tojson"), numbers),
        (&format!(r#"echo '{numbers}' | jq -r '"\(.)"'"#), numbers),
        (
            r#"jq -nc '[" -0 ", "1.10", "1e3", "1.20E-04", "100000000000000000001"] | map(tonumber)'"#,
            numbers,
        ),
        (
            r#"echo '[1.10,1e3]' | jq -c 'map(tonumber) | [., map(.+0)]'"#,
            "[[1.10,1e3],[1.1,1000]]",
        ),
    ] {
        let outcome = Interpreter::new(Limits::default(), shell_threads()).run(script, &Invoker);
        assert_eq!(outcome.exit_code.get(), 0, "{script}: {outcome:?}");
        assert_eq!(outcome.output, expected, "{script}");
    }
}

#[test]
fn selecting_a_long_id_distinguishes_adjacent_integers() {
    let ids = "[100000000000000000001,100000000000000000002]";
    for source in [
        ".",
        ids,
        &format!(r#""{ids}" | fromjson"#),
        r#"["100000000000000000001","100000000000000000002"] | map(tonumber)"#,
        r##""# ids\n[100000000000000000001,100000000000000000002]" | fromjson"##,
    ] {
        let script =
            format!("echo '{ids}' | jq -c '{source} | map(select(. == 100000000000000000002))'");
        let outcome = Interpreter::new(Limits::default(), shell_threads()).run(&script, &Invoker);
        assert_eq!(outcome.exit_code.get(), 0, "{script}: {outcome:?}");
        assert_eq!(outcome.output, "[100000000000000000002]", "{script}");
    }
}

#[test]
fn negation_calculates_a_value_but_a_signed_literal_keeps_its_spelling() {
    for (source, expected) in [
        ("map(-.)", "[-1.1]"),
        ("[-1.10]", "[-1.10]"),
        ("[-10000000000000000001]", "[-10000000000000000001]"),
        ("[1.10,-1.10] | map(abs)", "[1.1,1.1]"),
        (r#"map(-. | tostring)"#, r#"["-1.1"]"#),
        ("[.[] as $x | -$x, -(-$x)]", "[-1.1,1.1]"),
    ] {
        let script = format!("echo '[1.10]' | jq -c '{source}'");
        let outcome = Interpreter::new(Limits::default(), shell_threads()).run(&script, &Invoker);
        assert_eq!(outcome.exit_code.get(), 0, "{script}: {outcome:?}");
        assert_eq!(outcome.output, expected, "{script}");
    }
}

#[test]
fn signed_and_padded_conversions_produce_valid_json() {
    for conversion in ["tonumber", "fromjson"] {
        let outcome = filter(
            &format!("map({conversion}) | ., (tojson | fromjson)"),
            json!(["+1.10", "008.30", "000123456789012345678901", "-00.20"]),
        );
        assert_eq!(outcome.exit_code.get(), 0, "{outcome:?}");
        let expected = "[1.10,8.30,123456789012345678901,-0.20]";
        assert_eq!(outcome.output, format!("{expected}\n{expected}"));
    }
    let nested = filter(
        "fromjson | tojson",
        json!("[# comment\n-0, +1.10, {\"v\": 008.30}, 100000000000000000001]"),
    );
    assert_eq!(nested.exit_code.get(), 0, "{nested:?}");
    assert_eq!(
        nested.output,
        r#""[-0,1.10,{\"v\":8.30},100000000000000000001]""#
    );
    let extended = filter(
        "fromjson | [(.[0] | length), .[1:][]]",
        json!(r#"[b"\x61", 1.10, -0]"#),
    );
    assert_eq!(extended.exit_code.get(), 0, "{extended:?}");
    assert_eq!(extended.output, "[1,1.10,-0]");
}

#[test]
fn tonumber_requires_one_number_before_yielding_anything() {
    for text in [
        "", "  ", "\n\r", "#x", "abc", "2 3", "100%", "0x10", "2 #x", "true", "[2]", "2e", "1.2.3",
    ] {
        let outcome = filter("tonumber", json!(text));
        assert_eq!(outcome.exit_code.get(), 1, "{text:?}: {outcome:?}");
        assert_eq!(
            outcome.output,
            format!(
                "jq: {}",
                json!(format!(
                    "tonumber expects one number, for example 1.10, got {}",
                    json!(text)
                ))
            ),
            "{text:?}"
        );
    }
    let outcome = filter("map(tonumber)", json!(["1", "", "2"]));
    assert_eq!(outcome.exit_code.get(), 1, "{outcome:?}");
    assert_eq!(
        outcome.output,
        r#"jq: "tonumber expects one number, for example 1.10, got \"\"""#
    );
}

#[test]
fn fromjson_skips_malformed_numbers_when_the_error_is_caught() {
    let outcome = Interpreter::new(Limits::default(), shell_threads()).run(
        r#"jq -nc '["100%","0x10","20"] | map(fromjson?)'"#,
        &Invoker,
    );
    assert_eq!(outcome.exit_code.get(), 0, "{outcome:?}");
    assert_eq!(outcome.output, "[20]");
}

#[test]
fn malformed_json_reports_the_position_in_the_original_stream() {
    let invalid = Interpreter::new(Limits::default(), shell_threads())
        .run("echo '{\"a\":1,}' | jq .", &Invoker);
    assert_eq!(invalid.exit_code.get(), 2, "{invalid:?}");
    assert_eq!(
        invalid.output,
        "jq: invalid JSON input: string expected at line 1 column 8"
    );
    for (text, offset, prior) in [
        ("100%", 3, ""),
        ("0x10", 1, ""),
        ("1 2x", 3, "1\n"),
        ("\"é\" 1e3字", 8, "\"é\"\n"),
    ] {
        let invalid = filter("fromjson", json!(text));
        assert_eq!(invalid.exit_code.get(), 1, "{invalid:?}");
        let error = format!(
            "cannot parse {} as JSON: byte offset {offset}: value expected",
            json!(text)
        );
        assert_eq!(invalid.output, format!("{prior}jq: {}", json!(error)));
    }
    let deep = format!("# comment\n{}0{}", "[".repeat(150), "]".repeat(150));
    let caught = filter("try fromjson catch false", json!(deep));
    assert_eq!(caught.exit_code.get(), 0, "{caught:?}");
    assert_eq!(caught.output, "false");
}

#[test]
fn a_refused_filter_is_quoted_as_it_was_written() {
    let outcome = filter(r#"1 "\(4/2)""#, json!(null));
    assert_eq!(outcome.exit_code.get(), 1, "{outcome:?}");
    assert!(
        outcome.output.contains("expected nothing near"),
        "{outcome:?}"
    );
    assert!(!outcome.output.contains("@text"), "{outcome:?}");
}

#[test]
fn an_empty_filter_result_does_not_supply_a_null_document() {
    let outcome = filter("empty", json!(1));
    assert_eq!(outcome.exit_code.get(), 0, "{outcome:?}");
    assert_eq!(outcome.output, "");
    let piped = Interpreter::new(Limits::default(), shell_threads())
        .run("echo 1 | jq empty | jq type", &Invoker);
    assert_eq!(piped.output, "", "{piped:?}");
}

#[test]
fn one_document_producing_several_results_emits_separate_lines() {
    let outcome = filter(".[]", json!([1, 2, 3]));
    assert_eq!(outcome.exit_code.get(), 0, "{outcome:?}");
    assert_eq!(outcome.output, "1\n2\n3");
}

#[test]
fn several_input_documents_produce_separate_output_lines() {
    let outcome = Interpreter::new(Limits::default(), shell_threads())
        .run("printf '1\\n2\\n' | jq '. + 1'", &Invoker);
    assert_eq!(outcome.exit_code.get(), 0, "{outcome:?}");
    assert_eq!(outcome.output, "2\n3");
}

#[test]
fn string_results_are_quoted_unless_raw_output_is_requested() {
    let strings = Interpreter::new(Limits::default(), shell_threads())
        .run("printf '\"a\"\\n' | jq .", &Invoker);
    assert_eq!(strings.output, "\"a\"");
    let raw = Interpreter::new(Limits::default(), shell_threads())
        .run("printf '\"a\"\\n' | jq -r .", &Invoker);
    assert_eq!(raw.output, "a");
}

#[test]
fn invalid_json_input_has_status_two_even_after_a_valid_result() {
    for text in ["01", "2x", "1.", "2e-", &"[".repeat(150)] {
        let invalid = Interpreter::new(Limits::default(), shell_threads())
            .run(&format!("echo '{text}' | jq ."), &Invoker);
        assert_eq!(invalid.exit_code.get(), 2, "{text}: {invalid:?}");
        assert!(
            invalid.output.starts_with("jq: invalid JSON input:"),
            "{invalid:?}"
        );
    }
    for flag in ["", "-s "] {
        let invalid = Interpreter::new(Limits::default(), shell_threads())
            .run(&format!("printf '1\\nnot json' | jq {flag}."), &Invoker);
        assert_eq!(invalid.exit_code.get(), 2, "{flag}: {invalid:?}");
        if flag.is_empty() {
            assert!(invalid.output.starts_with("1\n"), "{invalid:?}");
        }
    }
}

#[test]
fn a_downstream_early_close_ends_a_busy_jq_and_joins_its_stage() {
    let outcome = Interpreter::new(
        Limits {
            timeout: Duration::from_secs(3),
            ..Limits::default()
        },
        shell_threads(),
    )
    .run(
        "set -o pipefail; jq -n 'range(1000000000)' | head -1",
        &Invoker,
    );
    assert_eq!(outcome.exit_code.get(), 0, "{outcome:?}");
    assert_eq!(outcome.output, "0");
    assert_eq!(filter(".", json!(1)).exit_code.get(), 0);
}

#[test]
fn slurp_of_empty_input_emits_an_empty_array() {
    let slurp = Interpreter::new(Limits::default(), shell_threads()).run("jq -s .", &Invoker);
    assert_eq!(slurp.exit_code.get(), 0, "{slurp:?}");
    assert_eq!(slurp.output, "[]");
}

#[test]
fn null_input_ignores_stdin() {
    let null = Interpreter::new(Limits::default(), shell_threads())
        .run("printf 'not json' | jq -n '1'", &Invoker);
    assert_eq!(null.exit_code.get(), 0, "{null:?}");
    assert_eq!(null.output, "1");
}

#[test]
fn null_input_with_slurp_is_one_null() {
    let null = Interpreter::new(Limits::default(), shell_threads())
        .run("printf '1\\n2\\n' | jq -n -s .", &Invoker);
    assert_eq!(null.exit_code.get(), 0, "{null:?}");
    assert_eq!(null.output, "null");
}

#[test]
fn raw_output_decodes_strings_and_leaves_every_other_result_as_it_is() {
    let object = json!({"b": "\"q\"", "a": 1.50});
    let run = |flag: &str| {
        Interpreter::new(Limits::default(), shell_threads()).run(
            &format!(
                "jq -n {flag} '\"a\\n\\\"é\", {object}, [\"x\"], null, 1.50, 1e20, -0.0, \"\"'"
            ),
            &Invoker,
        )
    };
    let rest = format!("{object}\n[\"x\"]\nnull\n1.50\n1e20\n-0.0");
    assert_eq!(run("-r").output, format!("a\n\"é\n{rest}\n"));
    assert_eq!(run("-c").output, format!("\"a\\n\\\"é\"\n{rest}\n\"\""));
}

#[test]
fn a_raw_string_is_decoded_before_it_is_saved() {
    let fits = Interpreter::new(Limits::default(), shell_threads())
        .run(r#"jq -n -r '"\n" * 1500' > saved; wc -c saved"#, &Invoker);
    assert_eq!(fits.exit_code.get(), 0, "{fits:?}");
    assert_eq!(fits.output.trim(), "1501");
}

#[test]
fn slurp_collects_multiple_documents() {
    let grouped = Interpreter::new(Limits::default(), shell_threads())
        .run("printf '1\\n2\\n' | jq -s .", &Invoker);
    assert_eq!(grouped.exit_code.get(), 0, "{grouped:?}");
    assert_eq!(grouped.output, "[1,2]");
}

#[test]
fn raw_input_matches_jq_1_7_by_line_and_as_one_string() {
    for (text, lines) in [
        ("a\n\n\"雪\"\n\n", vec!["a", "", "\"雪\"", ""]),
        ("a\n\n\"雪\"", vec!["a", "", "\"雪\""]),
        ("", vec![]),
        ("a\r\nb", vec!["a\r", "b"]),
    ] {
        for (line_flags, slurp_flags) in [("-R", "-Rs"), ("--raw-input", "--raw-input --slurp")] {
            for (separator, file) in [("|", ""), ("> draft.txt;", " draft.txt")] {
                let run = |flags: &str| {
                    let script = format!("printf '%s' '{text}' {separator} jq {flags} .{file}");
                    let outcome =
                        Interpreter::new(Limits::default(), shell_threads()).run(&script, &Invoker);
                    assert_eq!(outcome.exit_code.get(), 0, "{script}: {outcome:?}");
                    outcome.output
                };
                let actual = run(line_flags)
                    .lines()
                    .map(|line| serde_json::from_str::<String>(line).unwrap())
                    .collect::<Vec<_>>();
                assert_eq!(actual, lines);
                let whole = serde_json::from_str::<String>(&run(slurp_flags)).unwrap();
                assert_eq!(whole.as_bytes(), text.as_bytes());
            }
        }
    }
}

#[test]
fn raw_input_keeps_utf8_and_cr_across_chunks() {
    for offset in [1, 2, 4] {
        let prefix = "x".repeat(dekopon_process::pipe::CHUNK_BYTES - offset);
        let text = format!("{prefix}雪\r\n");
        for (flags, expected) in [("-R", format!("{prefix}雪\r")), ("-Rs", text.clone())] {
            let script = format!("printf '%s' '{text}' | jq {flags} .");
            let outcome =
                Interpreter::new(Limits::default(), shell_threads()).run(&script, &Invoker);
            assert_eq!(outcome.exit_code.get(), 0, "{outcome:?}");
            assert_eq!(
                serde_json::from_str::<String>(&outcome.output).unwrap(),
                expected
            );
        }
    }
}

#[test]
fn the_interpreter_forwards_a_jq_result_while_the_producer_is_still_open() {
    struct HeldProducer {
        release: Mutex<mpsc::Receiver<()>>,
        observed: mpsc::SyncSender<String>,
    }

    impl HeldProducer {
        fn parse_command(
            &self,
            word: &str,
            _: &[String],
            _: bool,
        ) -> Option<Result<dekopon_shell::CommandProposal, dekopon_shell::CommandRun>> {
            (word == "hold").then(|| {
                Ok(dekopon_shell::CommandProposal {
                    capability: "test.hold".to_owned(),
                    input: Value::Null,
                    secret_use: None,
                })
            })
        }
    }

    impl CapabilityInvoker for HeldProducer {
        fn granted(&self) -> Vec<String> {
            vec!["test.hold".to_owned()]
        }
        fn has_command_word(&self, word: &str) -> bool {
            word == "hold"
        }
        fn run(
            &self,
            call: dekopon_shell::RunCall,
            streams: dekopon_shell::Streams,
            tree: &dekopon_process::TreeContext,
        ) -> dekopon_shell::RunResult {
            dekopon_test_support::run_parsed(self, call, streams, tree, Self::parse_command)
        }
        fn invoke(
            &self,
            _: dekopon_shell::CommandProposal,
            streams: dekopon_shell::Streams,
            _tree: &dekopon_process::TreeContext,
        ) -> CapabilityCallResult {
            self.release
                .lock()
                .recv_timeout(Duration::from_secs(5))
                .expect("release producer after first result");
            streams.reply(&Value::Null)
        }
        fn note(&self, text: &str, _: Option<Duration>) {
            self.observed
                .send(text.to_owned())
                .expect("signal first jq result");
        }
    }
    for (filter, before, after) in [(".", "1", "2"), ("-Rr '. + \"!\"'", "1!", "2!")] {
        let (release, released) = mpsc::sync_channel(1);
        let (observed, first) = mpsc::sync_channel(1);
        let invoker = HeldProducer {
            release: Mutex::new(released),
            observed,
        };
        let script = format!(
            "{{ printf '1\\n'; hold; printf '2\\n'; }} | jq {filter} | {{ read first; progress \"$first\"; cat; }}"
        );
        let [permit] = shell_threads().reserve().unwrap();
        std::thread::scope(|scope| {
            let run = permit
                .spawn(scope, JQ_TEST, || {
                    Interpreter::new(Limits::default(), shell_threads()).run(&script, &invoker)
                })
                .unwrap();
            let arrived = first.recv_timeout(Duration::from_secs(3));
            release.send(()).expect("release producer");
            let outcome = run.join().expect("join interpreter");
            assert_eq!(arrived.expect("jq output before input closes"), before);
            assert_eq!(outcome.exit_code.get(), 0, "{outcome:?}");
            assert_eq!(outcome.output, after);
        });
    }
}

#[test]
fn arg_bindings_are_exact_strings_with_last_wins_order() {
    for (value, expected) in [("''", "\"\""), ("'a b'", "\"a b\""), ("'-x'", "\"-x\"")] {
        let outcome = Interpreter::new(Limits::default(), shell_threads())
            .run(&format!("jq -n --arg s {value} '$s'"), &Invoker);
        assert_eq!(outcome.exit_code.get(), 0, "{outcome:?}");
        assert_eq!(outcome.output, expected);
    }
    let outcome = Interpreter::new(Limits::default(), shell_threads()).run(
        "jq -n --arg s first --arg t two --arg s last '[$t,$s]'",
        &Invoker,
    );
    assert_eq!(outcome.exit_code.get(), 0, "{outcome:?}");
    assert_eq!(outcome.output, "[\"two\",\"last\"]");
    for args in ["--arg 1bad x", "--arg '' x", "--arg s", "--argjson s 1"] {
        let outcome = Interpreter::new(Limits::default(), shell_threads())
            .run(&format!("jq -n {args} '$s'"), &Invoker);
        assert_eq!(outcome.exit_code.get(), 2, "{args}: {outcome:?}");
    }
}

#[test]
fn non_json_values_and_deep_outputs_are_refused() {
    for source in [
        "nan",
        "infinite",
        "{(1): 2}",
        "reduce range(140) as $i (.; [.])",
    ] {
        let outcome = filter(source, json!({}));
        assert_eq!(outcome.exit_code.get(), 1, "{source}: {outcome:?}");
        assert!(outcome.output.contains("jq:"), "{source}: {outcome:?}");
    }
}

#[test]
fn host_filters_are_missing_and_halt_ends_only_its_jq() {
    for source in [
        "env",
        "now",
        "halt",
        "halt(3)",
        ".[",
        "no_such_function",
        "_main",
    ] {
        let outcome = filter(source, json!({}));
        assert_eq!(outcome.exit_code.get(), 1, "{source}: {outcome:?}");
    }
    let after = Interpreter::new(Limits::default(), shell_threads())
        .run("jq -n 'halt(3)' > /dev/null; echo after", &Invoker);
    assert!(after.output.ends_with("after"), "{after:?}");
}

#[test]
fn output_steps_are_charged() {
    let outcome = Interpreter::new(
        Limits {
            max_steps: 16,
            ..Limits::default()
        },
        shell_threads(),
    )
    .run("jq -n 'range(1000000)'", &Invoker);
    assert!(
        outcome.output.contains("step budget exhausted"),
        "{outcome:?}"
    );
}

#[test]
fn numbers_and_raw_strings_print_nothing_extra() {
    let limits = Limits::default();
    let number = Interpreter::new(limits, shell_threads()).run("jq -n 1234", &Invoker);
    assert_eq!(number.exit_code.get(), 0, "{number:?}");
    assert_eq!(number.output, "1234");
    let raw = Interpreter::new(limits, shell_threads()).run("jq -n -r '\"abcd\"'", &Invoker);
    assert_eq!(raw.exit_code.get(), 0, "{raw:?}");
    assert_eq!(raw.output, "abcd");
    let escaped = Interpreter::new(limits, shell_threads())
        .run("jq -n -r '\"\\u0001\\u0002\\u0003\\u0004\"'", &Invoker);
    assert_eq!(escaped.exit_code.get(), 0, "{escaped:?}");
    assert_eq!(escaped.output, "\u{1}\u{2}\u{3}\u{4}");
}

#[test]
fn raw_compact_flags_and_piped_json_text_keep_working() {
    for flag in ["-r", "-c", "--raw-output", "--compact-output"] {
        let outcome = Interpreter::new(Limits::default(), shell_threads())
            .run(&format!("echo '{{\"a\":\"x\"}}' | jq {flag} .a"), &Invoker);
        assert_eq!(
            outcome.output,
            if flag.contains('r') { "x" } else { "\"x\"" },
            "{flag}: {outcome:?}"
        );
    }
    assert_eq!(
        Interpreter::new(Limits::default(), shell_threads())
            .run("echo '\"abc\"' | jq -r 'ltrimstr(\"a\")'", &Invoker)
            .output,
        "bc"
    );
}

#[test]
fn a_filter_that_never_yields_is_killed_at_the_deadline() {
    let started = Instant::now();
    let outcome = Interpreter::new(
        Limits {
            timeout: Duration::from_millis(250),
            ..Limits::default()
        },
        shell_threads(),
    )
    .run("jq -n 'def f: f; f'", &Invoker);
    assert_eq!(outcome.exit_code.get(), 124, "{outcome:?}");
    assert!(started.elapsed() < Duration::from_secs(5));
    assert_eq!(filter(".", json!(1)).exit_code.get(), 0);
}

struct Cancelled(dekopon_process::CancelSignal);
impl CapabilityInvoker for Cancelled {
    fn cancel_signals(&self) -> Vec<dekopon_process::CancelSignal> {
        vec![self.0.clone()]
    }
    fn granted(&self) -> Vec<String> {
        Vec::new()
    }
    fn invoke(
        &self,
        _: dekopon_shell::CommandProposal,
        _streams: dekopon_shell::Streams,
        _tree: &dekopon_process::TreeContext,
    ) -> CapabilityCallResult {
        CapabilityCallResult::NotFound
    }
}

#[test]
fn a_cancelled_turn_kills_its_jq_stage() {
    let start = Instant::now();
    let (handle, signal) = dekopon_process::CancelSignal::pair();
    let [permit] = shell_threads().reserve().unwrap();
    let outcome = std::thread::scope(|scope| {
        permit
            .spawn(scope, JQ_TEST, move || {
                std::thread::sleep(Duration::from_millis(200));
                handle.cancel();
            })
            .unwrap();
        Interpreter::new(Limits::default(), shell_threads())
            .run("jq -n 'def f: f; f'", &Cancelled(signal))
    });
    assert_eq!(outcome.exit_code.get(), 130, "{outcome:?}");
    assert!(start.elapsed() < Duration::from_secs(2));
}

#[test]
fn an_unbounded_allocation_ends_its_script_and_the_next_one_runs() {
    let outcome = Interpreter::new(Limits::default(), shell_threads()).run(
        "echo said; jq -n '[range(0;1000000000)]' || echo failed",
        &Invoker,
    );
    assert_eq!(outcome.exit_code.get(), 2, "{outcome:?}");
    assert!(
        outcome
            .output
            .starts_with("said\ndekopon-shell: the script needed more than 256 MiB of memory"),
        "{outcome:?}"
    );
    assert_eq!(filter(".", json!(1)).exit_code.get(), 0);
}

#[test]
fn a_30_mib_input_passes() {
    let script = r#"
        awk 'BEGIN {
            text = sprintf("%1024s", ""); gsub(/ /, "x", text)
            for (i = 0; i < 30000; i++) printf "%s\"%s\"", i ? "," : "[", text
            print "]"
        }' | jq length"#;
    let limits = Limits {
        max_steps: u64::MAX,
        ..Limits::default()
    };
    let outcome = Interpreter::new(limits, shell_threads()).run(script, &Invoker);
    assert_eq!(outcome.exit_code.get(), 0, "{outcome:?}");
    assert_eq!(outcome.output, "30000");
}

#[cfg(target_os = "linux")]
#[test]
fn a_script_starts_with_only_its_marker() {
    const SYNTHETIC: &str = "DEKOPON_TEST_SYNTHETIC_PARENT_SECRET";

    struct ScriptEnvironment {
        observed: Mutex<Option<Vec<u8>>>,
    }

    fn environ_of_the_script() -> Option<Vec<u8>> {
        let parent = std::process::id().to_string();
        let program = std::path::Path::new(env!("CARGO_BIN_EXE_dekopon-script-process"))
            .canonicalize()
            .unwrap();
        std::fs::read_dir("/proc").unwrap().find_map(|entry| {
            let process = entry.ok()?.path();
            let stat = std::fs::read_to_string(process.join("stat")).ok()?;
            let ppid = stat.rsplit_once(')')?.1.split_whitespace().nth(1)?;
            (ppid == parent && std::fs::read_link(process.join("exe")).ok()? == program)
                .then_some(())?;
            std::fs::read(process.join("environ")).ok()
        })
    }

    impl CapabilityInvoker for ScriptEnvironment {
        fn granted(&self) -> Vec<String> {
            Vec::new()
        }
        fn invoke(
            &self,
            _: dekopon_shell::CommandProposal,
            _streams: dekopon_shell::Streams,
            _tree: &dekopon_process::TreeContext,
        ) -> CapabilityCallResult {
            CapabilityCallResult::NotFound
        }
        fn command_words(&self) -> Vec<String> {
            vec!["look".to_owned()]
        }
        fn run(
            &self,
            _: dekopon_shell::RunCall,
            streams: dekopon_shell::Streams,
            _: &dekopon_process::TreeContext,
        ) -> dekopon_shell::RunResult {
            *self.observed.lock() = environ_of_the_script();
            dekopon_shell::render_command(streams, "", String::new(), 0)
        }
    }

    if std::env::var_os(SYNTHETIC).is_none() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "a_script_starts_with_only_its_marker"])
            .env(SYNTHETIC, "synthetic-parent-value")
            .env_remove("TMPDIR")
            .output()
            .unwrap();
        dekopon_test_support::assert_child_test_passed(&output);
        return;
    }
    let parent = std::fs::read("/proc/self/environ").unwrap();
    assert!(
        parent
            .split(|byte| *byte == 0)
            .any(|entry| entry == b"DEKOPON_TEST_SYNTHETIC_PARENT_SECRET=synthetic-parent-value")
    );
    let invoker = ScriptEnvironment {
        observed: Mutex::new(None),
    };
    let outcome =
        Interpreter::new(Limits::default(), shell_threads()).run("jq -n 1 | look", &invoker);
    assert_eq!(outcome.exit_code.get(), 0, "{outcome:?}");
    let environ = invoker.observed.lock().take();
    let expected = format!("{}=1\0", dekopon_core::env_file::SCRIPT_PROCESS_MARKER);
    assert_eq!(environ, Some(expected.into_bytes()));
}

#[test]
fn help_names_each_way_this_jq_differs_and_each_example_still_does() {
    enum Shows {
        Exactly(&'static str),
        Saying(&'static str),
    }
    use Shows::{Exactly, Saying};
    let run =
        |script: &str| Interpreter::new(Limits::default(), shell_threads()).run(script, &Invoker);
    let help = run("jq --help");
    assert_eq!(help.exit_code.get(), 0, "{help:?}");
    let help = help.output;
    let (_, refused) = help.split_once("Refused:").expect("refused filters");
    assert!(
        !refused.contains("@tsv") && !refused.contains("@csv") && !refused.contains("-R"),
        "{help}"
    );
    let largest = r#"echo '[{"value":1e3},{"value":5}]' | jq 'max_by(.value)'"#;
    let row = r#"echo '[1,"a"]' | jq -r '@tsv'"#;
    let draft = "echo a > draft.txt; jq -Rs . draft.txt";
    let negate = "jq -n '100000000000000000001 | -.'";
    let cases = [
        (largest, largest, 0, Exactly(r#"{"value":1e3}"#)),
        (row, row, 0, Exactly("1\ta")),
        (
            "each JSON result prints on one line, with or without -c",
            "echo '{\"a\": [1, 2]}' | jq .",
            0,
            Exactly("{\"a\":[1,2]}"),
        ),
        (
            "each JSON result prints on one line, with or without -c",
            "echo '{\"a\": [1, 2]}' | jq -c .",
            0,
            Exactly("{\"a\":[1,2]}"),
        ),
        (
            "calculations can lose precision",
            "jq -n '100000000000000000001 / 1'",
            0,
            Exactly("1e+20"),
        ),
        ("negation can round large IDs", negate, 0, Exactly("-1e+20")),
        (
            "regex classes and case-insensitive matching are ASCII-only",
            r#"jq -nc '"É" | [test("[[:alpha:]]"), test("\\w"), test("é";"i")]'"#,
            0,
            Exactly("[false,false,false]"),
        ),
        (
            "debug and stderr print nothing extra",
            "jq -n '1 | debug | stderr'",
            0,
            Exactly("1"),
        ),
        (
            "a failing filter exits 1, not 5",
            "jq -n 'error(\"x\")'",
            1,
            Saying("jq: \"x\""),
        ),
        (
            "the FILE operands after the filter",
            "echo '{\"a\": 3}' > doc; jq .a doc",
            0,
            Exactly("3"),
        ),
        (
            "--argjson",
            "jq -n --argjson s 1 '$s'",
            2,
            Saying("not yet supported: --argjson"),
        ),
        ("-e", "jq -e -n 1", 2, Saying("not yet supported: -e")),
        ("-j", "jq -j -n 1", 2, Saying("not yet supported: -j")),
        ("--raw-input", "echo a | jq -R .", 0, Exactly("\"a\"")),
        ("jq -Rs . draft.txt", draft, 0, Exactly(r#""a\n""#)),
        ("-S", "jq -S -n 1", 2, Saying("not yet supported: -S")),
        (
            "input",
            "jq -n input",
            1,
            Saying("undefined filter \"input\""),
        ),
        (
            "inputs",
            "jq -n '[inputs]'",
            1,
            Saying("undefined filter \"inputs\""),
        ),
        ("now", "jq -n now", 1, Saying("undefined filter \"now\"")),
        ("env", "jq -n env", 1, Saying("undefined filter \"env\"")),
        (
            "$ENV",
            "jq -n '$ENV'",
            1,
            Saying("undefined variable \"$ENV\""),
        ),
        (
            "IN",
            "jq -n '1 | IN(1)'",
            1,
            Saying("undefined filter \"IN\""),
        ),
        (
            "INDEX",
            "jq -n 'INDEX(.)'",
            1,
            Saying("undefined filter \"INDEX\""),
        ),
        (
            "tostream",
            "jq -n '[1] | tostream'",
            1,
            Saying("undefined filter \"tostream\""),
        ),
        (
            "regex look-around",
            "jq -n '\"ab\" | test(\"a(?=b)\")'",
            1,
            Saying("look-around is not supported"),
        ),
    ];
    let words: Vec<&str> = help
        .split_whitespace()
        .map(|word| word.trim_matches(|c| matches!(c, '(' | ')' | ';' | ',' | '.')))
        .collect();
    for (claim, script, code, shows) in cases {
        let said = if claim.contains(' ') {
            help.contains(claim)
        } else {
            words.contains(&claim)
        };
        assert!(said, "jq --help no longer says {claim:?}: {help}");
        let outcome = run(script);
        let shown = match shows {
            Exactly(output) => outcome.output == output,
            Saying(text) => outcome.output.contains(text),
        };
        assert!(
            outcome.exit_code.get() == code && shown,
            "{script} no longer matches the help's {claim:?}; change the help: {outcome:?}"
        );
    }
    let refused = run("jq --argjson s 1 .");
    assert_eq!(
        refused.output,
        "jq: option not yet supported: --argjson (supported: -r -R -c -n -s --arg NAME VALUE)"
    );
}
