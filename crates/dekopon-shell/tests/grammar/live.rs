use std::collections::BTreeSet;

use dekopon_process::{ExitCode, Limits};
use dekopon_shell::Interpreter;

use super::{WithJobs, output, run, shell_threads};

fn printed(script: &str) -> String {
    let outcome = run(script);
    assert_eq!(
        outcome.exit_code,
        ExitCode::SUCCESS,
        "{script}: {outcome:?}"
    );
    outcome.output
}

fn numbers(text: &str) -> Vec<u64> {
    text.split_whitespace()
        .map(|word| {
            word.parse()
                .unwrap_or_else(|_| panic!("{word:?} in {text}"))
        })
        .collect()
}

#[test]
fn random_is_a_new_number_in_range_at_every_read() {
    for read in [
        "$RANDOM",
        "${RANDOM}",
        "\"${RANDOM:-none}\"",
        "${RANDOM[0]}",
        "$((RANDOM))",
        "$(echo $RANDOM)",
    ] {
        let read = numbers(&printed(&format!(
            "set -u; i=0; while [ $i -lt 100 ]; do i=$((i + 1)); echo {read}; done"
        )));
        assert_eq!(read.len(), 100);
        assert!(read.iter().all(|number| *number <= 32767), "{read:?}");
        assert!(read.iter().collect::<BTreeSet<_>>().len() > 1, "{read:?}");
    }
}

#[test]
fn random_picks_every_element_of_an_array() {
    let picked = printed(
        "a=(x y z); i=0; while [ $i -lt 100 ]; do i=$((i + 1)); echo ${a[RANDOM % 3]}; done",
    );
    assert_eq!(
        picked.lines().collect::<BTreeSet<_>>(),
        BTreeSet::from(["x", "y", "z"])
    );
}

#[test]
fn a_script_that_sets_random_or_seconds_has_an_ordinary_variable() {
    for (script, expected) in [
        ("RANDOM=5; echo $RANDOM $((RANDOM + 1)) $RANDOM", "5 6 5"),
        ("SECONDS=10; sleep 1; echo $SECONDS", "10"),
        ("echo 7 | read RANDOM; echo $RANDOM", "7"),
        ("RANDOM=(a b); echo ${RANDOM[1]} ${#RANDOM[@]}", "b 2"),
        ("SECONDS+=x; echo $SECONDS", "0x"),
        ("SECONDS+=(x); echo ${SECONDS[@]}", "0 x"),
        (
            "RANDOM+=x; a=$RANDOM; [ $a = $RANDOM ] && echo same",
            "same",
        ),
        ("f() { local RANDOM=5; echo $RANDOM; }; f", "5"),
        ("RANDOM=5; echo $(echo $RANDOM) | cat", "5"),
        ("unset RANDOM; echo ${RANDOM-unset}", "unset"),
        ("unset 'SECONDS[0]'; echo ${SECONDS-unset}", "unset"),
        ("RANDOM=5; echo $RANDOM & wait", "[1]\n5"),
        (
            "sleep 1; [ $SECONDS -ge 1 ] && echo late & wait",
            "[1]\nlate",
        ),
        ("a=(x y z); a[1 + 1]=w; echo ${a[1 + 1]}", "w"),
    ] {
        assert!(
            output(script).ends_with(expected),
            "{script}: {}",
            output(script)
        );
    }
}

#[test]
fn seconds_counts_from_the_start_of_the_script() {
    for script in [
        "set -u; sleep 1; echo $SECONDS",
        "sleep 1; echo $((SECONDS)) | cat",
        "sleep 1; echo \"$(echo ${SECONDS})\"",
        "{ sleep 1; echo $SECONDS; } | cat",
    ] {
        let seconds = numbers(&printed(script));
        assert!(matches!(seconds[..], [1..=60]), "{script}: {seconds:?}");
    }
}

#[test]
fn a_background_job_draws_its_own_numbers_and_keeps_the_scripts_seconds() {
    let draws = "$RANDOM $RANDOM $RANDOM $RANDOM $RANDOM";
    let invoker = WithJobs::default();
    let outcome = Interpreter::new(Limits::default(), shell_threads()).run(
        &format!("sleep 1; echo $SECONDS {draws} & echo {draws}"),
        &invoker,
    );
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
    let job = numbers(&invoker.jobs.output());
    let parent = numbers(outcome.output.strip_prefix("[1]\n").unwrap());
    assert!(matches!(job[0], 1..=60), "{job:?}");
    assert_eq!((job.len(), parent.len()), (6, 5));
    assert_ne!(job[1..], parent[..]);
}
