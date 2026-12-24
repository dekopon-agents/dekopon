use crate::builtins::Builtin;
use crate::{
    builtins::{CommandFailure, FatalError},
    limits::Budget,
};
use dekopon_process::pipe::{self, PipeReader, WriteOutcome};
use dekopon_process::{ExitCode, LimitExceeded, Limits};

fn arguments(command: Builtin) -> Vec<String> {
    match command {
        Builtin::Cut => vec!["-c".into(), "1".into()],
        Builtin::Uniq | Builtin::Wc | Builtin::Sort => Vec::new(),
        Builtin::Awk
        | Builtin::Echo
        | Builtin::Printf
        | Builtin::Test
        | Builtin::TestBracket
        | Builtin::True
        | Builtin::False
        | Builtin::Ask
        | Builtin::Wake
        | Builtin::Progress
        | Builtin::Sleep
        | Builtin::Cat
        | Builtin::Jobs
        | Builtin::Wait
        | Builtin::Kill
        | Builtin::Cap
        | Builtin::Head
        | Builtin::Tail
        | Builtin::Grep
        | Builtin::Sed
        | Builtin::Jq
        | Builtin::Base64
        | Builtin::Xargs => panic!("not an extra text test"),
    }
}

#[test]
fn four_text_commands_charge_each_small_pipe_chunk() {
    for command in [Builtin::Cut, Builtin::Uniq, Builtin::Wc, Builtin::Sort] {
        let (mut writer, mut reader) = pipe::pipe(
            None,
            None,
            crate::interp::telemetry::stage_read,
            crate::interp::telemetry::stage_write,
        );
        for _ in 0..5 {
            assert_eq!(writer.write(b"x\n"), WriteOutcome::Accepted);
        }
        drop(writer);
        let mut budget = Budget::start(Limits {
            max_steps: 2,
            ..Limits::default()
        });
        let failure = command
            .run_text(&arguments(command), &mut reader, &mut budget, |_| Ok(true))
            .expect_err("the third small chunk exhausts the step budget");
        assert!(matches!(
            failure,
            CommandFailure::Fatal(FatalError::Limit(LimitExceeded::Steps { maximum: 2 }))
        ));
    }
}

#[test]
fn four_text_commands_notice_cancellation_between_chunks() {
    for command in [Builtin::Cut, Builtin::Uniq, Builtin::Wc, Builtin::Sort] {
        let failure = crate::builtins::test_support::cancel_after_first_step(|reader, budget| {
            command.run_text(&arguments(command), reader, budget, |_| Ok(true))
        })
        .expect_err("a later chunk notices cancellation");
        assert!(matches!(
            failure,
            CommandFailure::Fatal(FatalError::Limit(LimitExceeded::Cancelled))
        ));
    }
}

#[test]
fn cut_selects_characters_from_a_near_limit_line_without_retaining_copies() {
    let text = "é".repeat(2048);
    let mut reader = PipeReader::from_bytes(
        text.as_bytes().to_vec(),
        None,
        crate::interp::telemetry::stage_read,
    );
    let mut budget = Budget::start(Limits {
        max_value_bytes: text.len() as u64,
        ..Limits::default()
    });
    let mut output = Vec::new();
    let result = Builtin::Cut.run_text(
        &["-c".into(), "2-3".into()],
        &mut reader,
        &mut budget,
        |part| {
            output.extend_from_slice(part);
            Ok(true)
        },
    );
    assert_eq!(
        result.expect("only the pending line needs retention"),
        ExitCode::SUCCESS
    );
    assert_eq!(output, "éé\n".as_bytes());
    assert!(budget.charge_value_bytes(text.len() as u64).is_ok());
}

#[test]
fn cut_character_runs_fit_the_default_budget() {
    let kept = "é🙂".repeat(100);
    let line = format!("{kept}{}\n", "x".repeat(50));
    check_cut(
        &["-c1-200"],
        &line.repeat(5000),
        &format!("{kept}\n").repeat(5000),
    );
}

#[test]
fn cut_field_runs_fit_the_default_budget() {
    let line = "1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26,27,28,29,30\n";
    let kept = "2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21\n";
    check_cut(&["-d,", "-f2-21"], &line.repeat(5000), &kept.repeat(5000));
}

#[test]
fn streaming_cut_selects_unsorted_overlapping_fields_and_characters() {
    for (arguments, input, expected) in [
        (vec!["-d", ":", "-f", "3,1-2,2"], "a:b:c:d\n", "a:b:c\n"),
        (vec!["-c", "3,1-2,2"], "éßγδ\n", "éßγ\n"),
        (vec!["-d🙂", "-f1,3-4,6-"], "🙂b🙂🙂d🙂e🙂", "🙂🙂d🙂\n"),
        (vec!["-d,", "-f2-"], ",b,,d", "b,,d\n"),
        (vec!["-c2-3,5-"], "aé🙂bç", "é🙂ç\n"),
    ] {
        check_cut(&arguments, input, expected);
    }
}

fn check_cut(arguments: &[&str], input: &str, expected: &str) {
    let mut reader = PipeReader::from_bytes(
        input.as_bytes().to_vec(),
        None,
        crate::interp::telemetry::stage_read,
    );
    let mut budget = Budget::start(Limits::default());
    let mut output = Vec::new();
    Builtin::Cut
        .run_text(
            &arguments
                .iter()
                .map(|arg| (*arg).to_owned())
                .collect::<Vec<_>>(),
            &mut reader,
            &mut budget,
            |part| {
                output.extend_from_slice(part);
                Ok(true)
            },
        )
        .expect("selected spans stream");
    assert_eq!(output, expected.as_bytes());
}

fn sorted(arguments: &[&str], input: &str) -> Result<String, CommandFailure> {
    let mut reader = PipeReader::from_bytes(
        input.as_bytes().to_vec(),
        None,
        crate::interp::telemetry::stage_read,
    );
    let mut budget = Budget::start(Limits::default());
    let mut output = Vec::new();
    Builtin::Sort.run_text(
        &arguments
            .iter()
            .map(|arg| (*arg).to_owned())
            .collect::<Vec<_>>(),
        &mut reader,
        &mut budget,
        |part| {
            output.extend_from_slice(part);
            Ok(true)
        },
    )?;
    Ok(String::from_utf8(output).expect("sort emits text"))
}

#[test]
fn streaming_sort_orders_text_lexicographically() {
    assert_eq!(
        sorted(&[], "pear\napple\nfig\n").expect("sort"),
        "apple\nfig\npear\n"
    );
    assert_eq!(sorted(&[], "b\na").expect("sort"), "a\nb\n");
}

#[test]
fn streaming_sort_orders_numeric_keys_before_reversing() {
    assert_eq!(
        sorted(&["-n"], "10\n9\n100\n").expect("sort"),
        "9\n10\n100\n"
    );
    assert_eq!(sorted(&[], "10\n9\n100\n").expect("sort"), "10\n100\n9\n");
}

#[test]
fn streaming_sort_reverse_and_unique_compose() {
    assert_eq!(sorted(&["-r"], "a\nc\nb\n").expect("sort"), "c\nb\na\n");
    assert_eq!(sorted(&["-u"], "b\na\nb\n").expect("sort"), "a\nb\n");
    assert_eq!(
        sorted(&["-n", "-r", "-u"], "2\n1\n2\n").expect("sort"),
        "2\n1\n"
    );
}

#[test]
fn streaming_sort_unique_keeps_the_first_line_of_each_equal_key() {
    assert_eq!(
        sorted(&["-nu"], "3 pears\n3 apples\n10 figs\n").expect("sort"),
        "3 pears\n10 figs\n"
    );
    assert_eq!(sorted(&["-nu"], "1\n01\n").expect("sort"), "1\n");
    assert_eq!(
        sorted(&["-rnu"], "3 pears\n3 apples\n10 figs\n").expect("sort"),
        "10 figs\n3 pears\n"
    );
}

#[test]
fn streaming_sort_keys_numeric_lines_by_their_leading_number() {
    assert_eq!(sorted(&["-n"], "10 b\n9 a\n").expect("sort"), "9 a\n10 b\n");
    assert_eq!(
        sorted(&["-rn"], "3 b\n10 c\n1 a\n").expect("sort"),
        "10 c\n3 b\n1 a\n"
    );
    assert_eq!(
        sorted(&["-n"], "  7 x\n-2.5 y\n.5 z\n").expect("sort"),
        "-2.5 y\n.5 z\n  7 x\n"
    );
}

#[test]
fn streaming_sort_keys_lines_without_a_leading_number_as_zero() {
    assert_eq!(
        sorted(&["-n"], "5\nnan\n-3\nNaN\n1\n+9 apple\n").expect("sort"),
        "-3\n+9 apple\nNaN\nnan\n1\n5\n"
    );
}

#[test]
fn streaming_sort_breaks_numeric_ties_on_whole_line_bytes_before_reversing() {
    assert_eq!(sorted(&["-n"], "1\n01\n").expect("sort"), "01\n1\n");
    assert_eq!(sorted(&["-n"], "01\n1\n").expect("sort"), "01\n1\n");
    assert_eq!(sorted(&["-rn"], "1\n01\n").expect("sort"), "1\n01\n");
    assert_eq!(sorted(&["-rn"], "01\n1\n").expect("sort"), "1\n01\n");
}

#[test]
fn streaming_sort_places_underflowing_decimals_by_value_not_as_zero() {
    let tiny = format!("0.{}1", "0".repeat(323));
    let negative_tiny = format!("-{tiny}");
    let input = format!("{tiny}\nnan\n-1\n{negative_tiny}\n");
    assert_eq!(
        sorted(&["-n"], &input).expect("sort"),
        format!("-1\n{negative_tiny}\nnan\n{tiny}\n")
    );
}

#[test]
fn streaming_sort_keeps_integers_beyond_f64_precision_in_numeric_order() {
    let input = "09007199254740993\n9007199254740992\n";
    assert_eq!(
        sorted(&["-n"], input).expect("sort"),
        "9007199254740992\n09007199254740993\n"
    );
    assert_eq!(
        sorted(&["-rn"], input).expect("sort"),
        "09007199254740993\n9007199254740992\n"
    );
}

#[test]
fn streaming_sort_refuses_unsupported_flags() {
    let failure = sorted(&["-k", "2"], "a\n").expect_err("key sorting is unsupported");
    assert!(matches!(failure, CommandFailure::Status { message, .. } if message.contains("-k")));
}

#[test]
fn sorted_lines_hold_their_charges_until_the_command_finishes() {
    let entry = 2 + size_of::<(Vec<u8>, dekopon_process::RetainedBytes)>() as u64;
    let mut budget = Budget::start(Limits {
        max_value_bytes: 2 * entry - 1,
        ..Limits::default()
    });
    let mut reader = PipeReader::from_bytes(
        b"a\nb\n".to_vec(),
        None,
        crate::interp::telemetry::stage_read,
    );
    let failure = Builtin::Sort
        .run_text(&[], &mut reader, &mut budget, |_| Ok(true))
        .expect_err("two retained two-byte entries do not fit one byte short of their charge");
    assert!(matches!(
        failure,
        CommandFailure::Fatal(FatalError::Limit(LimitExceeded::ValueBytes { .. }))
    ));
    let mut reader = PipeReader::from_bytes(
        b"a\nb\n".to_vec(),
        None,
        crate::interp::telemetry::stage_read,
    );
    let mut budget = Budget::start(Limits {
        max_value_bytes: 2 * entry,
        ..Limits::default()
    });
    for _ in 0..2 {
        assert_eq!(
            Builtin::Sort
                .run_text(&[], &mut reader, &mut budget, |_| Ok(true))
                .expect("retained bytes are refunded"),
            ExitCode::SUCCESS
        );
        reader = PipeReader::from_bytes(
            b"a\nb\n".to_vec(),
            None,
            crate::interp::telemetry::stage_read,
        );
    }
}

#[test]
fn uniq_count_of_empty_input_prints_nothing() {
    let mut reader = PipeReader::from_bytes(Vec::new(), None, crate::interp::telemetry::stage_read);
    let mut budget = Budget::start(Limits::default());
    let mut output = Vec::new();
    let status = Builtin::Uniq
        .run_text(&["-c".to_owned()], &mut reader, &mut budget, |part| {
            output.extend_from_slice(part);
            Ok(true)
        })
        .expect("uniq runs");
    assert_eq!(status, ExitCode::SUCCESS);
    assert!(output.is_empty(), "{output:?}");
}
