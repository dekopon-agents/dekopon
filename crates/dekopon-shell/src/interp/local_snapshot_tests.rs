use dekopon_process::{CallBudget, ExitCode, Limits, TreeContext};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use super::{Binding, Evaluator, Frame, ShellOptions, StatusOrigin, telemetry};
use crate::{
    CapabilityCallResult, CapabilityInvoker, CommandProposal,
    limits::{Budget, OutputBuffer},
    pipe,
};

struct NoCalls;

impl CapabilityInvoker for NoCalls {
    fn granted(&self) -> Vec<String> {
        Vec::new()
    }

    fn invoke(
        &self,
        _proposal: CommandProposal,
        _streams: crate::Streams,
        _tree: &dekopon_process::TreeContext,
    ) -> CapabilityCallResult {
        crate::secret_use_unsupported()
    }
}

#[test]
fn local_assignment_and_restore_keep_snapshot_globals_shared() {
    let limits = Limits::default();
    let invoker = NoCalls;
    let mut parent = Evaluator {
        script: Arc::default(),
        nesting: super::nesting::Nesting::root(),
        invoker: &invoker,
        budget: Budget::start_tree(
            limits,
            TreeContext::new(limits, CallBudget::new(1), crate::test_threads()),
        ),
        limits,
        output: OutputBuffer::new(&limits),
        globals: Arc::new(BTreeMap::from([(
            "big".into(),
            Binding::Scalar("x".repeat(64 * 1024)),
        )])),
        frames: vec![Frame {
            kind: super::FrameKind::Function,
            locals: BTreeMap::from([("n".into(), Some(Binding::Scalar("0".to_owned())))]),
            positional: Some(Vec::new()),
        }],
        functions: BTreeMap::new(),
        function_names: BTreeSet::new(),
        buffers: Arc::new(BTreeMap::new()),
        captures: Vec::new(),
        active_buffer: None,
        discard_capture_depth: None,
        diagnostics_depth: None,
        script_stdin: false,
        stdin: Vec::new(),
        stdout: None,
        reader_gone: false,
        stdout_redirected: false,
        options: ShellOptions::default(),
        testing_status: 0,
        loop_depth: 0,
        status_origin: StatusOrigin::Checked,
        stderr_capture: Vec::new(),
        counters: telemetry::ScriptCounters::default(),
        last_status: dekopon_process::ExitCode::SUCCESS,
        last_substitution_status: (dekopon_process::ExitCode::SUCCESS, None),
        jobs: crate::job::ScriptJobs::default(),
        stopped_calls: Vec::new(),
        failures: Default::default(),
    };
    let (writer, _reader) = pipe::pipe(
        None,
        None,
        crate::interp::telemetry::stage_read,
        crate::interp::telemetry::stage_write,
    );
    let mut snapshot = parent.snapshot(writer);
    assert!(Arc::ptr_eq(&parent.globals, &snapshot.globals));
    let mut saved = None;
    snapshot
        .assign_prefix("n", "1".to_owned(), &mut saved)
        .expect("local assign");
    assert!(Arc::ptr_eq(&parent.globals, &snapshot.globals));
    snapshot.restore_all(saved);
    assert!(Arc::ptr_eq(&parent.globals, &snapshot.globals));
}

#[test]
fn an_unknown_word_runs_its_fallback_only_when_a_thread_can_check_it() {
    let threads = crate::test_threads_up_to(1);
    let held = threads.reserve::<1>().unwrap();
    let shell = crate::in_place::Interpreter::new(Limits::default(), threads);
    let script = "nosuchword || { echo status=$?; echo fallback; }; echo after";
    let busy = shell.run(script, &NoCalls);
    assert_eq!(busy.exit_code, ExitCode::TEMPORARY);
    assert_eq!(busy.capability_calls, 0);

    drop(held);
    let result = shell.run(script, &NoCalls);
    assert_eq!(result.exit_code, ExitCode::SUCCESS);
    assert_eq!(
        result.output,
        "dekopon-shell: nosuchword: command not found\nstatus=127\nfallback\nafter"
    );
    assert_eq!(result.capability_calls, 0);
}
