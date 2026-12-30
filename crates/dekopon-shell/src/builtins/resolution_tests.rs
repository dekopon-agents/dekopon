use parking_lot::Mutex;
use std::{
    collections::BTreeSet,
    sync::atomic::{AtomicUsize, Ordering},
};

use crate::{CapabilityCallResult, CapabilityInvoker, in_place::Interpreter};
use dekopon_process::ExitCode;
use dekopon_process::Limits;

use super::{Resolution, resolve};

#[derive(Default)]
struct Session {
    granted_lists: AtomicUsize,
    word_lists: AtomicUsize,
    invoked: Mutex<Vec<String>>,
}

impl CapabilityInvoker for Session {
    fn granted(&self) -> Vec<String> {
        self.granted_lists.fetch_add(1, Ordering::Relaxed);
        vec!["cli-probe.upper".to_owned(), "wikipedia_page".to_owned()]
    }

    fn is_granted(&self, capability: &str) -> bool {
        matches!(capability, "cli-probe.upper" | "wikipedia_page")
    }

    fn command_words(&self) -> Vec<String> {
        self.word_lists.fetch_add(1, Ordering::Relaxed);
        vec!["probe".to_owned()]
    }

    fn has_command_word(&self, word: &str) -> bool {
        word == "probe"
    }

    fn invoke(
        &self,
        proposal: crate::CommandProposal,
        streams: crate::Streams,
        _tree: &dekopon_process::TreeContext,
    ) -> CapabilityCallResult {
        let capability = proposal.capability;
        let input = proposal.input;
        let secret_use = proposal.secret_use;
        if secret_use.is_some() {
            return crate::secret_use_unsupported();
        }
        self.invoked.lock().push(capability);
        streams.reply(&input)
    }
}

struct Words(&'static [&'static str]);

impl CapabilityInvoker for Words {
    fn granted(&self) -> Vec<String> {
        Vec::new()
    }

    fn command_words(&self) -> Vec<String> {
        self.0.iter().map(|word| (*word).to_owned()).collect()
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
        CapabilityCallResult::NotFound
    }
}

#[test]
fn resolution_follows_the_documented_priority_order() {
    let mut functions = BTreeSet::new();
    functions.insert("greet".to_owned());
    let session = Session::default();

    assert!(matches!(
        resolve("eval", &functions, &session),
        Resolution::Rejected(_)
    ));
    assert!(matches!(
        resolve("greet", &functions, &session),
        Resolution::Function
    ));
    assert!(matches!(
        resolve("jq", &functions, &session),
        Resolution::Builtin(_)
    ));
    assert!(matches!(
        resolve("probe", &functions, &session),
        Resolution::ProviderCommand
    ));
    assert!(matches!(
        resolve("unknown", &functions, &session),
        Resolution::NotFound
    ));
}

#[test]
fn a_granted_capability_identifier_is_not_a_command_word() {
    let functions = BTreeSet::new();
    let session = Session::default();
    for word in ["wikipedia_page", "cli-probe.upper", "cli-probe.count"] {
        assert!(
            matches!(resolve(word, &functions, &session), Resolution::NotFound),
            "{word} resolved to something other than command not found"
        );
    }
}

#[test]
fn a_capability_shaped_word_exits_127_with_the_ordinary_not_found_message() {
    let session = Session::default();
    for (script, word) in [
        ("wikipedia_page --title x", "wikipedia_page"),
        ("cli-probe.upper --text x", "cli-probe.upper"),
    ] {
        let outcome =
            Interpreter::new(Limits::default(), crate::test_threads()).run(script, &session);
        assert_eq!(outcome.exit_code, ExitCode::NOT_FOUND, "{script}");
        assert_eq!(
            outcome.output,
            format!("dekopon-shell: {word}: command not found"),
            "{script}"
        );
        assert_eq!(outcome.capability_calls, 0, "{script}");
    }
    assert!(
        session.invoked.lock().is_empty(),
        "a capability identifier typed as a command reached invoke"
    );
}

#[test]
fn resolution_asks_membership_instead_of_materializing_a_list_per_command() {
    let session = Session::default();
    let functions = BTreeSet::new();
    for word in ["probe", "wikipedia_page", "cli-probe.upper", "unknown"] {
        let _resolution = resolve(word, &functions, &session);
    }
    assert_eq!(session.granted_lists.load(Ordering::Relaxed), 0);
    assert_eq!(session.word_lists.load(Ordering::Relaxed), 0);
}

#[test]
fn the_default_membership_query_answers_from_the_list() {
    let functions = BTreeSet::new();
    let words = Words(&["probe"]);
    assert!(matches!(
        resolve("probe", &functions, &words),
        Resolution::ProviderCommand
    ));
    assert!(matches!(
        resolve("prob", &functions, &words),
        Resolution::NotFound
    ));
}

#[test]
fn a_builtin_wins_over_a_provider_word_and_a_function_over_both() {
    let mut functions = BTreeSet::new();
    let words = Words(&["jq", "probe"]);
    assert!(matches!(
        resolve("jq", &functions, &words),
        Resolution::Builtin(_)
    ));
    functions.insert("jq".to_owned());
    functions.insert("probe".to_owned());
    assert!(matches!(
        resolve("jq", &functions, &words),
        Resolution::Function
    ));
    assert!(matches!(
        resolve("probe", &functions, &words),
        Resolution::Function
    ));
}

#[cfg(test)]
mod reserved {
    use std::collections::BTreeSet;

    use crate::{
        builtins::{self, ControlWord, RejectedCommand},
        parser::RESERVED_WORDS,
    };

    #[test]
    fn detached_jobs_have_builtins_and_no_stale_job_control_refusals() {
        let names = builtins::names();
        for name in ["wait", "jobs", "kill"] {
            assert!(names.contains(&name));
            assert!(RejectedCommand::lookup(name).is_none());
        }
        for name in ["fg", "bg", "trap"] {
            let reason = RejectedCommand::lookup(name).unwrap().reason();
            assert!(!reason.contains("job control"));
        }
    }

    #[test]
    fn the_reserved_list_matches_the_shells_own_tables() {
        let live = builtins::names()
            .into_iter()
            .chain(ControlWord::ALL.iter().map(|word| word.name()))
            .chain(RejectedCommand::ALL.iter().map(|word| word.name()))
            .chain(RESERVED_WORDS.iter().copied())
            .collect::<BTreeSet<_>>();
        let declared = dekopon_core::RESERVED_COMMAND_WORDS
            .iter()
            .copied()
            .collect::<BTreeSet<_>>();

        let missing = live.difference(&declared).collect::<Vec<_>>();
        assert!(
            missing.is_empty(),
            "dekopon_core::RESERVED_COMMAND_WORDS is missing {missing:?}; a provider could claim \
             one and be silently shadowed"
        );
        let stale = declared.difference(&live).collect::<Vec<_>>();
        assert!(
            stale.is_empty(),
            "dekopon_core::RESERVED_COMMAND_WORDS reserves {stale:?}, which no table owns; a \
             provider that should be able to claim one cannot"
        );
    }
}

#[test]
fn command_v_branches_on_the_sessions_words_without_invoking_them() {
    let script = "if command -v probe >/dev/null 2>&1; then echo yes; else echo no; fi";
    for (words, expected) in [(Words(&["probe"]), "yes"), (Words(&[]), "no")] {
        let outcome =
            Interpreter::new(Limits::default(), crate::test_threads()).run(script, &words);
        assert_eq!(outcome.output, expected);
        assert_eq!(outcome.exit_code, ExitCode::SUCCESS);
        assert_eq!(outcome.capability_calls, 0);
    }
}

#[test]
fn discovery_reports_runnable_words_without_spending_calls() {
    let session = Session::default();
    for (script, expected, status) in [
        ("command -v probe", "probe", 0),
        ("command -v nosuch", "", 1),
        ("command -v echo nosuch", "echo", 0),
        ("command -v trap", "", 1),
        (
            "type -t '!' '{' '}' '[[' ']]'",
            "keyword\nkeyword\nkeyword\nkeyword\nkeyword",
            0,
        ),
        (
            "command -v eval exec export bg fg select function cli-probe.upper",
            "",
            1,
        ),
        (
            "f() { :; }; command -v if read set f tr nl command type",
            "if\nread\nset\nf\ntr\nnl\ncommand\ntype",
            0,
        ),
        (
            "echo() { :; }; type echo set if probe",
            "echo is a function\nset is a shell builtin\nif is a shell keyword\nprobe is a command granted here",
            0,
        ),
        (
            "echo() { :; }; type -t echo read if probe",
            "function\nbuiltin\nkeyword\nfile",
            0,
        ),
        (
            "type -t trap eval exec export bg fg select function nosuch",
            "",
            1,
        ),
        ("type -t echo nosuch", "builtin", 1),
        ("type echo nosuch 2>/dev/null", "echo is a shell builtin", 1),
        ("type nosuch >/dev/null", "type: nosuch: not found", 1),
        ("type trap 2>/dev/null", "", 1),
    ] {
        let outcome =
            Interpreter::new(Limits::default(), crate::test_threads()).run(script, &session);
        assert_eq!(outcome.output, expected, "{script}");
        assert_eq!(outcome.exit_code.get(), status, "{script}");
        assert_eq!(outcome.capability_calls, 0, "{script}");
    }
    assert!(session.invoked.lock().is_empty());
}
