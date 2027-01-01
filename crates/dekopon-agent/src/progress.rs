use std::time::Duration;

use dekopon_model::{ModelText, error::InferenceError};
use dekopon_process::ExitCode;
use dekopon_shell::Arg;

use crate::prompt::PromptError;

pub(crate) const STREAMED_TEXT_BOUND_BYTES: usize = 8 * 1024;
pub const FOLLOW_ACTIVITY_DELAY: Duration = Duration::from_secs(3);

const MAX_COMMAND_WORD_CHARS: usize = 32;
pub const MAX_COMMAND_LINE_CHARS: usize = 500;
const MAX_NOTE_CHARS: usize = 100;
const MAX_STEP_COMMAND_CHARS: usize = 150;
const NOTE_FORMAT_CHARACTERS: &[char] = &[
    '\u{200b}', '\u{200c}', '\u{200d}', '\u{200e}', '\u{200f}', '\u{202a}', '\u{202b}', '\u{202c}',
    '\u{202d}', '\u{202e}', '\u{2060}', '\u{2061}', '\u{2062}', '\u{2063}', '\u{2064}', '\u{2066}',
    '\u{2067}', '\u{2068}', '\u{2069}', '\u{feff}',
];

#[derive(Clone, Debug)]
pub enum ProgressEvent {
    Started {
        agent: String,
        max_steps: u32,
    },
    ModelStep {
        step: u32,
        of: u32,
    },
    Retrying {
        deadline: tokio::time::Instant,
    },
    RetryAnswered,
    Steered {
        step: u32,
    },
    Note {
        text: ProgressNote,
        eta: Option<Duration>,
    },
    TextDelta {
        step: u32,
        text: ModelText,
        cumulative_chars: usize,
    },
    Answered {
        step: u32,
        tool_calls: u32,
        duration: Duration,
        first_delta: Option<Duration>,
    },
    ToolStarted {
        id: CallId,
        word: CommandWord,
        line: CommandLine,
        argument_count: u32,
        calls_used: u32,
        calls_max: u32,
    },
    ToolFinished {
        id: CallId,
        word: CommandWord,
        outcome: ToolOutcome,
        exit: Option<ExitCode>,
        duration: Duration,
    },
    StepStarted {
        remark: Option<ProgressNote>,
        doing: Option<ProgressNote>,
        command: Option<StepCommand>,
    },
    StepFinished {
        outcome: StepOutcome,
    },
    Attachment {
        index: u32,
        media_type: String,
        bytes: u64,
    },
    KeepAlive {
        elapsed: Duration,
        count: u32,
    },
    Cancelled {
        by: CancelSource,
    },
    Failed {
        class: FailureClass,
    },
    Finished {
        models: Vec<String>,
        outcome: SessionOutcome,
        elapsed: Duration,
        steps: u32,
        tool_calls: u32,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommandWord(String);

impl CommandWord {
    pub(crate) fn new(word: &str) -> Self {
        let mut bounded: String = word.chars().take(MAX_COMMAND_WORD_CHARS).collect();
        if word.chars().nth(MAX_COMMAND_WORD_CHARS).is_some() {
            bounded.push('…');
        }
        Self(bounded)
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CallId(u32);

impl CallId {
    pub(crate) const fn new(number: u32) -> Self {
        Self(number)
    }

    #[must_use]
    pub const fn get(self) -> u32 {
        self.0
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommandLine(String);

impl CommandLine {
    pub(crate) fn new(word: &str, argv: &[Arg]) -> Self {
        let mut line: String = word.chars().take(MAX_COMMAND_LINE_CHARS + 1).collect();
        let mut length = line.chars().count();
        for arg in argv {
            if length > MAX_COMMAND_LINE_CHARS {
                break;
            }
            let text = match arg {
                Arg::Text(text) => quoted(text),
                Arg::Asset(number) => number.to_string(),
            };
            line.push(' ');
            line.extend(text.chars().take(MAX_COMMAND_LINE_CHARS + 1));
            length = line.chars().count();
        }
        if let Some((cut, _)) = line.char_indices().nth(MAX_COMMAND_LINE_CHARS) {
            line.truncate(cut);
            line.push('…');
        }
        Self(line)
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

fn quoted(text: &str) -> String {
    let plain =
        |character: char| character.is_ascii_alphanumeric() || "_-./:=@%+,".contains(character);
    if !text.is_empty() && text.chars().all(plain) {
        return text.chars().take(MAX_COMMAND_LINE_CHARS + 1).collect();
    }
    let shown: String = text.chars().take(MAX_COMMAND_LINE_CHARS + 1).collect();
    format!("'{}'", shown.replace('\'', "'\\''"))
}

// Unlike a note it keeps `<`, `>` and `@`, so a driver escapes it wherever the chat reads markup.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StepCommand(String);

impl StepCommand {
    #[must_use]
    pub fn of(script: &str) -> Option<Self> {
        let mut lines = script
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty());
        let first = lines.find(|line| !line.starts_with('#'))?;
        let more = lines.count();
        let mut shown: String = first
            .chars()
            .take(MAX_STEP_COMMAND_CHARS)
            .map(|character| {
                if character.is_control() {
                    ' '
                } else {
                    character
                }
            })
            .collect();
        if first.chars().nth(MAX_STEP_COMMAND_CHARS).is_some() {
            shown.pop();
            shown.push('…');
        }
        match more {
            0 => {}
            1 => shown.push_str(" +1 line"),
            more => shown.push_str(&format!(" +{more} lines")),
        }
        Some(Self(shown))
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProgressNote {
    text: String,
    checklist: Option<String>,
}

impl ProgressNote {
    const PLAN: &str = "plan:";

    pub(crate) fn new(raw: &str) -> Option<Self> {
        let note = Self::cleaned(raw);
        (!note.text.is_empty()).then_some(note)
    }

    #[must_use]
    pub fn checklist(&self) -> Option<&str> {
        self.checklist.as_deref()
    }

    #[must_use]
    pub fn checklist_titles(&self) -> Option<impl Iterator<Item = String> + '_> {
        Some(
            self.checklist()?
                .split('|')
                .map(|title| Self::clip(title.trim().to_owned())),
        )
    }

    fn clip(mut text: String) -> String {
        if let Some((cut, _)) = text.char_indices().nth(MAX_NOTE_CHARS) {
            text.truncate(text[..cut].trim_end().len());
            text.push('…');
        }
        text
    }

    #[must_use]
    pub fn working(model: &str) -> Self {
        Self::cleaned(&format!("{model} is working on it"))
    }

    fn cleaned(raw: &str) -> Self {
        let mut text = String::new();
        let mut count = 0;
        let mut separator = false;
        for character in raw.chars() {
            if matches!(character, '<' | '>' | '@' | '[' | ']' | '`')
                || NOTE_FORMAT_CHARACTERS.contains(&character)
            {
                continue;
            }
            if character.is_whitespace() || character.is_control() {
                separator = !text.is_empty();
                continue;
            }
            if separator {
                text.push(' ');
                count += 1;
            }
            text.push(character);
            count += 1;
            if count > MAX_NOTE_CHARS && !text.starts_with(Self::PLAN) {
                break;
            }
            separator = false;
        }
        let checklist = text
            .strip_prefix(Self::PLAN)
            .map(|plan| plan.trim_start().to_owned());
        Self {
            text: Self::clip(text),
            checklist,
        }
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.text
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ToolOutcome {
    Succeeded,
    Denied,
    Failed,
    Cancelled,
}

impl ToolOutcome {
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Succeeded => "succeeded",
            Self::Denied => "denied",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StepOutcome {
    Finished,
    Stopped,
    TimedOut,
    Refused,
}

impl StepOutcome {
    pub(crate) fn of(exit: ExitCode, stopped: bool) -> Self {
        if stopped {
            return Self::Stopped;
        }
        match exit {
            ExitCode::CANCELLED => Self::Stopped,
            ExitCode::TIMEOUT => Self::TimedOut,
            ExitCode::DENIED => Self::Refused,
            ExitCode::XargsStopped | ExitCode::Code(_) => Self::Finished,
        }
    }

    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Finished => "finished",
            Self::Stopped => "stopped",
            Self::TimedOut => "timed-out",
            Self::Refused => "refused",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FailureClass {
    StepBudget,
    Model,
    Internal,
}

impl FailureClass {
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::StepBudget => "step-budget",
            Self::Model => "model",
            Self::Internal => "internal",
        }
    }

    #[must_use]
    pub fn of(error: &PromptError) -> Option<Self> {
        match error {
            PromptError::Cancelled
            | PromptError::Model(InferenceError::Cancelled | InferenceError::OverBudget(_))
            | PromptError::OutOfTokens(_)
            | PromptError::OutOfTime { .. } => None,
            PromptError::MaxSteps { .. } => Some(Self::StepBudget),
            PromptError::IncompatibleHistory
            | PromptError::ZeroSteps
            | PromptError::Model(InferenceError::Unsaved(_)) => Some(Self::Internal),
            PromptError::Model(_)
            | PromptError::UnknownTool(_)
            | PromptError::TooManyToolCalls { .. }
            | PromptError::EmptyToolCallId
            | PromptError::InvalidArguments { .. }
            | PromptError::ArgumentsNotObject { .. }
            | PromptError::AgentConfigArgumentsNotEmpty { .. }
            | PromptError::DeclineReplyArgumentsNotEmpty { .. }
            | PromptError::DropReplyArgumentsNotEmpty { .. }
            | PromptError::InvalidBash(_)
            | PromptError::UnknownSkill
            | PromptError::UnknownSkillResource
            | PromptError::MissingAssetId { .. }
            | PromptError::InvalidListenRequest { .. }
            | PromptError::MissingSkillName { .. }
            | PromptError::UnexpectedSkillArguments { .. }
            | PromptError::InvalidSuggestion { .. }
            | PromptError::UnreportedCapabilityWork
            | PromptError::EmptyAnswer => Some(Self::Model),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SessionOutcome {
    Answered,
    Declined,
}

impl SessionOutcome {
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Answered => "answered",
            Self::Declined => "declined",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CancelVia {
    NativeStop,
    Button,
    StopReply,
    MainBox,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BudgetLimit {
    WallClock,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CancelSource {
    User { via: CancelVia },
    Operator,
    Restart,
    Budget { limit: BudgetLimit },
}

// Synchronous so a sink never slows the session: an implementation never blocks, awaits or fails.
pub trait ProgressSink: Send + Sync {
    fn emit(&self, event: ProgressEvent);

    fn note(&self, text: ProgressNote, eta: Option<Duration>) -> Option<String> {
        self.emit(ProgressEvent::Note { text, eta });
        None
    }

    fn text_overflow(&self, _step: u32, _delta: &ModelText, _cumulative: &ModelText) {}

    fn work_started(&self) {}

    fn child_started(&self, _model: &str) {}

    fn child_answered(&self, _upstream: &str) {}

    fn helper_model(&self, _duration: Duration) {}

    fn tool_ended(&self, _outcome: dekopon_core::SpanOutcome) {}

    fn commands(&self, _summary: dekopon_shell::CommandSummary) {}

    fn tools_done(&self) {}
}

#[cfg(test)]
mod tests {
    use dekopon_model::error::InferenceError;

    use dekopon_shell::Arg;

    use super::{
        CommandLine, CommandWord, FailureClass, MAX_COMMAND_LINE_CHARS, MAX_COMMAND_WORD_CHARS,
        ProgressNote, StepCommand,
    };
    use crate::prompt::PromptError;

    #[test]
    fn a_step_shows_its_first_command_as_written_and_counts_the_lines_after_it() {
        let whole = "x".repeat(150);
        let cut = format!("{}…", "x".repeat(149));
        for (script, shown) in [
            ("gh pr view 12", Some("gh pr view 12")),
            ("rg '<@U123>' `pwd`\n", Some("rg '<@U123>' `pwd`")),
            ("rg\ta", Some("rg a")),
            ("\n# why\n  ls -l\n\ncat a\n", Some("ls -l +1 line")),
            ("a\nb\nc\nd", Some("a +3 lines")),
            (&whole, Some(whole.as_str())),
            (&"x".repeat(400), Some(cut.as_str())),
            ("# nothing\n\n", None),
        ] {
            let command = StepCommand::of(script);
            assert_eq!(command.as_ref().map(StepCommand::as_str), shown);
        }
    }

    #[test]
    fn a_note_deletes_mention_and_markdown_delimiters() {
        assert_eq!(
            ProgressNote::new("<!channel> ping @here [x](https://e.example)")
                .unwrap()
                .as_str(),
            "!channel ping here x(https://e.example)"
        );
        assert_eq!(ProgressNote::new("`code`").unwrap().as_str(), "code");
    }

    #[test]
    fn a_note_deletes_format_characters() {
        assert_eq!(ProgressNote::new("a\u{202e}b").unwrap().as_str(), "ab");
    }

    #[test]
    fn a_note_collapses_whitespace_and_controls_between_kept_characters() {
        assert_eq!(
            ProgressNote::new("a\n\tb \u{7}  c").unwrap().as_str(),
            "a b c"
        );
    }

    #[test]
    fn a_long_note_is_cut_by_characters_with_a_marker() {
        let note = ProgressNote::new(&"あ".repeat(150)).unwrap();
        assert_eq!(note.as_str().chars().count(), 101);
        assert!(note.as_str().ends_with('…'));
    }

    #[test]
    fn checklist_titles_are_cleaned_and_clipped_independently_of_the_plain_note() {
        let exact = "é".repeat(100);
        let note = ProgressNote::new(&format!(
            "  [plan]: {exact} | {exact}x |\r\n<@> | `done` | 2"
        ))
        .unwrap();
        assert_eq!(note.as_str(), format!("plan: {}…", "é".repeat(94)));
        assert_eq!(
            note.checklist_titles().unwrap().collect::<Vec<_>>(),
            [exact.as_str(), &format!("{exact}…"), "", "done", "2"]
        );
    }

    #[test]
    fn a_note_empty_after_cleaning_is_absent() {
        assert_eq!(ProgressNote::new("  <@>  "), None);
    }

    #[test]
    fn a_command_word_past_the_rendering_bound_is_marked_rather_than_refused() {
        let word = "a".repeat(MAX_COMMAND_WORD_CHARS + 8);

        let bounded = CommandWord::new(&word);

        assert_eq!(
            bounded.as_str().chars().count(),
            MAX_COMMAND_WORD_CHARS + 1,
            "a bounded word keeps the ceiling plus the marker"
        );
        assert!(
            bounded.as_str().ends_with('…'),
            "a truncated word says so: {}",
            bounded.as_str()
        );
    }

    #[test]
    fn a_command_line_quotes_its_arguments_again_and_is_cut_at_its_limit() {
        let line = |args: &[&str]| {
            let argv: Vec<_> = args
                .iter()
                .map(|arg| Arg::Text((*arg).to_owned()))
                .collect();
            CommandLine::new("gh", &argv).as_str().to_owned()
        };
        assert_eq!(
            line(&["pr", "comment", "12", "--body", "it's in", ""]),
            r"gh pr comment 12 --body 'it'\''s in' ''"
        );
        let whole = line(&[&"é".repeat(MAX_COMMAND_LINE_CHARS - 5)]);
        assert_eq!(whole.chars().count(), MAX_COMMAND_LINE_CHARS);
        assert!(!whole.ends_with('…'), "{whole}");
        let cut = line(&[&"é".repeat(MAX_COMMAND_LINE_CHARS), "--more"]);
        assert_eq!(cut.chars().count(), MAX_COMMAND_LINE_CHARS + 1);
        assert!(cut.ends_with('…'), "{cut}");
    }

    #[test]
    fn a_word_inside_the_bound_is_carried_verbatim() {
        assert_eq!(CommandWord::new("gh").as_str(), "gh");
    }

    #[test]
    fn a_cancellation_is_an_outcome_rather_than_a_failure_class() {
        assert_eq!(FailureClass::of(&PromptError::Cancelled), None);
        assert_eq!(
            FailureClass::of(&PromptError::Model(InferenceError::Cancelled)),
            None,
            "an interrupted stream is the session being stopped, not the model failing"
        );
    }

    #[test]
    fn the_step_ceiling_and_a_broken_model_are_told_apart() {
        assert_eq!(
            FailureClass::of(&PromptError::MaxSteps { maximum: 8 }),
            Some(FailureClass::StepBudget)
        );
        assert_eq!(
            FailureClass::of(&PromptError::Model(InferenceError::Protocol(
                dekopon_model::error::ProtocolFailure::NoChoices
            ))),
            Some(FailureClass::Model)
        );
        assert_eq!(
            FailureClass::of(&PromptError::ZeroSteps),
            Some(FailureClass::Internal),
            "a zero-step session is the embedder asking for something impossible"
        );
    }

    #[test]
    fn a_budget_refusal_is_not_a_failure() {
        let refusal = dekopon_model_token_governor::Refusal {
            owner: dekopon_model_token_governor::BudgetOwner::Agent("gylmar".parse().unwrap()),
            meter: dekopon_model_token_governor::MeterKind::Credit,
            limit: dekopon_model_token_governor::Tokens(10),
            remaining: 0,
            requested: dekopon_model_token_governor::Tokens(5),
            retry: dekopon_model_token_governor::Retry::Never,
        };
        assert_eq!(
            FailureClass::of(&PromptError::Model(InferenceError::OverBudget(refusal))),
            None
        );
    }
}
