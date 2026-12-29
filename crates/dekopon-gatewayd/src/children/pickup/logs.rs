use std::num::NonZeroU64;

use dekopon_agent::prompt::{Limit, PromptError, PromptOutcome};
use dekopon_model::{error::InferenceError, model::ModelToolCall};

use super::*;

const REPLY: usize = 64 * 1024 - 1;
const CUT: &str = "\n[step cut at 64 KiB]";

#[derive(Debug, thiserror::Error)]
pub(crate) enum LogError {
    #[error(
        "no log for {0} under your current access. Choose a subagent you ran from `dekopon agent list`"
    )]
    Missing(HelperId),
    #[error("{0}. Check its work before starting again")]
    Lost(String),
}

#[derive(Serialize, Deserialize)]
pub(super) enum Ending {
    Completed,
    Stopped,
    TimedOut,
    Limited(String),
    Failed(String),
}

impl Ending {
    pub(super) fn of(outcome: &Result<PromptOutcome, PromptError>, child: &Subagent) -> Self {
        match outcome {
            Ok(answer) => match &answer.limit {
                None => Self::Completed,
                Some(Limit::Time { .. }) => Self::TimedOut,
                Some(limit @ (Limit::Steps { .. } | Limit::Tokens(_))) => {
                    Self::Limited(limit.to_string())
                }
            },
            Err(
                PromptError::OutOfTime { .. }
                | PromptError::Model(InferenceError::DeadlineExceeded),
            ) => Self::TimedOut,
            Err(PromptError::Cancelled | PromptError::Model(InferenceError::Cancelled)) => {
                if child.timed_out() {
                    Self::TimedOut
                } else {
                    Self::Stopped
                }
            }
            // Even the longest failure must leave room for the paging hint, a cut step and elapsed time.
            Err(error) => Self::Failed(dekopon_core::display_with_limit(error, REPLY - 256)),
        }
    }

    fn name(&self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::Stopped | Self::Limited(_) => "stopped",
            Self::TimedOut => "timed out",
            Self::Failed(_) => "failed",
        }
    }

    pub(super) fn detail(&self) -> &str {
        match self {
            Self::Completed | Self::Stopped | Self::TimedOut => "",
            Self::Limited(reason) | Self::Failed(reason) => reason,
        }
    }
}

enum Step<'a> {
    Message(&'a str),
    Words(&'a str),
    Exchange(&'a ModelToolCall, &'a str),
}

impl fmt::Display for Step<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Message(text) => write!(f, "message: {text}"),
            Self::Words(text) => f.write_str(text),
            Self::Exchange(call, result) => {
                write!(f, "$ {}\n   {result}", HelperRequest::command(call))
            }
        }
    }
}

pub(super) fn step_count(request: &HelperRequest) -> usize {
    steps(request.messages(), 0).count()
}

fn steps(messages: &[ModelMessage], from: usize) -> impl Iterator<Item = Step<'_>> {
    let start = messages[..from]
        .iter()
        .rposition(|message| !matches!(message, ModelMessage::ToolResults { .. }))
        .unwrap_or(0);
    let mut pending = [].iter();
    messages
        .iter()
        .enumerate()
        .skip(start)
        .filter_map(move |(index, message)| {
            let step = match message {
                ModelMessage::System { .. } | ModelMessage::Journal { .. } => None,
                ModelMessage::User { .. } => message.content().map(Step::Message),
                ModelMessage::Assistant { turn } => {
                    pending = turn.tool_calls.iter();
                    turn.content
                        .as_deref()
                        .filter(|text| !text.is_empty())
                        .map(Step::Words)
                }
                ModelMessage::ToolResults {
                    content,
                    tool_call_id,
                } => {
                    let call = pending.next()?;
                    (&call.id == tool_call_id).then_some(Step::Exchange(call, content))
                }
            };
            step.filter(|_| index >= from)
        })
}

#[derive(Default)]
pub(in crate::children) struct LiveLog {
    seen: usize,
    bytes: usize,
    lines: Vec<String>,
}

impl LiveLog {
    pub(in crate::children) fn update(&mut self, messages: &[ModelMessage]) {
        if self.bytes > Charge::PER_HELPER || self.seen >= messages.len() {
            return;
        }
        for step in steps(messages, self.seen) {
            let line = step.to_string();
            self.bytes += line.len();
            if self.bytes > Charge::PER_HELPER {
                self.lines.clear();
                break;
            }
            self.lines.push(line);
        }
        self.seen = messages.len();
    }
}

fn page(
    id: HelperId,
    before: Option<NonZeroU64>,
    steps: &[impl fmt::Display],
    footer: &str,
) -> String {
    let end = before.map_or(steps.len(), |n| {
        usize::try_from(n.get() - 1)
            .unwrap_or(usize::MAX)
            .min(steps.len())
    });
    let room = REPLY - footer.len();
    let mut rows = Vec::new();
    let mut used = 0;
    for index in (0..end).rev() {
        let row = format!("{}  {}\n", index + 1, steps[index]);
        if !rows.is_empty() && used + row.len() > room {
            break;
        }
        used += row.len();
        rows.push(row);
    }
    let mut hint = String::new();
    let mut omitted = end - rows.len();
    while let Some(row) = rows.last_mut() {
        if omitted != 0 {
            hint = format!(
                "steps 1 to {omitted} not shown; dekopon agent logs {id} --before {}\n",
                omitted + 1
            );
        }
        if used + hint.len() <= room {
            break;
        }
        if omitted + 1 == end {
            let keep = room - hint.len() - CUT.len() - 1;
            row.truncate(row.floor_char_boundary(keep));
            row.push_str(CUT);
            row.push('\n');
            break;
        }
        used -= row.len();
        rows.pop();
        omitted += 1;
    }
    for row in rows.iter().rev() {
        hint.push_str(row);
    }
    hint.push_str(footer);
    hint
}

impl Histories {
    pub(crate) fn list(&self, parent: &ParentCall, leg: &BrokerLeg) -> String {
        if let Some(viewer) = Viewer::of(parent) {
            let listing = self.summaries(&viewer, required_grant(leg).as_ref());
            if !listing.is_empty() {
                return listing;
            }
        }
        "No subagents of yours in this chat.".to_owned()
    }

    pub(crate) fn summaries(&self, viewer: &Viewer<'_>, required: Option<&GrantDigest>) -> String {
        let now = SystemTime::now();
        let records = self.records.lock();
        let mut visible: Vec<_> = records
            .values()
            .filter(|record| {
                record.fresh(now) && viewer.sees(record) && record.continuous(required)
            })
            .collect();
        visible.sort_unstable_by_key(|record| std::cmp::Reverse(record.identity.started));
        let mut listing = String::new();
        for record in visible {
            let (state, end) = match &record.phase {
                Phase::Live { .. } => ("running", now),
                Phase::Ended(saved) => (record.identity.state.ending().name(), saved.ended),
                Phase::Lost { ended, .. } => ("unavailable", *ended),
            };
            let spawn = &record.identity.spawn;
            let seconds = end
                .duration_since(record.identity.started)
                .unwrap_or_default()
                .as_secs();
            let starter = if record.identity.owner.subject == viewer.owner.subject {
                ""
            } else {
                "  (started by somebody else)"
            };
            let row = format!(
                "{}  {state:<10} {seconds} s   {}  {}{starter}\n",
                spawn.id,
                spawn.model,
                spawn.task.replace(crate::config::LINE_BREAKS, " ")
            );
            const MORE: &str = "older subagents not shown\n";
            if listing.len() + row.len() + MORE.len() > REPLY {
                listing.push_str(MORE);
                break;
            }
            listing.push_str(&row);
        }
        listing.pop();
        listing
    }

    pub(crate) fn logs(
        &self,
        parent: &ParentCall,
        leg: &BrokerLeg,
        id: HelperId,
        before: Option<NonZeroU64>,
    ) -> Result<String, LogError> {
        let viewer = Viewer::of(parent).ok_or(LogError::Missing(id))?;
        let required = required_grant(leg);
        let now = SystemTime::now();
        let records = self.records.lock();
        let record = records
            .get(&id)
            .filter(|r| r.fresh(now) && viewer.sees(r))
            .ok_or(LogError::Missing(id))?;
        let visible = |subject: &StateOwner, grant: &GrantDigest| {
            subject == &viewer.owner.subject
                && required.as_ref().is_none_or(|wanted| wanted == grant)
        };
        let current = visible(&record.identity.owner.subject, &record.identity.grant);
        let earlier = &record.identity.earlier;
        let mine = |run: &Run| visible(&run.subject, &run.grant);
        if !current && !earlier.iter().any(mine) {
            return Err(LogError::Missing(id));
        }
        let mut runs = earlier.iter();
        let mut include = |index: usize| {
            while runs.as_slice().first().is_some_and(|run| index >= run.end) {
                runs.next();
            }
            runs.as_slice().first().map_or(current, mine)
        };
        let started = record.identity.started;
        let seconds = |end: SystemTime| end.duration_since(started).unwrap_or_default().as_secs();
        let footer = |line: String| {
            if current {
                line
            } else {
                "end of your runs".to_owned()
            }
        };
        match &record.phase {
            Phase::Live { child, .. } => {
                let child = child.upgrade().ok_or(LogError::Missing(id))?;
                let log = child.log.lock();
                if log.bytes > Charge::PER_HELPER {
                    return Err(LogError::Lost(Unavailable::TooLarge.to_string()));
                }
                let lines: Vec<_> = log
                    .lines
                    .iter()
                    .enumerate()
                    .filter_map(|(i, line)| include(i).then_some(line))
                    .collect();
                drop(records);
                let status = footer(format!("running for {} s", seconds(now)));
                Ok(page(id, before, &lines, &status))
            }
            Phase::Ended(saved) => {
                let ending = record.identity.state.ending();
                let mut status = format!("{} after {} s", ending.name(), seconds(saved.ended));
                if !ending.detail().is_empty() {
                    status.push_str(": ");
                    status.push_str(ending.detail());
                }
                let lines: Vec<_> = steps(saved.request.messages(), 0)
                    .chain(
                        saved
                            .pending
                            .iter()
                            .map(|message| Step::Message(message.text())),
                    )
                    .enumerate()
                    .filter_map(|(i, line)| include(i).then_some(line))
                    .collect();
                Ok(page(id, before, &lines, &footer(status)))
            }
            Phase::Lost { reason, .. } => Err(LogError::Lost(reason.clone())),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_stop_that_won_stays_a_stop_after_the_deadline() {
        let running = Subagent::start("reviewer", Instant::now(), Duration::ZERO);
        running.child.stop();
        running
            .child
            .cancel(crate::children::subagent::CancelledBy::Deadline);
        assert!(matches!(
            Ending::of(&Err(PromptError::Cancelled), &running.child),
            Ending::Stopped
        ));
    }

    #[test]
    fn an_oversized_failure_leaves_room_to_page_back() {
        let running = Subagent::start("reviewer", Instant::now(), Duration::ZERO);
        let error = PromptError::UnknownTool("€".repeat(REPLY));
        let ending = Ending::of(&Err(error), &running.child);
        let footer = format!("failed after {} s: {}", u64::MAX, ending.detail());
        let reply = page(
            HelperId(u64::MAX),
            None,
            &["first", &"€".repeat(REPLY)],
            &footer,
        );
        assert!(reply.len() <= REPLY);
        assert!(reply.starts_with("steps 1 to 1 not shown;"));
        assert!(reply.contains("--before 2\n2  €"));
        assert!(reply.ends_with("€…[truncated]"));
    }

    #[test]
    fn following_before_returns_each_whole_step_once() {
        let steps: Vec<_> = (1..=64)
            .map(|i| format!("step {i} {}", "読".repeat(2000)))
            .collect();
        let mut before = None;
        let mut end = steps.len();
        let footer = "completed after 95 s";
        while end != 0 {
            let reply = page(HelperId(41), before, &steps, footer);
            assert!(reply.len() <= REPLY);
            let mut lines = reply.strip_suffix(footer).unwrap().lines().peekable();
            let omitted = if lines.peek().unwrap().starts_with("steps ") {
                let hint = lines.next().unwrap();
                let n = hint
                    .split_whitespace()
                    .last()
                    .unwrap()
                    .parse::<NonZeroU64>()
                    .unwrap();
                before = Some(n);
                let omitted = usize::try_from(n.get() - 1).unwrap();
                assert_eq!(
                    hint,
                    format!("steps 1 to {omitted} not shown; dekopon agent logs s41 --before {n}")
                );
                omitted
            } else {
                0
            };
            assert_eq!(end - omitted, 10.min(end));
            for (i, step) in steps.iter().enumerate().take(end).skip(omitted) {
                assert_eq!(lines.next().unwrap(), format!("{}  {step}", i + 1));
            }
            assert!(lines.next().is_none());
            end = omitted;
        }
    }

    #[test]
    fn only_a_step_too_large_on_its_own_is_cut_at_a_character_boundary() {
        let steps = ["a".to_owned(), "é".repeat(65536)];
        let footer = "running for 1 s";
        let reply = page(HelperId(7), None, &steps, footer);
        assert!(
            reply.starts_with("steps 1 to 1 not shown; dekopon agent logs s7 --before 2\n2  é")
        );
        assert!(reply.ends_with(&format!("é{CUT}\n{footer}")));
        assert!((REPLY - 1..=REPLY).contains(&reply.len()));
        let fits = ["a".to_owned(), "b".repeat(REPLY - footer.len() - 9)];
        let full = page(HelperId(7), None, &fits, footer);
        assert_eq!(full.len(), REPLY);
        assert!(full.starts_with("1  a\n2  b") && !full.contains(CUT));
        assert_eq!(
            page(HelperId(7), NonZeroU64::new(1), &steps, footer),
            footer
        );
    }

    #[test]
    fn a_batch_reveals_only_commands_with_results_and_never_system_text() {
        let mut batch = crate::tests::script_call("echo a");
        batch.content = Some("words".to_owned());
        let mut second = crate::tests::script_call("echo b");
        second.tool_calls[0].id = "second".into();
        batch.tool_calls.extend(second.tool_calls);
        let messages = [
            ModelMessage::system("secret instructions"),
            ModelMessage::user("task"),
            dekopon_model::model::assistant_message(&batch),
            ModelMessage::tool("script-call", "a"),
            ModelMessage::tool("second", "b"),
        ];
        let mut log = LiveLog::default();
        log.update(&messages[..4]);
        assert_eq!(log.lines, ["message: task", "words", "$ echo a\n   a"]);
        log.update(&messages);
        assert_eq!(
            log.lines,
            ["message: task", "words", "$ echo a\n   a", "$ echo b\n   b"]
        );
    }
}
