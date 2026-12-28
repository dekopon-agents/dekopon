use clap::Parser;
use dekopon_concurrency::Mutex;
use serde_json::Value;

use crate::{
    builtins::{BuiltinContext, CommandFailure, CommandResult, FatalError},
    script_process::HostWord,
};

pub(crate) const CAPABILITY: &str = "gateway-actions.ask";

pub(crate) const HELP: &str = "ask QUESTION CHOICE CHOICE [CHOICE] [CHOICE] [--snippet TEXT] [--link HTTPS_URL]
Example: ask 'Which month should the chart cover?' 'November' 'December so far'

This ends your script and turn. Send attachments in a regular reply.
The button they press starts your next turn. A choice holds up to 75 characters.

It costs them a tap and a wait. It pays when their words fit two readings that lead to different long or billed work, a different picture or chart, or a message to somebody else. When one reply can cover both readings, or a wrong guess takes seconds to redo, answering with your assumption stated is faster for them.";

pub struct Questions(Mutex<Option<Asked>>);

#[derive(Debug)]
pub struct Asked {
    pub question: Question,
    pub participant: Option<String>,
}

impl Default for Questions {
    fn default() -> Self {
        Self(Mutex::new("shell.question", None))
    }
}

impl Questions {
    pub fn take(&self) -> Option<Asked> {
        self.0.lock().take()
    }

    pub fn text(&self) -> Option<String> {
        self.0.lock().as_ref().map(|asked| asked.question.text())
    }
}

pub(crate) fn ask(
    context: &mut BuiltinContext<'_>,
    arguments: &[String],
    _: Option<Value>,
) -> Result<CommandResult, CommandFailure> {
    if let Some(gateway) = context.budget.gateway() {
        return gateway.act(HostWord::Ask, arguments, context.budget.tree());
    }
    let input = Question::try_parse_from(arguments)
        .map_err(|error| CommandFailure::usage(format!("ask: {error}See ask --help.")))?
        .validate()?;
    let questions = context
        .invoker
        .questions()
        .filter(|_| context.budget.tree().job_artifacts.is_none())
        .ok_or_else(|| {
            CommandFailure::usage(
                "ask: this turn cannot show buttons. Ask in the text of your reply instead.",
            )
        })?;
    context.authorize(CAPABILITY, serde_json::json!({}))?;
    questions.offer(input, context.invoker.participant_handle())
}

impl Questions {
    pub(crate) fn offer(
        &self,
        input: Question,
        participant: Option<&str>,
    ) -> Result<CommandResult, CommandFailure> {
        let mut slot = self.0.lock();
        if slot.is_some() {
            return Err(CommandFailure::usage(
                "ask: a question is already pending. Wait for the answer.",
            ));
        }
        *slot = Some(Asked {
            question: input,
            participant: participant.map(str::to_owned),
        });
        Err(CommandFailure::Fatal(FatalError::Asked))
    }
}

const MAX_QUESTION: usize = 1000;
const MAX_LABEL: usize = 75;
const MAX_SNIPPET: usize = 1500;
const MAX_LINK: usize = 1000;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub enum QuestionKind {
    #[default]
    Ask,
    RepeatingWakes,
    ConfirmRepeat([u8; 32]),
}

#[derive(Clone, Debug, Eq, PartialEq, Parser)]
#[command(name = "ask", no_binary_name = true, disable_help_flag = true)]
pub struct Question {
    #[arg(skip)]
    pub kind: QuestionKind,
    pub question: String,
    pub choices: Vec<String>,
    #[arg(long)]
    pub snippet: Option<String>,
    #[arg(long = "link")]
    pub diff_url: Option<String>,
}

impl Question {
    fn validate(mut self) -> Result<Self, CommandFailure> {
        let mut problems = Vec::<String>::new();
        if self.question.trim().is_empty() || self.question.chars().count() > MAX_QUESTION {
            problems.push(format!(
                "question must be nonblank and at most {MAX_QUESTION} characters"
            ));
        }
        for label in &mut self.choices {
            *label = label.trim().to_owned();
        }
        if !(2..=4).contains(&self.choices.len())
            || self.choices.iter().enumerate().any(|(i, label)| {
                label.is_empty()
                    || label.chars().count() > MAX_LABEL
                    || label.chars().any(char::is_control)
                    || self.choices[..i].contains(label)
            })
        {
            problems.push(
                "choices must contain two to four distinct, short, nonblank single-line labels"
                    .to_owned(),
            );
        }
        if self
            .snippet
            .as_ref()
            .is_some_and(|s| s.trim().is_empty() || s.chars().count() > MAX_SNIPPET)
        {
            problems.push(format!(
                "snippet must be nonblank and at most {MAX_SNIPPET} characters"
            ));
        }
        if let Some(link) = &self.diff_url {
            match url::Url::parse(link) {
                Ok(url)
                    if url.scheme() == "https"
                        && url.username().is_empty()
                        && url.password().is_none()
                        && link.len() <= MAX_LINK
                        && !link.contains(['<', '>', '|'])
                        && !link.contains(char::is_whitespace) => {}
                Ok(_) => problems.push(
                    "--link must be a short HTTPS URL without credentials or Slack markup"
                        .to_owned(),
                ),
                Err(error) => problems.push(format!("invalid --link ({error})")),
            }
        }
        if !problems.is_empty() {
            return Err(CommandFailure::usage(format!(
                "ask: {}. See ask --help.",
                problems.join(", ")
            )));
        }
        Ok(self)
    }

    pub fn text(&self) -> String {
        let mut lines = vec![self.question.as_str()];
        lines.extend(self.snippet.as_deref());
        lines.extend(self.diff_url.as_deref());
        let choices = self.choices.join(" / ");
        lines.push(&choices);
        lines.join("\n")
    }
}
