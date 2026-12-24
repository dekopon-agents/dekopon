use dekopon_core::AgentId;
use dekopon_protocol::Agent;

use crate::{report::ErrorReport, session::AgentSession};

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum Pane {
    #[default]
    Agents,
    Detail,
    Shell,
}

impl Pane {
    pub const ORDER: [Self; 3] = [Self::Agents, Self::Shell, Self::Detail];

    #[must_use]
    pub const fn title(self) -> &'static str {
        match self {
            Self::Agents => "agents",
            Self::Detail => "capabilities",
            Self::Shell => "shell",
        }
    }

    #[must_use]
    pub const fn next(self) -> Self {
        match self {
            Self::Agents => Self::Shell,
            Self::Shell => Self::Detail,
            Self::Detail => Self::Agents,
        }
    }

    #[must_use]
    pub const fn previous(self) -> Self {
        match self {
            Self::Agents => Self::Detail,
            Self::Shell => Self::Agents,
            Self::Detail => Self::Shell,
        }
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub enum Mode {
    #[default]
    Browsing,
    Composing,
    Help,
    Error,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ShellEntry {
    pub input: String,
    pub output: String,
    pub exit_code: Option<u8>,
    pub truncated: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Notice {
    pub text: String,
    pub is_refusal: bool,
}

impl Notice {
    #[must_use]
    pub fn info(text: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            is_refusal: false,
        }
    }

    #[must_use]
    pub fn refusal(text: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            is_refusal: true,
        }
    }
}

pub struct App {
    pub agents: Vec<Agent>,
    pub selected_agent: usize,
    pub session: Option<AgentSession>,
    pub shell_history: Vec<ShellEntry>,
    pub shell_top: Option<usize>,
    pub shell_viewport: (u16, u16),
    pub composer: String,
    pub pane: Pane,
    pub mode: Mode,
    pub notice: Option<Notice>,
    pub busy: bool,
    pub should_quit: bool,
    pub socket_path: String,
    pub subject: String,
    pub profile: Option<String>,
    pub scope_label: String,
    pub broker_trace: Option<String>,
    pub assets: Option<std::sync::Arc<crate::session::assets::ConsoleAssets>>,
    pub last_error: Option<ErrorReport>,
    pub error_scroll: u16,
}

impl App {
    #[must_use]
    pub fn new(agents: Vec<Agent>, subject: String, socket_path: String) -> Self {
        Self {
            agents,
            selected_agent: 0,
            session: None,
            shell_history: Vec::new(),
            shell_top: None,
            shell_viewport: (0, 0),
            composer: String::new(),
            pane: Pane::default(),
            mode: Mode::default(),
            notice: None,
            busy: false,
            should_quit: false,
            socket_path,
            subject,
            profile: None,
            scope_label: "subject-only".into(),
            broker_trace: None,
            assets: None,
            last_error: None,
            error_scroll: 0,
        }
    }

    #[must_use]
    pub fn report(&self, report: ErrorReport) -> ErrorReport {
        let agent = self.session.as_ref().map_or_else(
            || {
                self.highlighted_id()
                    .map(|id| id.to_string())
                    .unwrap_or_default()
            },
            |session| session.agent.to_string(),
        );
        let mut report = report
            .with("subject", self.subject.clone())
            .with("agent", agent)
            .with("profile", self.profile.as_deref().unwrap_or("subject-only"))
            .with("scope", self.scope_label.clone())
            .with("broker socket", self.socket_path.clone());
        if let Some(trace) = &self.broker_trace {
            report = report.with("broker trace", trace.clone());
        }
        report
    }

    pub fn record_error(&mut self, report: ErrorReport) {
        dekopon_core::warn_event!(
            target: "dekopon_tui::error",
            event: "console_error",
            class: report.operation.as_str(),
            error = report.cause.as_deref()
        );
        self.notice = Some(Notice::refusal(report.summary()));
        self.last_error = Some(report);
    }

    pub fn raise(&mut self, report: ErrorReport) {
        self.record_error(report);
        self.show_error();
    }

    pub fn show_error(&mut self) {
        if self.last_error.is_some() {
            self.mode = Mode::Error;
            self.error_scroll = 0;
        } else {
            self.notice = Some(Notice::info("no error to show"));
        }
    }

    #[must_use]
    pub fn highlighted(&self) -> Option<&Agent> {
        self.agents.get(self.selected_agent)
    }

    #[must_use]
    pub fn highlighted_id(&self) -> Option<AgentId> {
        self.highlighted()
            .and_then(|agent| agent.metadata.name.parse::<AgentId>().ok())
    }

    pub fn move_selection(&mut self, delta: isize) {
        if self.agents.is_empty() {
            return;
        }
        let last = self.agents.len() - 1;
        let next = self.selected_agent as isize + delta;
        self.selected_agent = next.clamp(0, last as isize) as usize;
    }

    pub fn enter(&mut self, session: AgentSession) {
        let agent = session.agent.clone();
        self.broker_trace = Some(session.leg().session_trace().to_string());
        self.notice = Some(if session.is_empty() {
            Notice::refusal(format!(
                "policy grants {} nothing through {agent}; the broker answered, it just said no",
                self.subject
            ))
        } else {
            Notice::info(format!(
                "{agent}: {} capabilities granted",
                session.effective.len()
            ))
        });
        self.session = Some(session);
        self.shell_history.clear();
        self.shell_top = None;
        self.composer.clear();
        self.mode = Mode::Composing;
        self.pane = Pane::Shell;
    }

    pub fn request_stop(&mut self) -> bool {
        if !self.busy {
            return false;
        }
        // Never "cancelled": a provider request the broker already accepted still finishes, and an
        // operator who reads this as a rollback will not check the audit chain.
        self.notice = Some(Notice::info(
            "stopping at the next boundary; calls already sent to the broker still complete",
        ));
        true
    }

    pub fn start_shell(&mut self, input: String) {
        self.shell_top = None;
        self.busy = true;
        self.notice = None;
        self.shell_history.push(ShellEntry {
            input,
            output: String::new(),
            exit_code: None,
            truncated: false,
        });
    }

    pub fn finish_shell(&mut self, entry: ShellEntry) {
        if let Some(pending) = self
            .shell_history
            .last_mut()
            .filter(|entry| entry.exit_code.is_none())
        {
            *pending = entry;
        }
    }

    pub fn fail_shell(&mut self, report: ErrorReport) {
        let report = self.report(report);
        if let Some(pending) = self
            .shell_history
            .last_mut()
            .filter(|entry| entry.exit_code.is_none())
        {
            pending.output = report.to_string();
            pending.exit_code = Some(1);
        }
        self.record_error(report);
    }
}

#[cfg(test)]
mod tests;
