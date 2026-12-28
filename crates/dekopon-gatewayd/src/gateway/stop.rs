use std::sync::Arc;

use dekopon_broker_protocol::{ChatTransportKind, ConversationKind};

use crate::{
    children::Subagent,
    routes::RoutingTable,
    session::{self, OutsideReply},
    transport::InboundMessage,
};

pub(super) fn line(
    routes: &RoutingTable,
    message: InboundMessage,
) -> (InboundMessage, OutsideReply) {
    let reply = session::stopped_reply(routes.route(&message), &message);
    (message, OutsideReply::text(reply))
}

pub(crate) fn names_requests(transport: ChatTransportKind, kind: ConversationKind) -> bool {
    transport == ChatTransportKind::Slack && kind == ConversationKind::DirectMessage
}

pub(crate) fn request_name(message: &InboundMessage) -> String {
    if let Some(name) = &message.request_name {
        return name.clone();
    }
    if message.text.trim().is_empty()
        && let Some(file) = message.assets.first()
    {
        return prefix(&file.name);
    }
    prefix(&message.text)
}

pub(crate) fn job_name(id: dekopon_process::JobId, script: &str) -> String {
    format!("job {id}, {script}")
}

const NAME_CHARS: usize = 60;

pub(crate) fn task_head(task: &str) -> Arc<str> {
    let task = task.trim_start();
    let end = task
        .char_indices()
        .nth(NAME_CHARS + 1)
        .map_or(task.len(), |(i, _)| i);
    Arc::from(&task[..end])
}

pub(crate) fn prefix(text: &str) -> String {
    let mut chars = text.trim_start().chars().map(|ch| {
        if ch.is_control() || ch.is_whitespace() {
            ' '
        } else {
            ch
        }
    });
    let mut name: String = chars.by_ref().take(NAME_CHARS).collect();
    if chars.next().is_some() {
        name.push('…');
    }
    name
}

#[derive(Default)]
pub(crate) struct StoppedChildren {
    count: usize,
    names: Vec<String>,
}

impl StoppedChildren {
    pub(crate) fn stop(&mut self, children: impl DoubleEndedIterator<Item = Arc<Subagent>>) {
        // Stop descendants first, before cancelling their caller can drop them.
        for child in children.rev() {
            if child.stop() {
                self.count += 1;
                if self.names.len() < 3 {
                    self.names
                        .push(format!("{} \"{}\"", child.id, prefix(&child.task)));
                }
            }
        }
    }

    pub(super) fn describe(&self, parent: &mut String) {
        if self.count == 0 {
            return;
        }
        let plural = if self.count == 1 { "" } else { "s" };
        parent.push_str(&format!(", with {} subagent{plural}: ", self.count));
        for (index, name) in self.names.iter().rev().enumerate() {
            if index != 0 {
                parent.push_str(", ");
            }
            parent.push_str(name);
        }
        if self.count > self.names.len() {
            parent.push_str(&format!(" and {} more", self.count - self.names.len()));
        }
    }
}
