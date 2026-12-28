use std::sync::Arc;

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

pub(crate) fn prefix(text: &str) -> String {
    let mut chars = text.trim_start().chars().map(|ch| {
        if ch.is_control() || ch.is_whitespace() {
            ' '
        } else {
            ch
        }
    });
    let mut name: String = chars.by_ref().take(60).collect();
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
                    let note = child.note.lock();
                    self.names
                        .push(format!("{} \"{}\"", note.id, prefix(&note.task)));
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
