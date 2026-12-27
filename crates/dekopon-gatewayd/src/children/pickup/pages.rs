use std::num::NonZeroUsize;

use sha2::{Digest as _, Sha256};

use super::*;

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct Query {
    id: Option<String>,
    #[serde(default)]
    calls: bool,
    step: Option<NonZeroUsize>,
    next: Option<String>,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum PageError {
    #[error("use dekopon agent history [ID] [--calls | --step N] [--next CURSOR]")]
    Usage,
    #[error("helper unavailable. Find your helpers with dekopon agent history")]
    Unavailable,
    #[error("that page changed or belongs to another view. Run the same command without --next")]
    Cursor,
    #[error("no such step. Check the step numbers with dekopon agent history ID")]
    Step,
}

enum View {
    List,
    Summary,
    Calls,
    Step(NonZeroUsize),
}

impl Query {
    fn view(&self) -> Result<View, PageError> {
        match (&self.id, self.calls, self.step) {
            (None, false, None) => Ok(View::List),
            (Some(_), false, None) => Ok(View::Summary),
            (Some(_), true, None) => Ok(View::Calls),
            (Some(_), false, Some(step)) => Ok(View::Step(step)),
            _ => Err(PageError::Usage),
        }
    }

    fn page(&self, body: String, sequence: &str) -> Result<String, PageError> {
        const ROOM: usize = 4096 - 1;
        let mut digest = Sha256::new();
        digest.update(sequence);
        digest.update(format!("{:?}:{}:{:?}", self.id, self.calls, self.step));
        digest.update(body.as_bytes());
        let fingerprint = |offset: usize| {
            dekopon_core::hex(&digest.clone().chain_update(offset.to_le_bytes()).finalize())
        };
        let offset = match &self.next {
            None => 0,
            Some(cursor) => {
                let (tag, number) = cursor.split_once('.').ok_or(PageError::Cursor)?;
                let offset = number.parse().map_err(|error| {
                    tracing::debug!(%error, "history.cursor.invalid");
                    PageError::Cursor
                })?;
                if tag != fingerprint(offset) {
                    return Err(PageError::Cursor);
                }
                offset
            }
        };
        let rest = body.get(offset..).ok_or(PageError::Cursor)?;
        if rest.len() <= ROOM {
            return Ok(rest.to_owned());
        }
        let count = rest.floor_char_boundary(ROOM - 64 - "\n--next .".len() - 20);
        Ok(format!(
            "{}\n--next {}.{}",
            &rest[..count],
            fingerprint(offset + count),
            offset + count
        ))
    }
}

impl Histories {
    pub(crate) fn page(
        &self,
        parent: &ParentCall,
        current: &Authority,
        query: &Query,
    ) -> Result<String, PageError> {
        let view = query.view()?;
        let now = Instant::now();
        let mut store = self.store.lock();
        let records = &mut store.records;
        records.retain(|_, record| {
            record.fresh(now) && (!record.owned(parent) || record.owner.as_ref() == current)
        });
        let mut owned: Vec<_> = records
            .values()
            .filter(|record| record.owned(parent))
            .collect();
        owned.sort_unstable_by_key(|r| std::cmp::Reverse((r.updated, r.spawn.id.0)));
        let mut body = String::new();
        let mut sequence = String::new();
        let mut reads = Vec::new();
        for record in owned {
            let id = record.spawn.id;
            if query
                .id
                .as_ref()
                .is_some_and(|wanted| wanted != &id.to_string())
            {
                continue;
            }
            let number = record.run.number;
            reads.push(((id.0, number), Arc::clone(&record.run)));
            match &record.phase {
                Phase::Live { .. } => {
                    sequence.push_str(&format!("{id}.{number}.live\n"));
                    body.push_str(&format!(
                        "{id} run {number} · {} · running\n",
                        record.spawn.model.name()
                    ));
                }
                Phase::Ended(saved) => {
                    sequence.push_str(&format!("{id}.{}\n", saved.runs.len()));
                    saved.render(&record.spawn, &view, &mut body)?;
                }
            }
        }
        drop(store);
        if sequence.is_empty() {
            if query.id.is_some() {
                return Err(PageError::Unavailable);
            }
            body.push_str(
                "No recent helpers here. Start one with dekopon agent spawn --model NAME 'Task.'",
            );
        }
        if body.ends_with('\n') {
            body.pop();
        }
        let page = query.page(body, &sequence)?;
        parent
            .origin
            .notes
            .lock()
            .private
            .get_or_insert_default()
            .extend(reads);
        Ok(page)
    }
}

impl Saved {
    fn render(&self, spawn: &Spawn, view: &View, out: &mut String) -> Result<(), PageError> {
        let id = spawn.id;
        let messages = self.request.messages();
        let header = |index: usize, run: &Run| {
            let number = index + 1;
            let mut line = format!(
                "{id} run {number} · {} · {} · {} ms",
                spawn.model.name(),
                run.cause.label(),
                run.elapsed_ms
            );
            if let Some(job) = run.job {
                line.push_str(&format!(" · job {job}"));
            }
            line.push('\n');
            line
        };
        match view {
            View::List => {
                for (index, run) in self.runs.iter().enumerate().rev() {
                    out.push_str(&header(index, run));
                }
                return Ok(());
            }
            View::Summary => {
                if let Some((index, run)) = self.runs.iter().enumerate().next_back() {
                    out.push_str(&header(index, run));
                    if let Some(detail) = run.cause.detail() {
                        out.push_str(detail);
                        out.push('\n');
                    }
                    for text in &self.pending {
                        out.push_str(&format!("unread: {text}\n"));
                    }
                }
            }
            View::Calls | View::Step(_) => {}
        }
        let mut start = 0;
        let mut steps = Vec::new();
        for (index, run) in self.runs.iter().enumerate() {
            let number = index + 1;
            let mut input = start;
            for at in start..run.end {
                if let ModelMessage::Assistant { turn } = &messages[at] {
                    let end = at + 1 + turn.tool_calls.len();
                    steps.push(Step {
                        run: number,
                        input: &messages[input..at],
                        action: Action::Reply(turn, &messages[at + 1..end]),
                    });
                    input = end;
                }
            }
            match run.cause {
                Cause::Answer | Cause::Partial(_) => {}
                Cause::Failed(_) | Cause::Deadline(_) | Cause::Budget(_) | Cause::Stopped => {
                    steps.push(Step {
                        run: number,
                        input: &messages[input..run.end],
                        action: Action::End(&run.cause),
                    });
                }
            }
            start = run.end;
        }
        match view {
            View::List => {}
            View::Summary => {
                for (i, step) in steps.iter().enumerate().skip(steps.len().saturating_sub(3)) {
                    out.push_str(&format!("step {} · {}\n", i + 1, step.summary()));
                }
            }
            View::Calls => {
                for (i, step) in steps.iter().enumerate() {
                    step.calls(i + 1, out);
                }
                if out.is_empty() {
                    out.push_str("No commands.\n");
                }
            }
            View::Step(number) => {
                let step = steps.get(number.get() - 1).ok_or(PageError::Step)?;
                out.push_str(&format!("{id} run {} · step {number}\n", step.run));
                for message in step.input {
                    if let ModelMessage::User { .. } = message
                        && let Some(text) = message.content()
                    {
                        out.push_str(&format!("input: {text}\n"));
                    }
                }
                match step.action {
                    Action::Reply(turn, results) => {
                        if let Some(text) = &turn.content {
                            out.push_str(&format!("{text}\n"));
                        }
                        for (call, result) in turn.tool_calls.iter().zip(results) {
                            out.push_str(&format!(
                                "{} {}\n",
                                call.function.name, call.function.arguments
                            ));
                            if let Some(text) = result.content() {
                                out.push_str(&format!("{text}\n"));
                            }
                        }
                    }
                    Action::End(cause) => out.push_str(&format!(
                        "{}\n",
                        cause.detail().unwrap_or_else(|| cause.label())
                    )),
                }
            }
        }
        Ok(())
    }
}

struct Step<'a> {
    run: usize,
    input: &'a [ModelMessage],
    action: Action<'a>,
}

enum Action<'a> {
    Reply(&'a dekopon_model::model::AssistantTurn, &'a [ModelMessage]),
    End(&'a Cause),
}

impl Step<'_> {
    fn summary(&self) -> std::borrow::Cow<'_, str> {
        match self.action {
            Action::Reply(turn, _) => {
                let text = turn.tool_calls.first().map_or_else(
                    || turn.content.as_deref().unwrap_or("answer"),
                    |call| call.function.arguments.as_str(),
                );
                if text.len() > 160 {
                    format!("{}…", &text[..text.floor_char_boundary(160)]).into()
                } else {
                    text.into()
                }
            }
            Action::End(cause) => cause.label().into(),
        }
    }

    fn calls(&self, number: usize, out: &mut String) {
        if let Action::Reply(turn, results) = self.action {
            for (call, result) in turn.tool_calls.iter().zip(results) {
                let status = result
                    .content()
                    .and_then(|text| text.lines().last())
                    .filter(|line| line.starts_with("[exit code: "))
                    .unwrap_or("result recorded");
                out.push_str(&format!(
                    "step {number} · {} {} · {status}\n",
                    call.function.name, call.function.arguments
                ));
            }
        }
    }
}
