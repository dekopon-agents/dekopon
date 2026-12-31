pub(crate) use dekopon_agent::attachment::Attempt;

use crate::session::SessionCancellation;
use dekopon_agent::prompt::CancellationProbe as _;

use super::{OutboundReply, PostFate, RateLimitRetry, TextUnit, TransportError};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Part {
    Words(usize),
    File {
        index: usize,
        caption: Option<usize>,
    },
    Batch(usize),
    Footer,
}

#[derive(Default)]
pub(crate) struct Receipt {
    pub(crate) reply_id: Option<String>,
    stop: Option<SessionCancellation>,
    length: usize,
    confirmed: usize,
    rest: Attempt,
    files: Vec<SentFile>,
}

#[derive(Debug)]
struct SentFile {
    attempt: Attempt,
    untold: Option<String>,
}

impl Receipt {
    pub(crate) fn of(reply: &OutboundReply) -> Self {
        Self {
            length: reply.text.trim_end().len(),
            files: reply
                .images
                .iter()
                .enumerate()
                .map(|(index, image)| SentFile {
                    attempt: Attempt::Held,
                    untold: Some(image.filename(index)),
                })
                .collect(),
            ..Self::default()
        }
    }

    pub(crate) fn answer_until(&mut self, stop: SessionCancellation) {
        self.stop = Some(stop);
    }

    pub(super) fn is_answer(&self) -> bool {
        self.stop.is_some()
    }

    pub(super) fn check_stop(&self) -> Result<(), TransportError> {
        if self.stop.as_ref().is_some_and(|stop| stop.is_cancelled()) {
            return Err(TransportError::AnswerStopped);
        }
        Ok(())
    }

    pub(super) fn refused(
        &mut self,
        index: usize,
        error: TransportError,
    ) -> Result<(), TransportError> {
        if !self.is_answer() {
            return Err(error);
        }
        self.files[index].attempt = Attempt::Refused;
        report_file(index, &error);
        Ok(())
    }

    pub(super) fn file_failed(
        &mut self,
        index: usize,
        error: TransportError,
    ) -> Result<std::ops::ControlFlow<()>, TransportError> {
        if self.files[index].attempt != Attempt::Unconfirmed {
            self.refused(index, error)?;
            return Ok(std::ops::ControlFlow::Continue(()));
        }
        if !self.is_answer()
            || self.rest == Attempt::Unconfirmed
            || (self.length == 0 && !self.has_confirmed())
        {
            return Err(error);
        }
        report_file(index, &error);
        Ok(std::ops::ControlFlow::Break(()))
    }

    pub(super) fn remaining_text(&mut self, text: &mut String) -> Result<(), TransportError> {
        self.check_stop()?;
        if self.rest == Attempt::Confirmed {
            text.clear();
        }
        self.append_refused_files(text);
        Ok(())
    }

    pub(crate) fn after_edit(reply: &OutboundReply, confirmed: usize) -> Self {
        Self {
            length: confirmed,
            confirmed,
            rest: Attempt::Confirmed,
            ..Self::of(reply)
        }
    }

    pub(crate) fn sending(&mut self, part: Part) -> Sending<'_> {
        Sending {
            receipt: self,
            part,
            prior: Attempt::Held,
        }
    }

    pub(crate) fn confirmed(&self) -> usize {
        self.confirmed
    }

    pub(crate) fn rest(&self) -> Attempt {
        self.rest
    }

    pub(crate) fn files(&self) -> Vec<Attempt> {
        self.files.iter().map(|file| file.attempt).collect()
    }

    pub(crate) fn has_confirmed(&self) -> bool {
        self.confirmed > 0
            || self
                .files
                .iter()
                .any(|file| file.attempt == Attempt::Confirmed)
    }

    pub(crate) fn may_have_landed(&self) -> bool {
        self.confirmed > 0
            || self.rest.may_have_landed()
            || self.files.iter().any(|file| file.attempt.may_have_landed())
    }

    pub(crate) fn take_files_line(&mut self) -> Option<String> {
        if self.rest != Attempt::Confirmed {
            return None;
        }
        let line = self.files_line(Notice::Remaining);
        self.dismiss_files_line();
        line
    }

    pub(crate) fn dismiss_files_line(&mut self) {
        for file in &mut self.files {
            file.untold = None;
        }
    }

    pub(super) fn refused_files_line(&self) -> Option<String> {
        self.files_line(Notice::Uploads)
    }

    pub(super) fn append_refused_files(&self, text: &mut String) {
        if let Some(line) = self.refused_files_line() {
            if !text.is_empty() {
                text.push_str("\n\n");
            }
            text.push_str(&line);
        }
    }

    pub(crate) fn refusals_reported(&mut self) {
        for file in &mut self.files {
            if file.attempt == Attempt::Refused {
                file.untold = None;
            }
        }
    }

    fn files_line(&self, notice: Notice) -> Option<String> {
        let mut missing = Vec::new();
        let mut unclear = Vec::new();
        for file in &self.files {
            let Some(name) = file.untold.as_deref() else {
                continue;
            };
            match (notice, file.attempt) {
                (_, Attempt::Refused) | (Notice::Remaining, Attempt::Held) => missing.push(name),
                (Notice::Remaining, Attempt::Unconfirmed) => unclear.push(name),
                (_, Attempt::Confirmed)
                | (Notice::Uploads, Attempt::Held | Attempt::Unconfirmed) => {}
            }
        }
        let mut lines = Vec::new();
        if !missing.is_empty() {
            lines.push(format!("Not attached: {}", missing.join(", ")));
        }
        if !unclear.is_empty() {
            lines.push(format!("I may not have attached: {}.", unclear.join(", ")));
        }
        (!lines.is_empty()).then(|| lines.join("\n"))
    }
}

fn report_file(index: usize, error: &TransportError) {
    dekopon_core::warn_event!(
        event: "gateway_reply_attachment_failed",
        class: error.category(),
        error: error,
        attachment.index = index
    );
}

#[derive(Clone, Copy)]
enum Notice {
    Uploads,
    Remaining,
}

pub(crate) struct Sending<'a> {
    receipt: &'a mut Receipt,
    part: Part,
    prior: Attempt,
}

impl Sending<'_> {
    pub(crate) fn mark(&mut self, attempt: Attempt) {
        if self.prior == Attempt::Unconfirmed && !attempt.may_have_landed() {
            return;
        }
        let receipt = &mut self.receipt;
        let through = match self.part {
            Part::Words(end) => Some(end),
            Part::File { index, caption } => {
                receipt.files[index].attempt = attempt;
                caption
                    .or_else(|| (receipt.length == 0 && attempt == Attempt::Confirmed).then_some(0))
            }
            Part::Batch(end) => {
                for file in &mut receipt.files {
                    if file.attempt != Attempt::Refused {
                        file.attempt = attempt;
                    }
                }
                Some(end)
            }
            Part::Footer => None,
        };
        if let Some(end) = through
            && receipt.rest != Attempt::Confirmed
        {
            receipt.rest = match attempt {
                Attempt::Confirmed => {
                    receipt.confirmed = receipt.confirmed.max(end.min(receipt.length));
                    if end >= receipt.length {
                        Attempt::Confirmed
                    } else {
                        if let Some(stop) = &receipt.stop {
                            stop.start_multipart_delivery();
                        }
                        Attempt::Held
                    }
                }
                Attempt::Held | Attempt::Refused | Attempt::Unconfirmed => attempt,
            };
        }
    }

    pub(super) fn retry(&self) -> RateLimitRetry {
        if self.is_footer() {
            RateLimitRetry::Never
        } else {
            RateLimitRetry::Once
        }
    }

    pub(super) fn is_footer(&self) -> bool {
        self.part == Part::Footer
    }

    pub(super) async fn send(
        &mut self,
        request: reqwest::RequestBuilder,
        request_failed: fn(reqwest::Error) -> TransportError,
    ) -> Result<reqwest::Response, TransportError> {
        if let Part::Words(_) = self.part {
            self.receipt.check_stop()?;
        }
        self.mark(Attempt::Unconfirmed);
        let response = request.send().await.map_err(request_failed)?;
        let status = response.status();
        if !status.is_success() {
            match super::refusal_fate(status.as_u16()) {
                PostFate::Refused => self.mark(Attempt::Held),
                PostFate::Unconfirmed => self.prior = Attempt::Unconfirmed,
            }
        }
        Ok(response)
    }

    pub(crate) fn finish(
        mut self,
        result: Result<(), TransportError>,
    ) -> Result<(), TransportError> {
        if self.is_footer() {
            let Err(error) = result else { return Ok(()) };
            let mut status = None;
            let mut service_code = None;
            if let TransportError::ReplyRefused {
                status: http,
                service_code: code,
            } = &error
            {
                status = Some(*http);
                service_code = *code;
            }
            tracing::info!(
                name: "gateway.footer.failed",
                { error.type = error.category(),
                http.response.status_code = status,
                service_code },
                "gateway.footer.failed"
            );
            return Ok(());
        }
        self.mark(match &result {
            Ok(()) => Attempt::Confirmed,
            Err(error) => error.fate().into(),
        });
        result
    }
}

pub(super) fn text_parts(
    text: &str,
    suffix: Option<&str>,
    max: usize,
    unit: TextUnit,
    landed: bool,
) -> impl Iterator<Item = (Part, String)> + use<> {
    let (chunks, standalone) = crate::progress::Footer::parts(text, suffix, max, unit);
    let footer = landed || !chunks.is_empty();
    chunks
        .into_iter()
        .map(|chunk| (Part::Words(chunk.confirms), chunk.text))
        .chain(standalone.map(|chunk| {
            (
                if footer {
                    Part::Footer
                } else {
                    Part::Words(chunk.confirms)
                },
                chunk.text,
            )
        }))
}
