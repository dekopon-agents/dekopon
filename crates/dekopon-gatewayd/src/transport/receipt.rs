pub(crate) use dekopon_agent::attachment::Attempt;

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

#[derive(Debug, Default)]
pub(crate) struct Receipt {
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

    pub(crate) fn files_line(&mut self) -> Option<String> {
        if self.rest != Attempt::Confirmed {
            return None;
        }
        let mut missing = Vec::new();
        let mut unclear = Vec::new();
        for file in &mut self.files {
            let group = match file.attempt {
                Attempt::Held | Attempt::Refused => &mut missing,
                Attempt::Unconfirmed => &mut unclear,
                Attempt::Confirmed => continue,
            };
            if let Some(name) = file.untold.take() {
                group.push(name);
            }
        }
        let mut lines = Vec::new();
        if !missing.is_empty() {
            lines.push(not_attached("", &missing.join(", ")));
        }
        if !unclear.is_empty() {
            lines.push(may_not_have_attached(&unclear.join(", ")));
        }
        (!lines.is_empty()).then(|| lines.join("\n"))
    }

    fn legacy(&mut self, error: &TransportError) {
        if let TransportError::Undelivered {
            confirmed,
            fate,
            files,
            ..
        } = error
        {
            self.confirmed = self.confirmed.max(*confirmed);
            for file in &mut self.files {
                file.attempt = (*files).into();
            }
            if self.rest != Attempt::Confirmed {
                self.rest = (*fate).into();
            } else if *files == PostFate::Unconfirmed {
                return;
            }
        } else if let TransportError::AnswerStopped { confirmed } = error {
            self.confirmed = self.confirmed.max(*confirmed);
        } else if let TransportError::AttachmentsMissing { failed } = error {
            self.sending(Part::Batch(self.length))
                .mark(Attempt::Confirmed);
            for (i, file) in self.files.iter_mut().enumerate() {
                if failed.contains(&i) {
                    file.attempt = Attempt::Refused;
                }
            }
        } else if let TransportError::AttachmentsUnconfirmed = error {
            self.sending(Part::Words(self.length))
                .mark(Attempt::Confirmed);
        } else if self.rest != Attempt::Confirmed {
            return;
        }
        for file in &mut self.files {
            file.untold = None;
        }
    }
}

pub(super) fn not_attached(text: &str, names: &str) -> String {
    let gap = if text.is_empty() { "" } else { "\n\n" };
    format!("{text}{gap}Not attached: {names}")
}

pub(super) fn may_not_have_attached(names: &str) -> String {
    format!("I may not have attached: {names}.")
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
                    receipt.confirmed = receipt.confirmed.max(end);
                    if end >= receipt.length {
                        Attempt::Confirmed
                    } else {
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
    ) -> Result<reqwest::Response, reqwest::Error> {
        self.mark(Attempt::Unconfirmed);
        let response = request.send().await?;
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
                event = "gateway_footer_failed",
                error.type = error.category(),
                http.response.status_code = status,
                service_code,
                "gateway.footer.failed"
            );
            return Ok(());
        }
        self.mark(match &result {
            Ok(()) => Attempt::Confirmed,
            Err(error) => error.fate().into(),
        });
        if let (Part::Batch(_), Err(error)) = (self.part, &result) {
            self.receipt.legacy(error);
        }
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
