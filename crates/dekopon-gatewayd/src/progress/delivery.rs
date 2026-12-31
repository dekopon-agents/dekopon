use dekopon_agent::attachment::Attempt;

use super::UndeliveredAnswer;
use crate::transport::{
    ChatDriver, OutboundReply, PostFate, ReplyTarget, TransportError,
    receipt::{Part, Receipt},
};

#[derive(Debug, Eq, PartialEq)]
pub(crate) struct Delivery {
    pub(crate) reply_id: Option<String>,
    pub(crate) retained_excerpt: Option<String>,
    pub(crate) words: Words,
    pub(crate) files: Vec<Attempt>,
    pub(crate) owed: Option<String>,
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) enum Words {
    Unsaid,
    Arrived,
    Stopped {
        confirmed: usize,
    },
    Lost {
        confirmed: usize,
        cause: &'static str,
        answer: UndeliveredAnswer,
    },
}

impl Delivery {
    pub(crate) async fn send(
        driver: &dyn ChatDriver,
        target: &ReplyTarget,
        reply: OutboundReply,
    ) -> Self {
        let mut receipt = Receipt::of(&reply);
        let result = driver.send(target, reply, &mut receipt).await;
        Self::of(result, receipt, target.service())
    }

    pub(crate) fn single(result: Result<(), TransportError>, service: &str) -> Self {
        let mut receipt = Receipt::default();
        let result = receipt.sending(Part::Batch(0)).finish(result);
        Self::of(result, receipt, service)
    }

    pub(crate) fn of(
        result: Result<(), TransportError>,
        mut receipt: Receipt,
        service: &str,
    ) -> Self {
        let confirmed = receipt.confirmed();
        let words = match result {
            Ok(()) => Words::Arrived,
            Err(TransportError::AnswerStopped) => Words::Stopped { confirmed },
            Err(error) => {
                report(&error, receipt.has_confirmed());
                match receipt.rest() {
                    Attempt::Confirmed => Words::Arrived,
                    rest @ (Attempt::Held | Attempt::Refused | Attempt::Unconfirmed) => {
                        Words::Lost {
                            confirmed,
                            cause: error.category(),
                            answer: UndeliveredAnswer {
                                fate: if rest == Attempt::Unconfirmed {
                                    PostFate::Unconfirmed
                                } else {
                                    PostFate::Refused
                                },
                                rest: confirmed > 0,
                                said: UndeliveredAnswer::said(&error, service),
                            },
                        }
                    }
                }
            }
        };
        let owed = if words == Words::Arrived {
            receipt.take_files_line()
        } else {
            None
        };
        Self {
            words,
            files: receipt.files(),
            reply_id: receipt.reply_id,
            retained_excerpt: None,
            owed,
        }
    }

    pub(super) fn arrived(id: String) -> Self {
        Self {
            reply_id: Some(id),
            ..Self::words(Words::Arrived)
        }
    }

    pub(super) fn words(words: Words) -> Self {
        Self {
            words,
            files: Vec::new(),
            reply_id: None,
            retained_excerpt: None,
            owed: None,
        }
    }

    pub(super) fn unconfirmed(cause: &'static str, said: String) -> Self {
        Self::words(Words::Lost {
            confirmed: 0,
            cause,
            answer: UndeliveredAnswer {
                fate: PostFate::Unconfirmed,
                rest: false,
                said,
            },
        })
    }

    pub(crate) fn failure(&self) -> Option<&'static str> {
        match self.words {
            Words::Lost { cause, .. } => Some(cause),
            Words::Unsaid | Words::Arrived | Words::Stopped { .. } => None,
        }
    }

    pub(crate) fn accepted(&self) -> bool {
        self.words == Words::Arrived
    }

    pub(crate) fn may_have_landed(&self) -> bool {
        self.files.iter().copied().any(Attempt::may_have_landed)
            || match &self.words {
                Words::Arrived => true,
                Words::Stopped { confirmed } => *confirmed > 0,
                Words::Lost {
                    confirmed, answer, ..
                } => *confirmed > 0 || answer.fate == PostFate::Unconfirmed,
                Words::Unsaid => false,
            }
    }
}

fn report(error: &TransportError, partial: bool) {
    let mut category = error.category();
    let mut causes = dekopon_core::cause_chain(error);
    let mut cause = None;
    let mut service_code = None;
    let mut status = None;
    if partial {
        category = "partial-delivery";
        cause = Some(error.category());
        causes.insert_str(0, "chat service accepted only part of the reply: ");
        if let TransportError::ReplyRefused {
            status: http,
            service_code: code,
        } = error
        {
            status = Some(*http);
            service_code = *code;
        }
    }
    dekopon_core::error_event!(
        event: "gateway_reply_failed",
        class: category,
        cause,
        service_code,
        http.response.status_code = status,
        error = causes
    );
}
