use super::*;
use crate::follow::{Overheard, with_files};

pub(super) struct Spoken<'a> {
    pub(super) line: &'a InboundMessage,
    pub(super) speaker: Option<SessionParticipant>,
    registered: bool,
}

#[derive(Clone, Copy)]
pub(super) enum Place {
    Room,
    Elsewhere,
}

pub(super) async fn speakers<'a>(
    runner: &SessionRunner,
    route: &BoundRoute,
    lead: &'a InboundMessage,
    participant: Option<&SessionParticipant>,
    place: Place,
) -> Result<Vec<Spoken<'a>>, SessionError> {
    let mut asked: Vec<(&AttestedSubject, Option<SessionParticipant>)> = Vec::new();
    let mut spoken = Vec::new();
    for line in &lead.gathered.before {
        let own = line.subject == lead.subject;
        let needed = match place {
            Place::Room => true,
            // The words show under their speaker's id, as in a live thread; a file is attached.
            Place::Elsewhere => !line.assets.is_empty(),
        };
        let speaker = if own {
            participant.cloned()
        } else if !needed {
            None
        } else if let Some((_, known)) = asked.iter().find(|(who, _)| **who == line.subject) {
            known.clone()
        } else {
            let speaker = speaker(runner, route, line).await?;
            asked.push((&line.subject, speaker.clone()));
            speaker
        };
        spoken.push(Spoken {
            line,
            registered: own || speaker.is_some(),
            speaker,
        });
    }
    Ok(spoken)
}

async fn speaker(
    runner: &SessionRunner,
    route: &BoundRoute,
    line: &InboundMessage,
) -> Result<Option<SessionParticipant>, SessionError> {
    match connect(runner, route, line).await {
        Ok(leg) => Ok(leg.participant().cloned()),
        Err(SessionError::BrokerLeg(BrokerLegError::Client(ClientError::SessionRefused(
            refusal,
        )))) => Ok(match refusal {
            SessionRefusal::AgentDenied { principal } => Some(SessionParticipant {
                principal,
                github_login: None,
            }),
            SessionRefusal::UnmappedSubject | SessionRefusal::Other => None,
        }),
        Err(SessionError::BrokerLeg(BrokerLegError::Client(ClientError::Remote {
            code, ..
        }))) if code == ERROR_UNAUTHENTICATED => Ok(None),
        Err(error) => Err(error),
    }
}

pub(super) fn texts(spoken: &[Spoken<'_>], place: Place) -> Vec<String> {
    let mut texts = Vec::new();
    for Spoken {
        line,
        speaker,
        registered,
    } in spoken
    {
        texts.extend(line.earlier.iter().cloned());
        texts.extend(match place {
            Place::Room if *registered => Some(attributed_prompt(
                speaker.as_ref(),
                &with_files(line, line.text.clone()),
            )),
            Place::Room => Some(slack_history::UNREGISTERED_ROOM_MESSAGE.to_owned()),
            Place::Elsewhere => companion(Overheard(&mut (*line).clone())),
        });
    }
    texts
}

pub(super) fn files(spoken: &[Spoken<'_>]) -> Vec<crate::asset::PendingAsset> {
    spoken
        .iter()
        .filter(|spoken| spoken.registered)
        .flat_map(|spoken| spoken.line.assets.iter().cloned())
        .collect()
}

pub(super) struct NextLead {
    pub(super) message: InboundMessage,
    pub(super) received: Received,
}

pub(super) enum Received {
    Recorded,
    Unrecorded,
}

// The refused line comes after the ones before it in the room's history, so it waits for their turn.
pub(super) fn next_lead(
    before: Vec<InboundMessage>,
    message: &mut InboundMessage,
    refused: &mut Vec<crate::transport::RefusedLine>,
) -> Option<NextLead> {
    if let Some(mut next) = InboundMessage::newest_of(before) {
        next.gathered.refused = std::mem::take(refused);
        return Some(NextLead {
            message: next,
            received: Received::Recorded,
        });
    }
    message.waiting.take().map(|waiting| NextLead {
        message: *waiting,
        received: Received::Unrecorded,
    })
}
