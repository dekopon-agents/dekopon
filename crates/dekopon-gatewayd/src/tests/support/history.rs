use crate::tests::*;

pub(crate) const FIDELITY_NOTICE: &str = "[gateway: memory]\nReplayed turns keep the request and your final reply; bash exchanges, reasoning and other tool calls are not kept.\nA tool call missing from replayed turns is not evidence it did not run; your earlier replies record what you reported, so answer from them rather than retracting.\n";

pub(crate) const JOURNAL_FIDELITY_NOTICE: &str = "[gateway: memory]\nReplayed turns keep the request, your replies and every tool call with its result; older turns may be summaries or envelopes, and reasoning replays only to the model that wrote it.\nA tool call missing from replayed turns is not evidence it did not run; your earlier replies record what you reported, so answer from them rather than retracting.\n";

pub(crate) fn expected_instructions() -> String {
    "Answer briefly.\n\n[gateway: 4 steps and 8 capability calls per message.]".to_owned()
}

pub(crate) fn transcript(messages: &[(&str, &str)]) -> Vec<(String, String)> {
    messages
        .iter()
        .map(|(role, content)| ((*role).to_owned(), (*content).to_owned()))
        .collect()
}

pub(crate) fn granted(capabilities: &[&str]) -> Vec<String> {
    capabilities
        .iter()
        .map(|capability| (*capability).to_owned())
        .collect()
}

pub(crate) fn commit(
    store: &ConversationStore,
    key: &ConversationKey,
    granted: &[String],
    window: MemoryWindow,
    turn: ConversationTurn,
    now: Instant,
) {
    let ConversationSeed {
        cache_key, lease, ..
    } = store.begin(key, granted, window, crate::conversation::Seed::Owned, now);
    lease.commit(
        window,
        crate::conversation::Commit::Owned(turn),
        &cache_key,
        now,
    );
}

pub(crate) fn begin_owned<'a>(
    store: &'a ConversationStore,
    key: &ConversationKey,
    allowed: &[String],
    now: Instant,
) -> ConversationSeed<'a> {
    store.begin(
        key,
        allowed,
        window(),
        crate::conversation::Seed::Owned,
        now,
    )
}

pub(crate) fn commit_owned(
    lease: crate::conversation::ConversationLease<'_>,
    turn: ConversationTurn,
    cache_key: &str,
    now: Instant,
) -> bool {
    lease.commit(
        window(),
        crate::conversation::Commit::Owned(turn),
        cache_key,
        now,
    )
}
