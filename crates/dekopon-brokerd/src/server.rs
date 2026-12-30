use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    io,
    pin::Pin,
    sync::{Arc, OnceLock},
    time::Duration,
};

use dekopon_broker::{
    AttestorGrant, AuthenticatedContext, Broker, BrokerError, CarryError, OutputSpool, SpoolError,
    WorkspaceCarry,
};
use dekopon_broker_host::{BrokerHostError, CallAllowance, OpenCall, ScriptRequest};
use dekopon_broker_protocol::{
    Attestation, BrokerRequest, CommandRunOutcome, DescriptorStream, ERROR_BROKER_UNAVAILABLE,
    ERROR_CAPACITY_EXHAUSTED, ERROR_FOREIGN_CAPABILITY, ERROR_INVALID_REQUEST,
    ERROR_STORAGE_ABSENT, ERROR_STORAGE_CORRUPT, ERROR_STORAGE_IO, ERROR_STORAGE_QUOTA,
    ERROR_TOOL_LIST_TOO_LONG, ERROR_UNAUTHENTICATED, FrameLimits, Generation, GenerationOutcome,
    ProtocolError, ProtocolVersion, RequestEnvelope, ResponseEnvelope, Streams, TraceParent,
    UpcallExit, write_frame,
};
use dekopon_concurrency::{Refuse, Semaphore};
use dekopon_core::{
    ACCEPT_BACKOFF_MS, Backoff, InvocationId, MAX_ACCEPT_BACKOFF_MS, SpanOutcome,
    retryable_accept_error,
};
use dekopon_storage_host::{PoolIsolation, RetiredWorkspace};
use dekopon_telemetry::TraceContextParts;
use thiserror::Error;
use tokio::{
    net::{UnixListener, UnixStream},
    sync::watch,
    task::JoinSet,
    time::{Instant, timeout_at},
};
use tracing::Instrument as _;
use tracing_opentelemetry::OpenTelemetrySpanExt as _;

use crate::{Coordination, GithubLogins, RECONCILIATION_OWNER, config::HARD_MAX_CONNECTIONS};

fn retired(workspace: RetiredWorkspace) -> dekopon_broker_protocol::RetiredWorkspace {
    let RetiredWorkspace {
        generation,
        at,
        isolation,
        empty,
    } = workspace;
    let at = at.duration_since(std::time::UNIX_EPOCH).unwrap_or_default();
    dekopon_broker_protocol::RetiredWorkspace {
        generation,
        at_ms: u64::try_from(at.as_millis()).unwrap_or(u64::MAX),
        provider: match isolation {
            PoolIsolation::Shared => None,
            PoolIsolation::Provider(provider) => Some(provider),
        },
        empty,
    }
}

#[derive(Clone, Debug)]
pub struct MappedPeer {
    pub context: AuthenticatedContext,
    pub attestor: Option<AttestorGrant>,
}

impl MappedPeer {
    pub(crate) fn is_reconciliation_owner(&self) -> bool {
        self.attestor.is_some() && self.context.principal().as_str() == RECONCILIATION_OWNER
    }
}

#[derive(Clone, Copy, Debug)]
pub struct ServerLimits {
    pub frame: FrameLimits,
    pub max_connections: usize,
    pub shutdown_grace: Duration,
    pub call_allowance: Duration,
}

const UNBOUNDED_GRACE: Duration = Duration::from_secs(30 * 365 * 24 * 60 * 60);

fn accept_backoff() -> Backoff {
    Backoff::new(
        Duration::from_millis(ACCEPT_BACKOFF_MS),
        Duration::from_millis(MAX_ACCEPT_BACKOFF_MS),
        Duration::ZERO,
    )
}

#[derive(Clone, Debug, Default)]
pub struct ShutdownDeadline(Arc<OnceLock<Instant>>);

impl ShutdownDeadline {
    pub fn start(&self, grace: Duration) -> Instant {
        *self
            .0
            .get_or_init(|| Instant::now() + grace.min(UNBOUNDED_GRACE))
    }

    #[must_use]
    pub fn get(&self) -> Option<Instant> {
        self.0.get().copied()
    }
}

struct CallLimits {
    frame: FrameLimits,
    allowance: CallAllowance,
}

type ConnectionTasks = JoinSet<Result<(), ConnectionError>>;

pub struct BrokerServer {
    source: ServerSource,
    limits: ServerLimits,
    deadline: ShutdownDeadline,
    allowance: CallAllowance,
    open_connections: watch::Sender<usize>,
}

enum ServerSource {
    Fixed {
        broker: Arc<Broker>,
        identities: Arc<BTreeMap<u32, MappedPeer>>,
    },
    Generations(Arc<Coordination>),
}

impl BrokerServer {
    pub fn new(
        broker: Arc<Broker>,
        identities: BTreeMap<u32, MappedPeer>,
        limits: ServerLimits,
    ) -> Result<Self, ServerError> {
        limits
            .frame
            .validate()
            .map_err(|source| ServerError::InvalidFrameLimits { source })?;
        if limits.max_connections == 0
            || limits.max_connections > HARD_MAX_CONNECTIONS
            || limits.shutdown_grace.is_zero()
        {
            return Err(ServerError::InvalidLimits);
        }
        Ok(Self {
            source: ServerSource::Fixed {
                broker,
                identities: Arc::new(identities),
            },
            limits,
            deadline: ShutdownDeadline::default(),
            allowance: CallAllowance::new(limits.call_allowance),
            open_connections: watch::Sender::new(0),
        })
    }

    pub(crate) fn for_generations(
        coordination: Arc<Coordination>,
        limits: ServerLimits,
    ) -> Result<Self, ServerError> {
        let active = coordination.active();
        let mut server = Self::new(
            Arc::clone(&active.ready.broker),
            active.ready.identities.clone(),
            limits,
        )?;
        server.source = ServerSource::Generations(coordination);
        Ok(server)
    }

    #[must_use]
    pub fn with_shutdown_deadline(mut self, deadline: ShutdownDeadline) -> Self {
        self.deadline = deadline;
        self
    }

    pub(crate) fn open_connections(&self) -> watch::Receiver<usize> {
        self.open_connections.subscribe()
    }

    pub(crate) fn call_allowance(&self) -> CallAllowance {
        self.allowance.clone()
    }

    pub async fn serve<F>(self, listener: UnixListener, shutdown: F) -> Result<(), ServerError>
    where
        F: Future<Output = ()> + Send,
    {
        let semaphore = Semaphore::refusing("broker.connections", self.limits.max_connections);
        let mut tasks = JoinSet::new();
        let mut backoff = accept_backoff();
        let refusal = capacity_refusal(self.limits.frame)
            .await
            .map_err(|source| ServerError::InvalidFrameLimits { source })?;
        tokio::pin!(shutdown);

        loop {
            self.open_connections.send_replace(tasks.len());
            tokio::select! {
                () = &mut shutdown => break,
                // Without this branch, a finished connection's outcome is only logged once the next
                // connection arrives, delaying the failure an operator must act on.
                Some(result) = tasks.join_next(), if !tasks.is_empty() => observe_task(result),
                accepted = listener.accept() => {
                    let stream = match accepted {
                        Ok((stream, _)) => {
                            backoff.reset();
                            stream
                        }
                        Err(source) => {
                            let Some(kind) = retryable_accept_error(&source) else {
                                return Err(ServerError::Accept { source });
                            };
                            let delay = backoff.next_delay(Duration::ZERO);
                            dekopon_core::warn_event!(
                                event: "broker_accept_retried",
                                class: kind,
                                error: &source,
                                backoff_ms = delay.as_millis() as u64
                            );
                            tokio::time::sleep(delay).await;
                            continue;
                        }
                    };
                    self.admit(stream, &semaphore, &refusal, &mut tasks);
                }
            }
        }
        let deadline = self.deadline.start(self.limits.shutdown_grace);
        self.allowance.start();
        self.admit_backlog(listener, &semaphore, &refusal, &mut tasks);

        let drain = async {
            while let Some(result) = tasks.join_next().await {
                observe_task(result);
            }
        };
        match timeout_at(deadline, drain).await {
            Ok(()) if Instant::now() < deadline => Ok(()),
            Ok(()) => Err(ServerError::ShutdownTimeout),
            Err(_) => {
                tasks.abort_all();
                while tasks.join_next().await.is_some() {}
                Err(ServerError::ShutdownTimeout)
            }
        }
    }
}

impl BrokerServer {
    fn admit(
        &self,
        stream: UnixStream,
        semaphore: &Semaphore<Refuse>,
        refusal: &[u8],
        tasks: &mut ConnectionTasks,
    ) {
        let Ok(permit) = semaphore.try_acquire() else {
            let refused = refuse_over_capacity(stream, refusal);
            dekopon_core::warn_event!(
                event: "broker_connection_rejected",
                class: "connection_limit",
                refusal.written = refused
            );
            return;
        };
        let limits = CallLimits {
            frame: self.limits.frame,
            allowance: self.allowance.clone(),
        };
        match &self.source {
            ServerSource::Generations(coordination) => {
                let coordination = Arc::clone(coordination);
                let generation = coordination.active();
                tasks.spawn(async move {
                    let _permit = permit;
                    handle(
                        stream,
                        &generation.ready.broker,
                        &generation.ready.github_logins,
                        &generation.ready.identities,
                        limits,
                        Some(&coordination),
                    )
                    .await
                });
            }
            ServerSource::Fixed { broker, identities } => {
                let broker = Arc::clone(broker);
                let identities = Arc::clone(identities);
                tasks.spawn(async move {
                    let _permit = permit;
                    handle(
                        stream,
                        &broker,
                        &GithubLogins::new(),
                        &identities,
                        limits,
                        None,
                    )
                    .await
                });
            }
        }
    }

    // A peer whose connect completed before admission closed is already connected and may have
    // written its request, so it is served rather than reset with the listener.
    fn admit_backlog(
        &self,
        listener: UnixListener,
        semaphore: &Semaphore<Refuse>,
        refusal: &[u8],
        tasks: &mut ConnectionTasks,
    ) {
        let Ok(listener) = listener.into_std() else {
            return;
        };
        while let Ok((stream, _)) = listener.accept() {
            if let Ok(stream) = stream
                .set_nonblocking(true)
                .and_then(|()| UnixStream::from_std(stream))
            {
                self.admit(stream, semaphore, refusal, tasks);
            }
        }
    }
}

async fn capacity_refusal(limits: FrameLimits) -> Result<Vec<u8>, ProtocolError> {
    let mut frame = Vec::new();
    write_frame(
        &mut frame,
        &ResponseEnvelope::error(
            ERROR_CAPACITY_EXHAUSTED,
            "the broker is at its connection limit; this call did not run",
        ),
        limits,
    )
    .await?;
    Ok(frame)
}

// One non-blocking write into a fresh socket's empty buffer: the refusal never waits for a permit,
// a task or the peer.
fn refuse_over_capacity(stream: UnixStream, frame: &[u8]) -> bool {
    stream
        .into_std()
        .and_then(|mut stream| io::Write::write(&mut stream, frame))
        .is_ok_and(|written| written == frame.len())
}

fn observe_task(result: Result<Result<(), ConnectionError>, tokio::task::JoinError>) {
    let outcome = dekopon_core::TaskOutcome::from_join(result);
    match outcome {
        dekopon_core::TaskOutcome::Completed => {}
        dekopon_core::TaskOutcome::Failed(error) => {
            dekopon_core::warn_event!(
                event: "broker_connection_failed",
                class: error.category(),
                error: &error
            );
        }
        failure @ (dekopon_core::TaskOutcome::Panicked | dekopon_core::TaskOutcome::Cancelled) => {
            dekopon_core::error_event!(
                event: "broker_connection_failed",
                class: failure.category()
            )
        }
    }
}

const fn protocol_error_kind(error: &ProtocolError) -> &'static str {
    match error {
        ProtocolError::InvalidFrameLimit { .. } => "invalid-frame-limit",
        ProtocolError::ZeroTimeout => "zero-timeout",
        ProtocolError::Timeout => "timeout",
        ProtocolError::Io { .. } => "io",
        ProtocolError::EmptyFrame => "empty-frame",
        ProtocolError::FrameTooLarge { .. } => "frame-too-large",
        ProtocolError::Serialize { .. } => "serialize",
        ProtocolError::Deserialize { .. } => "deserialize",
        ProtocolError::DescriptorsTruncated => "descriptors-truncated",
        ProtocolError::TooManyDescriptors => "too-many-descriptors",
        ProtocolError::MissingStreamDescriptors => "missing-stream-descriptors",
        ProtocolError::SpoolTooLarge => "spool-too-large",
        ProtocolError::UnexpectedDescriptors => "unexpected-descriptors",
        ProtocolError::DescriptorIndex => "descriptor-index",
        ProtocolError::DescriptorFlags { .. } => "descriptor-flags",
        ProtocolError::TooManyAssetRows => "too-many-asset-rows",
        ProtocolError::TooManyAskedRequests => "too-many-asked-requests",
        ProtocolError::UnknownAssetIndex => "unknown-asset-index",
        ProtocolError::UnreferencedAsset => "unreferenced-asset",
        ProtocolError::DuplicateAssetRow => "duplicate-asset-row",
    }
}

const fn carry_error_code(error: &CarryError) -> &'static str {
    match error {
        CarryError::Refused(_) => ERROR_UNAUTHENTICATED,
        CarryError::Quota(_) => ERROR_STORAGE_QUOTA,
        failed if failed.may_pass() => ERROR_STORAGE_IO,
        CarryError::Task(_) | CarryError::Failed(_) => ERROR_STORAGE_CORRUPT,
    }
}

fn report_command_run_failure(word: &str, error: &dekopon_broker_host::BrokerHostError) {
    dekopon_core::warn_event!(
        target: "dekopon_brokerd::audit",
        {
            audit.event = "command.resolve.failed",
            command.word = %word,
            error.kind = "provider",
            error = %dekopon_core::error_chain(error),
        },
        "command.resolve.failed"
    );
}

fn claim_is_valid(attestation: Option<&Attestation>, proposal: Option<&InvocationId>) -> bool {
    attestation.is_none_or(|claim| {
        claim.is_well_formed()
            && proposal.map_or_else(|| claim.invocation.is_none(), |id| claim.binds(id))
    })
}

async fn refuse_invalid_claim(
    stream: &mut DescriptorStream,
    limits: FrameLimits,
) -> Result<(), ConnectionError> {
    stream
        .write_frame(
            &ResponseEnvelope::error(ERROR_INVALID_REQUEST, "attestation is invalid"),
            &[],
            limits,
        )
        .await
        .map_err(ConnectionError::Write)?;
    Err(ConnectionError::InvalidRequest)
}

fn invocation_span(
    id: &InvocationId,
    trace_parent: TraceParent,
    attestation: Option<&Attestation>,
) -> tracing::Span {
    let span = tracing::info_span!(
        "broker.invocation",
        outcome = tracing::field::Empty,
        otel.status_code = tracing::field::Empty,
        invocation = %id,
        capability = tracing::field::Empty,
        broker.refusal = tracing::field::Empty,
        trace = %trace_parent.trace(),
        subject = attestation.map(|claim| tracing::field::display(&claim.subjects)),
        agent = attestation.map(|claim| tracing::field::display(&claim.agent)),
    );
    adopt_trace_parent(&span, trace_parent);
    span
}

fn adopt_trace_parent(span: &tracing::Span, parent: TraceParent) {
    if let Err(error) = span.set_parent(dekopon_telemetry::remote_context(TraceContextParts {
        trace_id: parent.trace_id(),
        span_id: parent.parent_id(),
        flags: parent.flags(),
    })) {
        tracing::debug!(
            name: "broker.trace.parent.ignored",
            error = %error,
            "broker.trace.parent.ignored"
        );
    }
}

#[expect(
    clippy::too_many_lines,
    reason = "reshaped by the unit that next rewrites this"
)]
async fn handle(
    stream: UnixStream,
    broker: &Broker,
    github_logins: &GithubLogins,
    identities: &BTreeMap<u32, MappedPeer>,
    CallLimits {
        frame: limits,
        allowance,
    }: CallLimits,
    coordination: Option<&Coordination>,
) -> Result<(), ConnectionError> {
    let credentials = stream
        .peer_cred()
        .map_err(|source| ConnectionError::PeerCredentials { source })?;
    let uid = credentials.uid();
    let mut stream = DescriptorStream::new(stream);
    let Some(peer) = identities.get(&uid) else {
        // The wire refusal is deliberately opaque; an unmapped UID is also the usual reason a
        // broker's readiness probe fails, since it connects as the broker's own UID.
        dekopon_core::warn_event!(
            event: "broker_peer_unmapped",
            class: "unmapped-uid",
            peer.uid = uid
        );
        stream
            .write_frame(
                &ResponseEnvelope::error(
                    ERROR_UNAUTHENTICATED,
                    "peer is not mapped by broker policy",
                ),
                &[],
                limits,
            )
            .await
            .map_err(ConnectionError::Write)?;
        return Ok(());
    };
    let received = stream
        .read_frame::<RequestEnvelope>(limits)
        .await
        .and_then(|(request, descriptors)| ReceivedRequest::admit(request, descriptors));
    let ReceivedRequest {
        request,
        descriptors,
        streams,
    } = match received {
        Ok(request) => request,
        Err(error) => {
            // Timeout, oversized frame, and bad JSON share one wire code; only the bounded message
            // is logged, never the frame's bytes, so decoding can't leak data.
            dekopon_core::warn_event!(
                event: "broker_request_frame_invalid",
                class: protocol_error_kind(&error),
                error: &error
            );
            stream
                .write_frame(
                    &ResponseEnvelope::error(ERROR_INVALID_REQUEST, "request frame is invalid"),
                    &[],
                    limits,
                )
                .await
                .map_err(ConnectionError::Write)?;
            return Err(ConnectionError::InvalidRequest);
        }
    };
    let call = allowance.begin();
    let management_request = matches!(
        request.request,
        BrokerRequest::ManageSpools { .. } | BrokerRequest::ObserveGeneration
    );
    if management_request != (request.api_version == ProtocolVersion::V1Alpha3) {
        return refuse_invalid_claim(&mut stream, limits).await;
    }
    if management_request
        && !(peer.is_reconciliation_owner()
            && coordination.is_none_or(|coordination| coordination.owns(uid)))
    {
        dekopon_core::warn_event!(
            event: "broker_generation_refused",
            class: "not-reconciliation-owner",
            peer.uid = uid
        );
        return stream
            .write_frame(
                &ResponseEnvelope::error(
                    ERROR_UNAUTHENTICATED,
                    "peer is not the reconciliation owner",
                ),
                &[],
                limits,
            )
            .await
            .map_err(ConnectionError::Write);
    }
    if matches!(
        request.request,
        BrokerRequest::WouldPass { .. } | BrokerRequest::SignAwsPost { .. }
    ) && !peer.is_reconciliation_owner()
    {
        dekopon_core::warn_event!(
            event: "broker_question_refused",
            class: "not-the-gateway",
            peer.uid = uid
        );
        return stream
            .write_frame(
                &ResponseEnvelope::error(ERROR_UNAUTHENTICATED, "peer is not the gateway"),
                &[],
                limits,
            )
            .await
            .map_err(ConnectionError::Write);
    }
    let context = &peer.context;
    let mut outputs = dekopon_broker_host::asset::AssetOutputs::default();
    let mut workspace_lease = None;
    let response = match request.request {
        BrokerRequest::Capabilities {
            attestation,
            trace_parent,
        } => {
            if !claim_is_valid(attestation.as_ref(), None) {
                return refuse_invalid_claim(&mut stream, limits).await;
            }
            let span = trace_parent.map(|parent| {
                let span = tracing::info_span!("broker.capabilities");
                adopt_trace_parent(&span, parent);
                span
            });
            let _entered = span.as_ref().map(tracing::Span::enter);
            match broker.session_surface(context, peer.attestor.as_ref(), attestation.as_ref()) {
                Ok((capabilities, command_words, command_word_help)) => {
                    if let (Some(_), Some(claim)) = (trace_parent, &attestation) {
                        tracing::info!(
                            name: "broker.capabilities.listed",
                            subject = %claim.subjects.name(),
                            agent = %claim.agent,
                            via = %context.principal(),
                            "broker.capabilities.listed"
                        );
                    }
                    let policy = attestation
                        .as_ref()
                        .map(|_| broker.chat_memory().continuity_policy)
                        .unwrap_or_default();
                    let principal = attestation
                        .as_ref()
                        .and_then(|claim| broker.display_principal(&claim.subjects));
                    let login = principal
                        .as_ref()
                        .and_then(|id| github_logins.get(id))
                        .cloned();
                    let session = attestation.as_ref().and_then(|claim| {
                        let (host, pools) = broker.session_workspaces(
                            context,
                            peer.attestor.as_ref(),
                            claim,
                            &capabilities,
                        )?;
                        Some(
                            dekopon_broker_protocol::workspace_session_key(claim).map(|key| {
                                move || {
                                    let retired = host.retired_workspaces(&pools);
                                    host.hold_workspaces(pools, &key)
                                        .map(|lease| (lease, retired))
                                }
                            }),
                        )
                    });
                    drop(_entered);
                    let held = match session {
                        None => Ok(None),
                        Some(Err(error)) => Err(error),
                        Some(Ok(hold)) => dekopon_concurrency::offload(hold)
                            .await
                            .map_err(io::Error::other)
                            .and_then(|result| result.map(Some).map_err(io::Error::other)),
                    };
                    match held {
                        Err(error) => {
                            dekopon_core::warn_event!(
                                event: "broker_workspace_session_failed",
                                class: error.kind(),
                                error: &error
                            );
                            ResponseEnvelope::error(
                                ERROR_CAPACITY_EXHAUSTED,
                                "workspace session unavailable, try again later",
                            )
                        }
                        Ok(held) => {
                            let (lease, emptied) = held.unzip();
                            workspace_lease = lease;
                            let mut reply = ResponseEnvelope::chat_capabilities(
                                capabilities,
                                command_words,
                                command_word_help,
                                principal,
                            )
                            .with_continuity_policy(policy)
                            .with_github_login(login)
                            .with_space(broker.space_grants(
                                context,
                                peer.attestor.as_ref(),
                                attestation.as_ref(),
                            ))
                            .with_memories(broker.session_memories(
                                context,
                                peer.attestor.as_ref(),
                                attestation.as_ref(),
                            ))
                            .with_retired_workspaces(
                                emptied.into_iter().flatten().map(retired).collect(),
                            );
                            if let dekopon_broker_protocol::BrokerResponse::Capabilities {
                                workspace_lease: held,
                                ..
                            } = &mut reply.response
                            {
                                *held = workspace_lease.is_some();
                            }
                            reply
                        }
                    }
                }
                Err(_)
                    if attestation
                        .as_ref()
                        .is_some_and(|claim| broker.console_real_scope_refused(context, claim)) =>
                {
                    ResponseEnvelope::error(
                        ERROR_UNAUTHENTICATED,
                        dekopon_broker::CONSOLE_REAL_SCOPE_REFUSAL,
                    )
                }
                Err(refusal) => ResponseEnvelope::session_refused(&refusal.session),
            }
        }
        BrokerRequest::Run {
            attestation,
            invocation,
            trace_parent,
            word,
            argv,
            assets,
            sends_remaining,
            streams: _,
        } => {
            use dekopon_broker_protocol::{Arg, RunOutcome};
            if !claim_is_valid(attestation.as_ref(), Some(&invocation)) {
                return refuse_invalid_claim(&mut stream, limits).await;
            }
            let span = invocation_span(&invocation, trace_parent, attestation.as_ref());
            // An alias is recorded, refused and reported as the command it runs.
            let resolved = broker.command_word(&word).unwrap_or(&word);
            let command_span = tracing::info_span!(
                parent: &span, "broker.command_run", word = %resolved,
                error.type = tracing::field::Empty,
                outcome = tracing::field::Empty,
                otel.status_code = tracing::field::Empty
            );
            let argv = argv
                .into_iter()
                .map(|argument| match argument {
                    Arg::Text(text) => text,
                    Arg::Asset(index) => {
                        format!("chat-asset:{}", assets[usize::from(index.get())].id)
                    }
                })
                .collect::<Vec<_>>();
            let parsing = broker
                .resolve_command(
                    context,
                    peer.attestor.as_ref(),
                    attestation.as_ref(),
                    dekopon_broker::CommandLine {
                        word: &word,
                        argv: &argv,
                        stdin_piped: streams
                            .as_ref()
                            .is_some_and(|streams| streams.stdin.is_some()),
                    },
                )
                .instrument(command_span.clone());
            let (parsed, outcome) = tokio::select! {
                biased;
                parsed = parsing => parsed,
                () = call.spent() => (Err(BrokerHostError::BrokerStopping), SpanOutcome::OutcomeUnknown),
            };
            let reason = match &parsed {
                Ok(CommandRunOutcome::Proposed { .. }) => None,
                Ok(CommandRunOutcome::Rendered { status, .. }) => {
                    (*status != 0).then_some("rendered")
                }
                Ok(CommandRunOutcome::Failed { .. }) => Some("failed"),
                Err(_) => Some("error"),
            };
            if let Some(reason) = reason {
                command_span.record("error.type", reason);
            }
            outcome.record(&command_span);
            if !matches!(&parsed, Ok(CommandRunOutcome::Proposed { .. })) {
                outcome.record(&span);
            }
            let (capability, input, secret_use, memory) = match parsed {
                Ok(CommandRunOutcome::Proposed {
                    capability,
                    input,
                    secret_use,
                    memory,
                }) => (capability, input, secret_use, memory),
                Ok(CommandRunOutcome::Rendered {
                    stdout,
                    stderr,
                    status,
                }) => {
                    return answer_run(
                        &mut stream,
                        limits,
                        RunOutcome::Rendered {
                            stdout,
                            stderr,
                            status,
                        },
                    )
                    .await;
                }
                Ok(CommandRunOutcome::Failed { error }) => {
                    return answer_run(&mut stream, limits, RunOutcome::Refused { error }).await;
                }
                Err(error @ BrokerHostError::BrokerStopping) => {
                    command_span.in_scope(|| report_command_run_failure(resolved, &error));
                    let error = dekopon_broker_protocol::ComponentFailure {
                        code: dekopon_broker_protocol::ERROR_BROKER_STOPPING.to_owned(),
                        message: "The broker is restarting. Nothing ran. Run it again in a moment."
                            .to_owned(),
                    };
                    return answer_run(&mut stream, limits, RunOutcome::Refused { error }).await;
                }
                Err(error @ BrokerHostError::UnknownCommandWord { .. }) => {
                    command_span.in_scope(|| report_command_run_failure(resolved, &error));
                    return answer_run(&mut stream, limits, RunOutcome::NotFound).await;
                }
                Err(error @ dekopon_broker_host::BrokerHostError::MemoryBudgetExhausted { .. }) => {
                    command_span.in_scope(|| report_command_run_failure(resolved, &error));
                    return answer_run(
                        &mut stream,
                        limits,
                        RunOutcome::Refused {
                            error: dekopon_broker_protocol::ComponentFailure {
                                code: dekopon_broker_protocol::ERROR_HOST_MEMORY.to_owned(),
                                // The agent is shown the message and never the code.
                                message: "host-memory-budget: The broker is out of memory right now. Nothing ran. Try again in a moment.".to_owned(),
                            },
                        },
                    )
                    .await;
                }
                Err(error) => {
                    command_span.in_scope(|| report_command_run_failure(resolved, &error));
                    return answer_run(
                        &mut stream,
                        limits,
                        RunOutcome::Refused {
                            error: dekopon_broker_protocol::ComponentFailure {
                                code: dekopon_broker_protocol::ERROR_COMMAND_FAILED.to_owned(),
                                message: "command word could not be run".to_owned(),
                            },
                        },
                    )
                    .await;
                }
            };
            span.record("capability", capability.as_str());
            let refusal = span.in_scope(|| {
                broker.proposal_refusal(
                    context,
                    peer.attestor.as_ref(),
                    attestation.as_ref(),
                    resolved,
                    &capability,
                )
            });
            if let Some(stderr) = refusal {
                SpanOutcome::RefusedByPolicy.record(&span);
                span.record(
                    "broker.refusal",
                    dekopon_core::bounded_attribute(&stderr).as_ref(),
                );
                return answer_run(
                    &mut stream,
                    limits,
                    RunOutcome::Rendered {
                        stdout: String::new(),
                        stderr,
                        status: 127,
                    },
                )
                .await;
            }
            let reported = (capability.clone(), input.clone(), secret_use.clone());
            let invocation = dekopon_broker_protocol::InvocationRequest {
                id: invocation,
                trace_parent,
                capability,
                input,
                secret_use,
                memory,
            };
            if !claim_is_valid(attestation.as_ref(), Some(&invocation.id)) {
                return refuse_invalid_claim(&mut stream, limits).await;
            }
            let parent = invocation.id.clone();
            let (cancel, signal) = watch::channel(false);
            let (upcalls, requests) = dekopon_concurrency::Queue::backpressure("broker.upcalls", 1);
            let operation = broker
                .invoke(
                    context,
                    peer.attestor.as_ref(),
                    attestation.as_ref(),
                    invocation,
                    dekopon_broker_host::asset::AssetInputs {
                        rows: assets,
                        descriptors,
                        sends_remaining,
                        streams,
                        cancel: Some(signal),
                        call: call.clone(),
                        upcalls: Some(upcalls),
                    },
                )
                .instrument(span.clone());
            let upcaller = Upcaller {
                parent: &parent,
                span: &span,
                limits,
                call: &call,
            };
            let outcome = upcaller
                .converse(&mut stream, operation, requests, &cancel)
                .await;
            outcome
                .as_ref()
                .map_or_else(|error| error.span_outcome(), |invoked| invoked.span_outcome)
                .record(&span);
            match outcome {
                Ok(outcome) => {
                    outputs = outcome.assets;
                    ResponseEnvelope {
                        api_version: ProtocolVersion::V1Alpha2,
                        response: dekopon_broker_protocol::BrokerResponse::Ran {
                            outcome: RunOutcome::Invoked {
                                capability: reported.0,
                                input: reported.1,
                                secret_use: reported.2,
                                result: outcome.result,
                                attached: std::mem::take(&mut outputs.attached),
                                removed: std::mem::take(&mut outputs.removed),
                                sent: std::mem::take(&mut outputs.sent),
                            },
                        },
                    }
                }
                Err(error) => return write_broker_failure(&mut stream, limits, error).await,
            }
        }
        BrokerRequest::Invoke {
            attestation,
            invocation,
            assets,
            sends_remaining,
            streams: _,
        } => {
            if !claim_is_valid(attestation.as_ref(), Some(&invocation.id)) {
                return refuse_invalid_claim(&mut stream, limits).await;
            }
            let span = invocation_span(
                &invocation.id,
                invocation.trace_parent,
                attestation.as_ref(),
            );
            span.record("capability", invocation.capability.as_str());
            let parent = invocation.id.clone();
            let (cancel, signal) = watch::channel(false);
            let (upcalls, requests) = dekopon_concurrency::Queue::backpressure("broker.upcalls", 1);
            let operation = broker
                .invoke(
                    context,
                    peer.attestor.as_ref(),
                    attestation.as_ref(),
                    invocation,
                    dekopon_broker_host::asset::AssetInputs {
                        rows: assets,
                        descriptors,
                        sends_remaining,
                        streams,
                        cancel: Some(signal),
                        call: call.clone(),
                        upcalls: Some(upcalls),
                    },
                )
                .instrument(span.clone());
            let upcaller = Upcaller {
                parent: &parent,
                span: &span,
                limits,
                call: &call,
            };
            let outcome = upcaller
                .converse(&mut stream, operation, requests, &cancel)
                .await;
            outcome
                .as_ref()
                .map_or_else(|error| error.span_outcome(), |invoked| invoked.span_outcome)
                .record(&span);
            match outcome {
                Ok(outcome) => {
                    outputs = outcome.assets;
                    ResponseEnvelope::invocation(
                        outcome.result,
                        std::mem::take(&mut outputs.attached),
                        std::mem::take(&mut outputs.removed),
                        std::mem::take(&mut outputs.sent),
                    )
                }
                Err(error) => return write_broker_failure(&mut stream, limits, error).await,
            }
        }
        BrokerRequest::ManageSpools { action } => match broker.manage_spools(action).await {
            Ok(entries) => ResponseEnvelope {
                api_version: ProtocolVersion::V1Alpha3,
                response: dekopon_broker_protocol::BrokerResponse::Spools { entries },
            },
            Err(error) => ResponseEnvelope::error(ERROR_STORAGE_IO, error.to_string()),
        },
        BrokerRequest::ResolveWriter {
            writer,
            trace_parent,
        } => {
            let span = tracing::info_span!("broker.resolve_writer", subject = %writer);
            if let Some(parent) = trace_parent {
                adopt_trace_parent(&span, parent);
            }
            let resolution =
                span.in_scope(|| broker.resolve_writer(peer.attestor.as_ref(), &writer));
            ResponseEnvelope {
                api_version: ProtocolVersion::V1Alpha2,
                response: dekopon_broker_protocol::BrokerResponse::Writer { resolution },
            }
        }
        BrokerRequest::ObserveGeneration => ResponseEnvelope {
            api_version: ProtocolVersion::V1Alpha3,
            response: dekopon_broker_protocol::BrokerResponse::Generation(match coordination {
                Some(owner) => owner.observed(),
                None => Generation {
                    digest: String::new(),
                    files: Vec::new(),
                    people: BTreeSet::new(),
                    outcome: GenerationOutcome::Refused,
                },
            }),
        },
        BrokerRequest::UpcallResult { .. } => {
            dekopon_core::warn_event!(
                event: "broker_request_frame_invalid",
                class: "unexpected-upcall-result"
            );
            stream
                .write_frame(
                    &ResponseEnvelope::error(ERROR_INVALID_REQUEST, "request frame is invalid"),
                    &[],
                    limits,
                )
                .await
                .map_err(ConnectionError::Write)?;
            return Err(ConnectionError::InvalidRequest);
        }
        BrokerRequest::CarryWorkspace {
            attestation,
            trace_parent,
            from,
            moved_at_micros,
            threads,
        } => {
            if !claim_is_valid(Some(&attestation), None) {
                return refuse_invalid_claim(&mut stream, limits).await;
            }
            let span = tracing::info_span!(
                "broker.workspace.carry",
                trace = %trace_parent.trace(),
                subject = %attestation.subjects,
                agent = %attestation.agent,
            );
            adopt_trace_parent(&span, trace_parent);
            let carry = WorkspaceCarry {
                from,
                moved_at: std::time::UNIX_EPOCH + Duration::from_micros(moved_at_micros),
                threads,
            };
            match broker
                .carry_workspace(context, peer.attestor.as_ref(), &attestation, carry)
                .instrument(span)
                .await
            {
                Ok(_carried) => ResponseEnvelope::carried(),
                Err(error) => ResponseEnvelope::error(carry_error_code(&error), error.to_string()),
            }
        }
        BrokerRequest::SignAwsPost {
            attestation,
            trace_parent,
            target,
            sha256,
        } => {
            if !claim_is_valid(Some(&attestation), None) {
                return refuse_invalid_claim(&mut stream, limits).await;
            }
            let span = tracing::info_span!("broker.aws.sign", policy.error_ids = tracing::field::Empty, policy.ids = tracing::field::Empty, policy.allowed = tracing::field::Empty, subject = %attestation.subjects, agent = %attestation.agent, secret = %target.login, server.address = %target.host, url.path = %target.path, otel.status_code = tracing::field::Empty, error.cause = tracing::field::Empty);
            adopt_trace_parent(&span, trace_parent);
            let signing = broker.sign_aws_post(
                (context, peer.attestor.as_ref()),
                &attestation,
                trace_parent,
                (&target, sha256),
                limits.io_timeout,
            );
            let result = tokio::select! {
                () = stream.peer_disconnected() => return Ok(()),
                () = call.spent() => return Ok(()),
                result = signing.instrument(span.clone()) => result,
            };
            if let Err(error) = &result {
                span.record("error.cause", tracing::field::display(error));
                SpanOutcome::Failed.record(&span);
            }
            ResponseEnvelope {
                api_version: ProtocolVersion::V1Alpha2,
                response: dekopon_broker_protocol::BrokerResponse::AwsPost(result),
            }
        }
        BrokerRequest::WouldPass {
            attestation,
            trace_parent,
            invocation,
            question,
        } => {
            if !claim_is_valid(Some(&attestation), Some(&invocation)) {
                return refuse_invalid_claim(&mut stream, limits).await;
            }
            let span = tracing::info_span!(
                "broker.question",
                question.asked_by = %invocation,
                capability = %question.capability,
                trace = %trace_parent.trace(),
                subject = %attestation.subjects,
                agent = %attestation.agent,
            );
            adopt_trace_parent(&span, trace_parent);
            let answer = span.in_scope(|| {
                broker.would_pass(
                    context,
                    peer.attestor.as_ref(),
                    &attestation,
                    &invocation,
                    question,
                )
            });
            match answer {
                Ok(passes) => ResponseEnvelope {
                    api_version: ProtocolVersion::V1Alpha2,
                    response: dekopon_broker_protocol::BrokerResponse::WouldPass { passes },
                },
                Err(error) => ResponseEnvelope::error(ERROR_FOREIGN_CAPABILITY, error.to_string()),
            }
        }
        BrokerRequest::SpoolOutput {
            attestation,
            trace_parent,
            name,
            bytes,
        } => {
            if !claim_is_valid(Some(&attestation), None) {
                return refuse_invalid_claim(&mut stream, limits).await;
            }
            let Some(source) = descriptors.into_iter().next() else {
                return refuse_invalid_claim(&mut stream, limits).await;
            };
            let span = tracing::info_span!(
                "broker.workspace.spool",
                trace = %trace_parent.trace(),
                subject = %attestation.subjects,
                agent = %attestation.agent,
                spool.bytes = bytes,
                outcome = tracing::field::Empty,
            );
            adopt_trace_parent(&span, trace_parent);
            let spool = OutputSpool {
                name,
                source: std::fs::File::from(source),
                bytes,
            };
            match broker
                .spool_output(context, peer.attestor.as_ref(), &attestation, spool)
                .instrument(span.clone())
                .await
            {
                Ok(path) => {
                    span.record("outcome", "written");
                    ResponseEnvelope::spooled(path)
                }
                Err(error) => {
                    let code = match error {
                        SpoolError::AttestationRefused | SpoolError::NotAnAgentChat => {
                            ERROR_UNAUTHENTICATED
                        }
                        SpoolError::Unreadable => ERROR_UNAUTHENTICATED,
                        SpoolError::Absent => ERROR_STORAGE_ABSENT,
                        SpoolError::Quota(_) => ERROR_STORAGE_QUOTA,
                        SpoolError::Task(_) | SpoolError::Failed(_) => ERROR_STORAGE_IO,
                    };
                    span.record("outcome", code);
                    if code != ERROR_STORAGE_ABSENT {
                        dekopon_core::warn_event!(
                            event: "broker_spool_refused",
                            class: code,
                            error: &error
                        );
                    }
                    ResponseEnvelope::error(code, error.to_string())
                }
            }
        }
    };
    use std::os::fd::AsFd;
    let descriptors = outputs
        .files
        .iter()
        .map(|file| file.file().as_fd())
        .chain(workspace_lease.iter().map(AsFd::as_fd))
        .collect::<Vec<_>>();
    match (
        stream.write_frame(&response, &descriptors, limits).await,
        &response.response,
    ) {
        (
            Err(source @ ProtocolError::FrameTooLarge { .. }),
            dekopon_broker_protocol::BrokerResponse::Capabilities { .. },
        ) => {
            let error = ConnectionError::ToolListTooLong(source);
            stream
                .write_frame(
                    &ResponseEnvelope::error(ERROR_TOOL_LIST_TOO_LONG, error.to_string()),
                    &[],
                    limits,
                )
                .await
                .map_err(ConnectionError::Write)?;
            Err(error)
        }
        (written, _) => written.map_err(ConnectionError::Write),
    }
}

struct Upcaller<'a> {
    parent: &'a InvocationId,
    span: &'a tracing::Span,
    limits: FrameLimits,
    call: &'a OpenCall,
}

impl Upcaller<'_> {
    // The hangup detector consumes a byte, so it runs only between upcalls; while one is open the
    // reply read is what notices the gateway leaving.
    async fn converse<F: Future>(
        &self,
        stream: &mut DescriptorStream,
        operation: F,
        mut requests: dekopon_concurrency::Receiver<ScriptRequest>,
        cancel: &watch::Sender<bool>,
    ) -> F::Output {
        tokio::pin!(operation);
        let mut finished = None;
        loop {
            let request = tokio::select! {
                biased;
                outcome = &mut operation => return outcome,
                Some(request) = requests.recv() => request,
                () = stream.peer_disconnected() => break,
            };
            let exchanged = self
                .upcall(stream, &mut operation, &mut finished, request)
                .await;
            let outcome = finished.take();
            if let Err(error) = &exchanged {
                if outcome.is_none() {
                    cancel.send_replace(true);
                }
                dekopon_core::warn_event!(
                    event: "broker_upcall_failed",
                    class: error.kind(),
                    error: error
                );
            }
            if let Some(outcome) = outcome {
                return outcome;
            }
            if exchanged.is_err() {
                return operation.await;
            }
        }
        cancel.send_replace(true);
        operation.await
    }

    async fn upcall<F: Future>(
        &self,
        stream: &mut DescriptorStream,
        operation: &mut Pin<&mut F>,
        finished: &mut Option<F::Output>,
        request: ScriptRequest,
    ) -> Result<(), UpcallError> {
        let ScriptRequest {
            script,
            stdin,
            streams,
            reply,
        } = request;
        let trace_parent = self
            .span
            .in_scope(dekopon_telemetry::current_trace_context)
            .and_then(|parts| TraceParent::new(parts.trace_id, parts.span_id, parts.flags).ok());
        let frame = ResponseEnvelope {
            api_version: ProtocolVersion::V1Alpha2,
            response: dekopon_broker_protocol::BrokerResponse::Upcall {
                parent: self.parent.clone(),
                script,
                trace_parent,
                stdin,
            },
        };
        stream
            .write_frame(&frame, &streams.descriptors(), self.limits)
            .await
            .map_err(UpcallError::Frame)?;
        drop(streams);
        let read = dekopon_concurrency::wait(
            "broker.upcall_reply",
            stream.read_frame_when_ready::<RequestEnvelope>(self.limits),
        )
        .instrument(self.span.clone());
        tokio::pin!(read);
        let received = loop {
            tokio::select! {
                received = &mut read => break received,
                outcome = operation.as_mut(), if finished.is_none() => *finished = Some(outcome),
                () = self.call.spent(), if finished.is_some() => return Ok(()),
            }
        };
        let (envelope, descriptors) = received.map_err(UpcallError::Frame)?;
        match envelope.request {
            BrokerRequest::UpcallResult {
                status,
                stderr,
                usage,
            } => {
                if !descriptors.is_empty() {
                    return Err(UpcallError::Frame(ProtocolError::UnexpectedDescriptors));
                }
                // The guest may already be gone; its exit then has no reader.
                drop(reply.send(UpcallExit {
                    status,
                    stderr,
                    usage,
                }));
                Ok(())
            }
            BrokerRequest::Capabilities { .. }
            | BrokerRequest::Run { .. }
            | BrokerRequest::Invoke { .. }
            | BrokerRequest::CarryWorkspace { .. }
            | BrokerRequest::ManageSpools { .. }
            | BrokerRequest::SpoolOutput { .. }
            | BrokerRequest::ResolveWriter { .. }
            | BrokerRequest::SignAwsPost { .. }
            | BrokerRequest::WouldPass { .. }
            | BrokerRequest::ObserveGeneration => Err(UpcallError::UnexpectedRequest),
        }
    }
}

#[derive(Debug, Error)]
enum UpcallError {
    #[error("an upcall frame failed")]
    Frame(#[source] ProtocolError),
    #[error("the gateway answered an upcall with another request")]
    UnexpectedRequest,
}

impl UpcallError {
    const fn kind(&self) -> &'static str {
        match self {
            Self::Frame(error) => protocol_error_kind(error),
            Self::UnexpectedRequest => "unexpected-request",
        }
    }
}

async fn write_broker_failure(
    stream: &mut DescriptorStream,
    limits: FrameLimits,
    error: BrokerError,
) -> Result<(), ConnectionError> {
    let (code, message) = if let Some(code) = error.storage_failure_code() {
        (
            code,
            if error.storage_namespace_reset() {
                "the storage was damaged and has been reset. Run it again.".to_owned()
            } else {
                format!(
                    "the broker couldn't open this chat's storage ({code}). Tell the operator if it happens again."
                )
            },
        )
    } else {
        (
            ERROR_BROKER_UNAVAILABLE,
            "broker could not durably complete the request".to_owned(),
        )
    };
    stream
        .write_frame(&ResponseEnvelope::error(code, message), &[], limits)
        .await
        .map_err(ConnectionError::Write)?;
    Err(ConnectionError::Broker { source: error })
}

#[derive(Debug, Error)]
enum ConnectionError {
    #[error("peer credentials unavailable")]
    PeerCredentials {
        #[source]
        source: io::Error,
    },
    #[error("invalid request")]
    InvalidRequest,
    #[error("broker failed")]
    Broker {
        #[source]
        source: BrokerError,
    },
    #[error("response write failed")]
    Write(#[source] ProtocolError),
    #[error(
        "the tool list is too long for one message: raise serverLimits.maxFrameBytes in the broker's settings, or grant fewer tools"
    )]
    ToolListTooLong(#[source] ProtocolError),
}

impl ConnectionError {
    const fn category(&self) -> &'static str {
        match self {
            Self::PeerCredentials { .. } => "peer-credentials",
            Self::InvalidRequest => "invalid-request",
            Self::Broker { .. } => "broker",
            Self::Write(_) => "response-write",
            Self::ToolListTooLong(_) => ERROR_TOOL_LIST_TOO_LONG,
        }
    }
}

#[derive(Debug, Error)]
pub enum ServerError {
    #[error("server limits must be positive and valid")]
    InvalidLimits,
    #[error("broker frame limits are invalid")]
    InvalidFrameLimits {
        #[source]
        source: ProtocolError,
    },
    #[error("could not accept a broker connection")]
    Accept {
        #[source]
        source: io::Error,
    },
    #[error("broker connections did not finish within the shutdown grace period")]
    ShutdownTimeout,
}

async fn answer_run(
    stream: &mut DescriptorStream,
    limits: FrameLimits,
    outcome: dekopon_broker_protocol::RunOutcome,
) -> Result<(), ConnectionError> {
    stream
        .write_frame(
            &ResponseEnvelope {
                api_version: ProtocolVersion::V1Alpha2,
                response: dekopon_broker_protocol::BrokerResponse::Ran { outcome },
            },
            &[],
            limits,
        )
        .await
        .map_err(ConnectionError::Write)
}

struct ReceivedRequest {
    request: RequestEnvelope,
    descriptors: Vec<std::os::fd::OwnedFd>,
    streams: Option<Streams>,
}

impl ReceivedRequest {
    fn admit(
        request: RequestEnvelope,
        mut descriptors: Vec<std::os::fd::OwnedFd>,
    ) -> Result<Self, ProtocolError> {
        request.request.validate()?;
        let streams = match &request.request {
            BrokerRequest::Run {
                assets, streams, ..
            } => {
                let streams = Streams::split_from(&mut descriptors, *streams)?;
                if assets.len() != descriptors.len() {
                    return Err(ProtocolError::DescriptorIndex);
                }
                Some(streams)
            }
            BrokerRequest::Invoke { streams, .. } => {
                let streams = streams
                    .map(|shape| Streams::split_from(&mut descriptors, shape))
                    .transpose()?;
                if !descriptors.is_empty() {
                    return Err(ProtocolError::UnexpectedDescriptors);
                }
                streams
            }
            BrokerRequest::SpoolOutput { .. } => {
                if descriptors.len() > 1 {
                    return Err(ProtocolError::UnexpectedDescriptors);
                }
                None
            }
            BrokerRequest::Capabilities { .. }
            | BrokerRequest::CarryWorkspace { .. }
            | BrokerRequest::ManageSpools { .. }
            | BrokerRequest::ResolveWriter { .. }
            | BrokerRequest::SignAwsPost { .. }
            | BrokerRequest::WouldPass { .. }
            | BrokerRequest::UpcallResult { .. }
            | BrokerRequest::ObserveGeneration => {
                if !descriptors.is_empty() {
                    return Err(ProtocolError::UnexpectedDescriptors);
                }
                None
            }
        };
        Ok(Self {
            request,
            descriptors,
            streams,
        })
    }
}

#[test]
fn only_transient_carry_failures_report_storage_io() {
    use dekopon_storage_host::Failure;

    for (error, code) in [
        (CarryError::Failed(Failure::Io), ERROR_STORAGE_IO),
        (
            CarryError::Failed(Failure::InvalidPath),
            ERROR_STORAGE_CORRUPT,
        ),
        (CarryError::Refused("not a group DM"), ERROR_UNAUTHENTICATED),
    ] {
        assert_eq!(carry_error_code(&error), code, "{error:?}");
    }
}

#[cfg(test)]
mod accept_tests {
    use super::*;

    #[test]
    fn accept_retries_cap_without_exhausting_and_reset_after_success() {
        let mut backoff = accept_backoff();
        for millis in [100, 200, 400, 800, 1000, 1000, 1000] {
            assert_eq!(
                backoff.next_delay(Duration::ZERO),
                Duration::from_millis(millis)
            );
        }
        backoff.reset();
        assert_eq!(
            backoff.next_delay(Duration::ZERO),
            Duration::from_millis(100)
        );
    }
}

#[cfg(test)]
mod generation_tests {
    use super::*;
    use crate::{
        Mode,
        tests::{ManagedBroker, POLICIES, write_owner_only},
    };
    use dekopon_broker::{AttestorGrant, AuthenticatedContext};
    use dekopon_broker_protocol::{
        BrokerResponse, Generation, GenerationOutcome, ProtocolVersion, read_frame,
    };
    use dekopon_core::Actor;
    use tracing::instrument::WithSubscriber as _;
    use tracing_subscriber::prelude::*;

    fn peer(principal: &str, attestor: Option<AttestorGrant>) -> MappedPeer {
        let principal: dekopon_core::PrincipalId = principal.parse().unwrap();
        MappedPeer {
            context: AuthenticatedContext::new(principal.clone(), Actor::Service { principal })
                .unwrap(),
            attestor,
        }
    }

    async fn exchange(
        coordination: &Coordination,
        mapped: MappedPeer,
        other: MappedPeer,
        request: BrokerRequest,
    ) -> BrokerResponse {
        let (mut client, server) = UnixStream::pair().unwrap();
        let active = coordination.active();
        let uid = client.peer_cred().unwrap().uid();
        let identities = BTreeMap::from([(uid, mapped), (uid + 1, other)]);
        let limits = FrameLimits::default();
        let api_version = if matches!(request, BrokerRequest::WouldPass { .. }) {
            ProtocolVersion::V1Alpha2
        } else {
            ProtocolVersion::V1Alpha3
        };
        let serve = Box::pin(handle(
            server,
            &active.ready.broker,
            &active.ready.github_logins,
            &identities,
            CallLimits {
                frame: limits,
                allowance: CallAllowance::default(),
            },
            Some(coordination),
        ));
        let transact = async {
            write_frame(
                &mut client,
                &RequestEnvelope {
                    api_version,
                    request,
                },
                limits,
            )
            .await
            .unwrap();
            read_frame::<_, ResponseEnvelope>(&mut client, limits)
                .await
                .unwrap()
                .response
        };
        let (served, response) = tokio::join!(serve, transact);
        assert!(matches!(
            served,
            Ok(()) | Err(ConnectionError::InvalidRequest)
        ));
        response
    }

    async fn held_exchange(
        coordination: &Coordination,
        pinned: &Arc<crate::Candidate>,
        (mut client, server): (UnixStream, UnixStream),
        request: BrokerRequest,
    ) -> BrokerResponse {
        let limits = FrameLimits::default();
        let serve = Box::pin(handle(
            server,
            &pinned.ready.broker,
            &pinned.ready.github_logins,
            &pinned.ready.identities,
            CallLimits {
                frame: limits,
                allowance: CallAllowance::default(),
            },
            Some(coordination),
        ));
        let transact = async {
            write_frame(
                &mut client,
                &RequestEnvelope {
                    api_version: ProtocolVersion::V1Alpha3,
                    request,
                },
                limits,
            )
            .await
            .unwrap();
            read_frame::<_, ResponseEnvelope>(&mut client, limits)
                .await
                .unwrap()
                .response
        };
        let (served, response) = tokio::join!(serve, transact);
        served.unwrap();
        response
    }

    async fn held_invocation(
        coordination: &Coordination,
        pinned: &Arc<crate::Candidate>,
        (client, server): (UnixStream, UnixStream),
    ) {
        use dekopon_broker_protocol::{Attestation, InvocationOutcome, StreamDescriptors};
        use std::os::fd::AsFd as _;

        let limits = FrameLimits::default();
        let (stdout, mut receiver) = std::os::unix::net::UnixStream::pair().unwrap();
        let mut client = DescriptorStream::new(client);
        let request = crate::tests::generation_invocation("held-before-revocation", false);
        let claim = Attestation::for_subject(
            dekopon_core::AttestedSubject::one(
                "drn:slack:user:t0123abc:u9xyz".parse().expect("subject"),
            )
            .unwrap(),
            "chat-agent".parse().unwrap(),
        )
        .bound_to(request.id.clone());
        let serve = Box::pin(handle(
            server,
            &pinned.ready.broker,
            &pinned.ready.github_logins,
            &pinned.ready.identities,
            CallLimits {
                frame: limits,
                allowance: CallAllowance::default(),
            },
            Some(coordination),
        ));
        let transact = async {
            client
                .write_frame(
                    &RequestEnvelope::invoke(
                        Some(claim),
                        request,
                        vec![],
                        0,
                        Some(StreamDescriptors { stdin: false }),
                    ),
                    &[stdout.as_fd()],
                    limits,
                )
                .await
                .unwrap();
            drop(stdout);
            let (response, descriptors) =
                client.read_frame::<ResponseEnvelope>(limits).await.unwrap();
            assert!(descriptors.is_empty());
            response.response
        };
        let (served, response) = tokio::join!(serve, transact);
        served.unwrap();
        assert!(matches!(response, BrokerResponse::Invocation { result, .. }
            if result.outcome == InvocationOutcome::Succeeded));
        let mut output = Vec::new();
        std::io::Read::read_to_end(&mut receiver, &mut output).unwrap();
        assert_eq!(output, b"{\"text\":\"HELLO\"}\n");
    }

    fn unauthenticated(response: BrokerResponse) {
        assert!(
            matches!(response, BrokerResponse::Error { code, .. } if code == ERROR_UNAUTHENTICATED)
        );
    }

    #[tokio::test]
    async fn a_deleted_request_gets_the_existing_unknown_request_refusal() {
        use tokio::io::AsyncReadExt as _;

        let fixture = ManagedBroker::gateway();
        fixture.publish_lock('1');
        let (active, report) =
            crate::tests::candidate_or_refusal(&fixture.config(), Mode::Boot).await;
        assert!(report.problems.is_empty(), "{report:?}");
        let active = active.unwrap();
        for operation in ["runCommand", "unknownOperation"] {
            let (mut client, server) = UnixStream::pair().unwrap();
            let limits = FrameLimits::default();
            let serve = Box::pin(handle(
                server,
                &active.ready.broker,
                &active.ready.github_logins,
                &active.ready.identities,
                CallLimits {
                    frame: limits,
                    allowance: CallAllowance::default(),
                },
                None,
            ));
            let transact = async {
                write_frame(&mut client, &serde_json::json!({
                    "apiVersion": "dekopon.dev/broker/v1alpha2",
                    "request": {
                        "operation": operation,
                        "traceParent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
                        "word": "probe",
                        "argv": ["--help"],
                        "stdinPiped": false
                    }
                }), limits).await.unwrap();
                let response = read_frame::<_, ResponseEnvelope>(&mut client, limits)
                    .await
                    .unwrap();
                assert_eq!(
                    response,
                    ResponseEnvelope::error(ERROR_INVALID_REQUEST, "request frame is invalid")
                );
                let mut byte = [0];
                assert_eq!(client.read(&mut byte).await.unwrap(), 0);
            };
            let (served, ()) = tokio::join!(serve, transact);
            assert!(matches!(served, Err(ConnectionError::InvalidRequest)));
        }
    }

    #[tokio::test]
    async fn only_gateway_attestor_peer_can_coordinate_generation_frames() {
        let fixture = ManagedBroker::gateway();
        fixture.publish_lock('1');
        let (active, report) =
            crate::tests::candidate_or_refusal(&fixture.config(), Mode::Boot).await;
        assert!(report.problems.is_empty(), "{report:?}");
        let coordination = Coordination::new(fixture.config(), active.unwrap());
        let active = coordination.active().digest.clone();
        let owner = coordination.active().ready.identities[&crate::current_uid()].clone();
        let strangers = [
            peer("caller", None),
            peer(
                "dekopon-console",
                Some(AttestorGrant {
                    namespaces: Some(vec!["drn:slack:*:t0123abc:*".parse().unwrap()]),
                }),
            ),
        ];
        let capture = dekopon_test_support::CaptureLayer::new();
        async {
            for stranger in &strangers {
                for request in [
                    BrokerRequest::ManageSpools { action: dekopon_broker_protocol::SpoolOperation::List { before: std::time::SystemTime::now(), after: None } },
                    BrokerRequest::ManageSpools { action: dekopon_broker_protocol::SpoolOperation::Remove { id: "example".into() } },
                    BrokerRequest::ObserveGeneration,
                ] {
                    unauthenticated(exchange(&coordination, stranger.clone(), owner.clone(), request).await);
                }
            }
            assert!(matches!(exchange(&coordination, owner.clone(), strangers[0].clone(),
                BrokerRequest::ObserveGeneration).await,
                BrokerResponse::Generation(Generation { digest, outcome: GenerationOutcome::Active, .. }) if digest == active));
        }.with_subscriber(tracing_subscriber::registry().with(capture.clone())).await;
        let refused = capture.events_where(
            "dekopon_brokerd::server",
            &[("message", "broker.generation.refused")],
        );
        assert_eq!(refused.len(), 6);
        for record in refused {
            assert_eq!(record.field("error.type"), Some("not-reconciliation-owner"));
            assert_eq!(
                record.field("peer.uid"),
                Some(crate::current_uid().to_string().as_str())
            );
        }
    }

    #[tokio::test]
    async fn only_the_gateway_with_a_bound_claim_may_ask_what_would_pass() {
        let fixture = ManagedBroker::gateway();
        fixture.publish_lock('1');
        let (active, report) =
            crate::tests::candidate_or_refusal(&fixture.config(), Mode::Boot).await;
        assert!(report.problems.is_empty(), "{report:?}");
        let coordination = Coordination::new(fixture.config(), active.unwrap());
        let gateway = coordination.active().ready.identities[&crate::current_uid()].clone();
        let console = peer("dekopon-console", Some(AttestorGrant { namespaces: None }));
        let invocation: dekopon_core::InvocationId = "asking".parse().unwrap();
        let claim = Attestation::for_subject(
            dekopon_core::AttestedSubject::one("drn:slack:user:t0123abc:u9xyz".parse().unwrap())
                .unwrap(),
            "chat-agent".parse::<dekopon_core::AgentId>().unwrap(),
        );
        let parent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
            .parse::<TraceParent>()
            .unwrap();
        let question = |attestation: &Attestation, provider: &str| BrokerRequest::WouldPass {
            attestation: attestation.clone(),
            trace_parent: parent,
            invocation: invocation.clone(),
            question: dekopon_broker_protocol::SendQuestion {
                provider: provider.parse().unwrap(),
                capability: "cli-probe.upper".parse().unwrap(),
                requests: vec![dekopon_broker_protocol::AskedRequest {
                    method: "POST".to_owned(),
                    url: "https://mail.example/send".to_owned(),
                    headers: BTreeMap::new(),
                    body: String::new(),
                }],
            },
        };
        let bound = claim.bound_to(invocation.clone());
        let ask = |peer: &MappedPeer, request| {
            exchange(&coordination, peer.clone(), console.clone(), request)
        };
        for stranger in [&console, &peer("caller", None)] {
            unauthenticated(ask(stranger, question(&bound, "cli-probe")).await);
        }
        let (spans, _guard) = dekopon_test_support::ExportedSpans::install();
        assert_eq!(
            ask(&gateway, question(&bound, "cli-probe")).await,
            BrokerResponse::WouldPass {
                passes: vec![false]
            }
        );
        assert!(spans.statuses("broker.invocation").is_empty());
        let asked = spans
            .find(
                "broker.question",
                &[("question.asked_by", invocation.as_str())],
            )
            .expect("question names the caller");
        assert_eq!(asked.span_context.trace_id().to_bytes(), parent.trace_id());
        assert_eq!(asked.parent_span_id.to_bytes(), parent.parent_id());
        assert!(
            !asked
                .attributes
                .iter()
                .any(|a| a.key.as_str() == "invocation")
        );
        for (request, refusal) in [
            (question(&claim, "cli-probe"), ERROR_INVALID_REQUEST),
            (question(&bound, "mail"), ERROR_FOREIGN_CAPABILITY),
        ] {
            assert!(matches!(
                ask(&gateway, request).await,
                BrokerResponse::Error { code, .. } if code == refusal
            ));
        }
    }

    #[tokio::test]
    async fn held_owner_sockets_lose_coordination_but_keep_captured_invocation() {
        let fixture = ManagedBroker::gateway();
        fixture.publish_lock('1');
        let (active, report) =
            crate::tests::candidate_or_refusal(&fixture.config(), Mode::Boot).await;
        assert!(report.problems.is_empty(), "{report:?}");
        let coordination = Coordination::new(fixture.config(), active.unwrap());
        let pinned = coordination.active();
        let uid = crate::current_uid();
        let sockets = (0..2)
            .map(|_| UnixStream::pair().unwrap())
            .collect::<Vec<_>>();

        let mut document: serde_json::Value =
            serde_json::from_slice(&std::fs::read(fixture.config()).unwrap()).unwrap();
        document["identities"][0]["principal"] = serde_json::json!("caller");
        document["identities"][0]["actor"] =
            serde_json::json!({"type": "agent", "agent": "brokerd-test"});
        document["identities"][0]
            .as_object_mut()
            .unwrap()
            .remove("attestor");
        crate::tests::write_config(&fixture.config(), &document);
        write_owner_only(
            &fixture.directory.path().join("policies.cedar"),
            POLICIES
                .split("@id(\"chat-agent-upper\")")
                .next()
                .unwrap()
                .replace(
                    "context.via == \"gateway\"",
                    "context.via == \"dekopon-gatewayd\"",
                )
                .as_bytes(),
        );
        let (next, outcome) = crate::tests::reloaded(&coordination).await;
        assert_eq!(outcome, crate::tests::Reload::Applied);
        let reloaded = coordination.active();
        assert_eq!(reloaded.digest, next);
        assert!(!reloaded.ready.identities[&uid].is_reconciliation_owner());

        let capture = dekopon_test_support::CaptureLayer::new();
        async {
            let mut held = sockets.into_iter();
            unauthenticated(
                held_exchange(
                    &coordination,
                    &pinned,
                    held.next().unwrap(),
                    BrokerRequest::ObserveGeneration,
                )
                .await,
            );
            held_invocation(&coordination, &pinned, held.next().unwrap()).await;
        }
        .with_subscriber(tracing_subscriber::registry().with(capture.clone()))
        .await;
        let refused = capture.events_where(
            "dekopon_brokerd::server",
            &[("message", "broker.generation.refused")],
        );
        assert_eq!(refused.len(), 1);
        for record in refused {
            assert_eq!(record.field("error.type"), Some("not-reconciliation-owner"));
            assert_eq!(record.field("peer.uid"), Some(uid.to_string().as_str()));
        }
    }
}

#[cfg(test)]
mod run_admission_tests {
    use super::*;
    use std::os::fd::AsFd as _;
    use tokio::io::AsyncReadExt as _;

    async fn rejected(
        index: u8,
        rows: usize,
        descriptor_count: usize,
    ) -> (ProtocolError, Vec<tokio::net::UnixStream>) {
        let request: RequestEnvelope = serde_json::from_value(serde_json::json!({
            "apiVersion":"dekopon.dev/broker/v1alpha2",
            "request":{"operation":"run", "traceParent":"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01", "invocation":"rejected", "word":"probe", "argv":[{"asset":index}], "assets":(0..rows).map(|id| serde_json::json!({"id":id+1,"contentType":"image/png","encoding":"identity","bytes":0,"origin":"chat","sent":false})).collect::<Vec<_>>(), "sendsRemaining":4,"streams":{"stdin":false}}
        })).unwrap();
        let mut passed = Vec::new();
        let mut observers = Vec::new();
        for _ in 0..descriptor_count {
            let (descriptor, observer) = tokio::net::UnixStream::pair().unwrap();
            passed.push(descriptor);
            observers.push(observer);
        }
        let (sender, receiver) = tokio::net::UnixStream::pair().unwrap();
        let mut sender = DescriptorStream::new(sender);
        let mut receiver = DescriptorStream::new(receiver);
        sender
            .write_frame(
                &request,
                &passed.iter().map(|fd| fd.as_fd()).collect::<Vec<_>>(),
                FrameLimits::default(),
            )
            .await
            .unwrap();
        drop(passed);
        let (request, descriptors) = receiver
            .read_frame::<RequestEnvelope>(FrameLimits::default())
            .await
            .unwrap();
        let error = match ReceivedRequest::admit(request, descriptors) {
            Err(error) => error,
            Ok(_) => panic!("refused frame"),
        };
        (error, observers)
    }

    #[tokio::test]
    async fn an_unknown_index_is_refused_and_closes_every_descriptor() {
        let (error, observers) = rejected(4, 2, 3).await;
        assert!(matches!(error, ProtocolError::UnknownAssetIndex));
        for mut observer in observers {
            assert_eq!(observer.read(&mut [0]).await.unwrap(), 0);
        }
    }

    #[tokio::test]
    async fn a_row_without_its_descriptor_is_refused() {
        let (error, observers) = rejected(0, 1, 1).await;
        assert!(matches!(error, ProtocolError::DescriptorIndex));
        for mut observer in observers {
            assert_eq!(observer.read(&mut [0]).await.unwrap(), 0);
        }
    }
}
