use std::{collections::BTreeMap, sync::Arc, time::Duration};

use dekopon_agent::{
    BrokerLeg, ShellRuntime,
    arrival::AnswerBy,
    prompt::{
        PromptError, PromptLimits, PromptOutcome, ScriptRuntime, SessionInputs, run_prompt_session,
    },
};
use dekopon_broker_protocol::{BrokerClient, ClientError, gateway_control::MESSAGE_CAPABILITY};
use dekopon_core::{Effort, RemoteText, tool_output::Strategy};
use dekopon_model::{
    error::{FailurePhase, InferenceError, ProviderFailure},
    model::{CompletionOptions, LiveText},
};
use dekopon_model_token_governor::{Metering, Refusal};
use dekopon_process::{Limits as ShellLimits, ShellThreads};
use dekopon_shell::{CapabilityInvoker as _, Kept, ScriptOutcome, WholeOutput};

use crate::{
    calls::{Caller, LiveCalls, Origin, Parent, ParentCall, TurnCalls},
    config::{ModelConfig, ResolvedBroker},
    jobs::MayAsk,
    metering::{ChatProviderGovernor, Reports},
    session::{ModelCache, session_conversation},
    threads::{Owner, Ticket, Work},
};

pub(crate) const MODEL_NAME_BYTES: usize = 64;
pub(crate) const UNMOUNTED_MODEL: &str = "unmounted-model";

enum HelperModel<'a> {
    Mounted(&'a crate::routes::MountedModel),
    Unmounted,
    Unknown,
}

impl Origin {
    fn helper_model(&self, name: &str) -> HelperModel<'_> {
        match self.route.mounted.get(name) {
            Some(model) => HelperModel::Mounted(model),
            None if self.routes.models.contains_key(name) => HelperModel::Unmounted,
            None => HelperModel::Unknown,
        }
    }
}

pub(crate) fn named(segment: &str) -> bool {
    let mut bytes = segment.bytes();
    segment.len() <= MODEL_NAME_BYTES
        && bytes
            .next()
            .is_some_and(|first| first.is_ascii_lowercase() || first.is_ascii_digit())
        && bytes.all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'.' | b'_' | b'-')
        })
}

const CUTOFF_MARGIN: Duration = Duration::from_secs(5);
const LAST_CALL: Duration = Duration::from_secs(45);
const ANSWER_LIMIT: usize = 65_536;
const ANSWER_CUT: &str = "\n[gateway: the answer was cut at the size limit]";

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct Task {
    task: String,
    input: String,
    #[serde(default)]
    pub(crate) assets: Vec<String>,
    #[serde(
        default,
        deserialize_with = "requested_effort",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(with = "String", extend("enum" = [
        Effort::None, Effort::Minimal, Effort::Low, Effort::Medium,
        Effort::High, Effort::Xhigh, Effort::Max
    ]))]
    effort: Option<Effort>,
}

fn requested_effort<'de, D: serde::Deserializer<'de>>(
    value: D,
) -> Result<Option<Effort>, D::Error> {
    use serde::{Deserialize as _, de::IntoDeserializer as _};

    let level = String::deserialize(value)?;
    Effort::deserialize(level.into_deserializer()).map(Some)
}

#[derive(Debug)]
pub(crate) enum ChildRefusal {
    Unavailable,
    AccessChanged,
    Finishing,
    RunningForOther(HelperId),
    UnknownModel,
    UnmountedModel,
    UnbudgetedModel,
    Busy,
    OverBudget(Refusal, Result<HelperId, Unavailable>),
    Deadline(Duration),
    Steps(u32),
    Cancelled,
    Stopped(Result<HelperId, Unavailable>),
    Model {
        pickup: Result<HelperId, Unavailable>,
        failure: ModelFailure,
    },
    Failed(String),
}

#[derive(Debug)]
pub(crate) enum ModelFailure {
    AtEffort { effort: Effort, words: RemoteText },
    Other(String),
}

mod pickup;
pub(crate) use pickup::{
    Assignment, Destination, HelperId, HelperTurn, Histories, LogError, ModelChange, Unavailable,
    Undelivered, Viewer, required_grant,
};

mod report;
pub(crate) use report::subagent_span;
mod subagent;
pub(crate) use subagent::{Refused, Subagent};

pub(crate) struct Children {
    pub(crate) jobs: Arc<crate::jobs::Jobs>,
    calls: Arc<LiveCalls>,
    broker: ResolvedBroker,
    models: Arc<ModelCache>,
    metering: Arc<Metering>,
    owner: Arc<Owner>,
    threads: ShellThreads,
}

struct HelperRuntime {
    shell: ShellRuntime<BrokerLeg>,
    tool_output: Arc<Strategy>,
}

impl ScriptRuntime for HelperRuntime {
    fn tool_output(&self) -> Arc<Strategy> {
        Arc::clone(&self.tool_output)
    }

    fn run_script(&self, script: &str, participant: Option<&str>) -> ScriptOutcome {
        self.run_script_with_records(script, participant, None)
    }

    fn run_script_with_records(
        &self,
        script: &str,
        _participant: Option<&str>,
        records: Option<dekopon_process::RecordCommand>,
    ) -> ScriptOutcome {
        self.shell
            .run_for_model_with_records(script, self.tool_output(), records)
    }

    fn keep_output(&self, whole: &WholeOutput, _participant: Option<&str>) -> Kept {
        let leg = &self.shell.invoker;
        leg.job_control()
            .map_or(Kept::Nowhere, |jobs| jobs.keep_output(leg, whole))
    }

    fn take_uncertain_call(&self) -> bool {
        self.shell.take_uncertain_call()
    }

    fn questions(&self) -> Option<&dekopon_shell::Questions> {
        self.shell.questions()
    }

    fn asset_cat_available(&self) -> bool {
        self.shell.asset_cat_available()
    }

    fn fs_put_available(&self) -> bool {
        self.shell.fs_put_available()
    }

    fn authorize_host_action(&self, capability: &str, input: serde_json::Value) -> bool {
        self.shell.authorize_host_action(capability, input)
    }

    fn capability_calls_used(&self) -> u32 {
        self.shell.capability_calls_used()
    }

    fn calls_to_report(&self) -> u32 {
        self.shell.calls_to_report()
    }

    fn command_words(&self) -> Vec<String> {
        self.shell.command_words()
    }

    fn command_word_help(&self) -> BTreeMap<String, String> {
        self.shell.command_word_help()
    }
}

impl Children {
    pub(crate) fn new(calls: Arc<LiveCalls>, runner: &crate::session::SessionRunner) -> Self {
        Self {
            jobs: Arc::clone(&runner.jobs),
            calls,
            broker: runner.broker.clone(),
            models: Arc::clone(&runner.models),
            metering: Arc::clone(&runner.metering),
            owner: Arc::clone(&runner.thread_owner),
            threads: runner.shell_threads.clone(),
        }
    }

    pub(crate) fn available<'a>(
        &self,
        parent: &'a ParentCall,
    ) -> impl Iterator<Item = &'a ModelConfig> {
        parent
            .origin
            .route
            .mounted
            .values()
            .map(|model| model.as_ref())
            .filter(|model| {
                named(model.name())
                    && self
                        .metering
                        .covers(&parent.origin.route.agent, model.name())
            })
    }

    pub(crate) async fn run(
        &self,
        parent: Arc<ParentCall>,
        model: &str,
        task: Assignment,
    ) -> Result<String, ChildRefusal> {
        let outcome = self.execute(parent, model, task).await;
        let ending = report::Ending::of(&outcome);
        ending.record(&tracing::Span::current());
        outcome.map(|result| result.answer)
    }

    async fn execute(
        &self,
        parent: Arc<ParentCall>,
        model: &str,
        task: Assignment,
    ) -> Result<PromptOutcome, ChildRefusal> {
        let config = match parent.origin.helper_model(model) {
            HelperModel::Mounted(config) => config.clone(),
            HelperModel::Unmounted => return Err(ChildRefusal::UnmountedModel),
            HelperModel::Unknown => return Err(ChildRefusal::UnknownModel),
        };
        if !self
            .metering
            .covers(&parent.origin.route.agent, config.name())
        {
            return Err(ChildRefusal::UnbudgetedModel);
        }
        let window = parent.tree.remaining().min(self.broker.frame.io_timeout);
        let budget = window.saturating_sub(CUTOFF_MARGIN);
        if budget.is_zero() {
            return Err(ChildRefusal::Deadline(budget));
        }
        let start = tokio::time::Instant::now();
        let cutoff = start + budget;
        let ticket = self
            .owner
            .reserve(&self.threads)
            .map_err(|_full| ChildRefusal::Busy)?;
        let id = task.id()?;
        let durable = self.calls.histories.for_turn(parent.origin.route.memory);
        let running = Subagent::launch(
            id,
            model,
            task.original_task(),
            cutoff.into_std(),
            budget,
            durable,
        );
        let child = self.child(&parent, config, task, ticket, &running);
        tokio::pin!(child);
        let outcome = tokio::select! {
            biased;
            () = parent.tree.cancelled() => Err(ChildRefusal::Cancelled),
            () = tokio::time::sleep_until(cutoff) => {
                running.child.cancel(subagent::CancelledBy::Deadline);
                if running.child.started.get().is_some() {
                    // The shell returns completed failures on cancellation, so leave half the margin for the reply.
                    let drain = tokio::time::timeout_at(cutoff + CUTOFF_MARGIN / 2, child);
                    match dekopon_concurrency::wait("subagent.cutoff", drain).await {
                        Ok(Ok(_)) => {}
                        Ok(Err(reason)) => tracing::debug!(name: "subagent.stopped.at.cutoff", ?reason, "subagent.stopped.at.cutoff"),
                        Err(error) => tracing::debug!(name: "subagent.still.stopping.at.cutoff", %error, "subagent.still.stopping.at.cutoff"),
                    }
                }
                Err(ChildRefusal::Deadline(budget))
            },
            answer = &mut child => answer,
        };
        if let Some(run) = running.child.started.get() {
            run.report(&running.child, &outcome, start.elapsed());
        }
        outcome.map(|mut result| {
            let files = running.files.take();
            let note = match (&parent.tree.job_artifacts, &parent.origin.assets) {
                _ if files.is_empty() => String::new(),
                (Some(job), _) => {
                    for id in files {
                        job.record(id);
                    }
                    "\n[gateway: `jobs --result` lists the subagent's files]".to_owned()
                }
                (None, Some(assets)) => file_notes(assets, assets.access(), &files),
                (None, None) => String::new(),
            };
            result.answer = bounded(result.answer, ANSWER_LIMIT - note.len());
            result.answer.push_str(&note);
            result
        })
    }

    pub(crate) fn client(&self) -> Result<BrokerClient, ClientError> {
        BrokerClient::new(
            &self.broker.socket_path,
            self.broker.server_uid,
            self.broker.frame,
        )
    }

    async fn runtime(
        &self,
        parent: &ParentCall,
        origin: Origin,
        config: Arc<ModelConfig>,
        running: &subagent::Running,
        run: &crate::jobs::ScopedRun,
    ) -> Result<HelperRuntime, ChildRefusal> {
        let client = self.client().map_err(failed)?;
        let invoker = BrokerLeg::connect(client, parent.claim.clone())
            .await
            .map_err(failed)?
            .with_identifiers(origin.identifiers.clone())
            .with_role(dekopon_agent::AgentRole::Subagent)
            .with_cancel_signal(running.signal.clone());
        let calls = TurnCalls::for_child(Arc::clone(&self.calls), &origin, config);
        let invoker = invoker.with_call_watch(calls.bound(
            &origin.identifiers,
            &origin.route,
            origin.progress.as_ref(),
        ));
        let invoker = crate::jobs::JobContext::for_helper(
            run,
            parent,
            self.broker.clone(),
            calls,
            running.signal.clone(),
            running.files.clone(),
        )
        .ok_or(ChildRefusal::Unavailable)?
        .bind_worker(invoker);
        let calls = parent.tree.calls().clone();
        let route = &parent.origin.route;
        Ok(HelperRuntime {
            shell: ShellRuntime {
                invoker,
                limits: ShellLimits {
                    max_capability_calls: calls.maximum(),
                    timeout: route.script_timeout,
                    ..ShellLimits::default()
                },
                calls,
                threads: self.threads.clone(),
            },
            tool_output: Arc::clone(&route.tool_output),
        })
    }

    async fn child(
        &self,
        parent: &Arc<ParentCall>,
        config: crate::routes::MountedModel,
        task: Assignment,
        ticket: Ticket,
        running: &subagent::Running,
    ) -> Result<PromptOutcome, ChildRefusal> {
        let helper = parent.origin.tally.helper();
        let caller = parent.origin.caller.child(running.child.id);
        let assets = parent
            .origin
            .assets
            .as_ref()
            .map(|assets| Arc::new(assets.helper(&config, running.signal.clone())));
        let origin = Origin {
            assets: assets.clone(),
            caller,
            parent: Some(running.child.id),
            notes: Arc::clone(&running.child.notes),
            tally: Arc::clone(&helper.tally),
            ..(*parent.origin).clone()
        };
        let run = crate::jobs::ScopedRun::new(Arc::clone(&self.jobs), Some(running.child.id));
        let runtime = self
            .runtime(parent, origin, Arc::clone(&config), running, &run)
            .await?;
        let may_ask = may_ask(caller, &runtime.shell);
        let route = &parent.origin.route;
        let limits = PromptLimits {
            max_steps: route.limits.max_steps,
            max_capability_calls: runtime.shell.calls.maximum(),
        };
        let invoker = &runtime.shell.invoker;
        let instructions = invoker.system_instructions(route.instructions.clone());
        let skills = Arc::clone(&route.skills);
        let agent = route.agent.clone();
        let mut options = CompletionOptions::default().with_live_text(LiveText::Hidden);
        if let Some(chat) = parent.claim.as_ref().and_then(|claim| claim.scope.as_ref()) {
            options = options.with_session(
                agent.clone(),
                session_conversation(&chat.conversation, parent.conversation_id()),
            );
        }
        let models = Arc::clone(&self.models);
        let metering = Arc::clone(&self.metering);
        let rt = tokio::runtime::Handle::current();
        let span = tracing::Span::current();
        if let Some(progress) = &parent.origin.progress {
            progress.child_started(config.name());
        }
        let reports = Reports::Helping {
            progress: parent.origin.progress.clone(),
            tally: Arc::clone(&helper.tally),
        };
        let jobs = Arc::clone(&self.jobs);
        let child = Arc::clone(&running.child);
        let live = Arc::clone(&self.calls);
        let owner = Arc::clone(parent);
        let result = ticket
            .spawn_then(
                Work::Turn,
                move || {
                    // A stopped helper's last call reports after its caller has given up, so its thread holds this.
                    let active = helper;
                    span.in_scope(|| {
                        let claim = owner.claim.as_ref();
                        let model = models
                            .client_bound(&config, rt, child.model_watch(), claim)
                            .map_err(failed)?;
                        let model = ChatProviderGovernor::wrap(
                            model,
                            &metering,
                            &agent,
                            &config,
                            Some(reports),
                        );
                        let upstream = model.model_key().upstream().to_owned();
                        let mut attempt = live.histories.open(
                            task,
                            &owner,
                            &runtime.shell.invoker,
                            &child,
                            pickup::Launch {
                                assets: assets.as_ref(),
                                jobs: &jobs,
                                caller,
                                may_ask,
                                model: model.model_key(),
                                tally: &active.tally,
                                default_effort: config.effort(),
                            },
                        )?;
                        let options = options
                            .with_effort(attempt.spawn.effort)
                            .with_prompt_cache_key(&attempt.spawn.cache_key);
                        let save =
                            |step: dekopon_agent::prompt::HelperStep<'_>| child.checkpoint(step);
                        let observe = |messages: &[_]| child.log.lock().update(messages);
                        let inputs = SessionInputs::new(&attempt.prompt, limits)
                            .observing_checkpoint(&observe)
                            .with_system(instructions.as_deref())
                            .with_skills(&skills)
                            .with_steering(child.as_ref())
                            .with_progress(Arc::<crate::progress::Tally>::clone(&active.tally))
                            .with_observer(jobs.steps(caller))
                            .with_cancellation(child.as_ref())
                            .with_options(&options)
                            .with_script_notes(Some(&child.notes))
                            .with_checkpoint(&mut attempt.checkpoint)
                            .with_step_writer(&save)
                            .with_receipt(attempt.receipt.take());
                        let inputs = match &assets {
                            Some(assets) => inputs.with_assets(assets.as_ref()),
                            None => inputs,
                        };
                        let outcome = run_prompt_session(model.as_ref(), &runtime, inputs, &[]).0;
                        let usage = active.tally.usage();
                        span.record("usage.total_tokens", usage.tokens);
                        span.record("usage.cost", usage.dollars);
                        let pending = live.histories.finish(attempt, child, &outcome);
                        Ok::<_, ChildRefusal>(move || {
                            let history = live.histories.publish(pending);
                            Finished {
                                outcome,
                                upstream,
                                effort: options.effort,
                                history,
                            }
                        })
                    })
                },
                |result| result.map(|publish| publish()),
            )
            .map_err(|error| {
                ChildRefusal::Failed(format!(
                    "the child's thread could not start: {}",
                    error.kind()
                ))
            })?
            .await
            .map_err(|error| ChildRefusal::Failed(format!("the child's thread ended: {error}")))
            .and_then(|joined| joined.map_err(failed))
            .inspect_err(|_| {
                running.child.note.lock().details.unavailable =
                    Some(Unavailable::Incomplete.to_string());
            })??;
        if running.child.cancelled_by(subagent::CancelledBy::Stop) && !parent.tree.is_cancelled() {
            return Err(ChildRefusal::Stopped(result.history));
        }
        let outcome = result
            .outcome
            .map_err(|error| refusal(error, result.effort, result.history))?;
        if let Some(progress) = &parent.origin.progress {
            progress.child_answered(&result.upstream);
        }
        Ok(outcome)
    }
}

fn may_ask(caller: Caller, runtime: &ShellRuntime<BrokerLeg>) -> MayAsk {
    match caller {
        Caller::Subagent(Parent::Free(_)) if runtime.invoker.is_granted(MESSAGE_CAPABILITY) => {
            MayAsk::Granted(runtime.calls.clone())
        }
        Caller::Turn | Caller::Job(_) | Caller::Subagent(_) => MayAsk::Ungranted,
    }
}

struct Finished {
    outcome: Result<PromptOutcome, PromptError>,
    upstream: String,
    effort: Option<Effort>,
    history: Result<HelperId, Unavailable>,
}

fn failed(error: impl std::fmt::Display) -> ChildRefusal {
    ChildRefusal::Failed(error.to_string())
}

fn refusal(
    error: PromptError,
    requested: Option<Effort>,
    pickup: Result<HelperId, Unavailable>,
) -> ChildRefusal {
    if let PromptError::Model(InferenceError::OverBudget(refusal))
    | PromptError::OutOfTokens(refusal) = error
    {
        ChildRefusal::OverBudget(refusal, pickup)
    } else if let PromptError::MaxSteps { maximum } = error {
        ChildRefusal::Steps(maximum)
    } else if let PromptError::OutOfTime { allowed } = error {
        ChildRefusal::Deadline(allowed)
    } else if matches!(
        error,
        PromptError::Cancelled | PromptError::Model(InferenceError::Cancelled)
    ) {
        ChildRefusal::Cancelled
    } else if let Some(effort) = requested
        && let PromptError::Model(InferenceError::Provider(ProviderFailure {
            status: Some(400),
            phase: FailurePhase::AwaitingHeaders | FailurePhase::ReadingBody,
            diagnostic: words,
            ..
        })) = error
    {
        ChildRefusal::Model {
            pickup,
            failure: ModelFailure::AtEffort { effort, words },
        }
    } else if matches!(error, PromptError::Model(_) | PromptError::EmptyAnswer) {
        ChildRefusal::Model {
            pickup,
            failure: ModelFailure::Other(error.to_string()),
        }
    } else {
        failed(error)
    }
}

fn prompt(Task { task, input, .. }: Task, answers: AnswerBy, files: &str) -> String {
    let access = if files.is_empty() {
        "You can't see this chat's files, and a".to_owned()
    } else {
        format!("Files shared with you: {files}. A")
    };
    let input = if input.is_empty() {
        String::new()
    } else {
        format!("\n\n[gateway: input]\n{input}")
    };
    let asking = match answers {
        AnswerBy::Message => {
            ". The agent that started you can answer a question: `dekopon agent message parent \"...\"`. \
             The answer comes at one of your next steps or not at all, and your time keeps running, \
             so carry on with what you can"
        }
        AnswerBy::FinalAnswer => "",
    };
    format!(
        "{task}{input}\n\n[gateway: your final answer goes back to the agent that started you; \
         an answer over {ANSWER_LIMIT} bytes is cut. {access} \
         picture or file a command makes for the chat goes back with your answer{asking}]"
    )
}

pub(super) fn file_notes(
    reader: &crate::asset::SessionAssets,
    source: &crate::asset::AssetAccess,
    files: &[u64],
) -> String {
    let mut note = String::new();
    for &id in files {
        let line = match reader.job_asset(source, id) {
            Ok(number) => format!("\n[gateway: chat-asset:{number}]"),
            Err(error) => format!("\n[gateway: asset {id}: {error}]"),
        };
        if note.len() + line.len() + 2 * ANSWER_CUT.len() > ANSWER_LIMIT {
            note.push_str(ANSWER_CUT);
            break;
        }
        note.push_str(&line);
    }
    note
}

fn bounded(mut answer: String, limit: usize) -> String {
    if answer.len() > limit {
        answer.truncate(answer.floor_char_boundary(limit.saturating_sub(ANSWER_CUT.len())));
        answer.push_str(ANSWER_CUT);
    }
    answer
}

#[cfg(test)]
pub(crate) mod tests {
    use std::{
        collections::BTreeMap,
        fs,
        ops::ControlFlow,
        os::unix::fs::PermissionsExt as _,
        path::{Path, PathBuf},
        sync::atomic::{AtomicBool, AtomicUsize, Ordering},
    };

    use dekopon_agent::{CallStart, IdSequence, prompt::Limit};
    use dekopon_broker_protocol::{
        Arg, Attestation, BrokerRequest, BrokerResponse, ChatScopeClaim, ChatTransportKind,
        Conversation, ConversationKind, ConversationLevel, DescriptorStream, FrameLimits,
        ProtocolVersion, RequestEnvelope, ResponseEnvelope, Trigger,
        gateway_control::{LOGS_CAPABILITY, Scope},
    };
    use dekopon_config::LocalCatalog;
    use dekopon_core::{AttestedSubject, InvocationId};
    use dekopon_model::{
        TurnEvent,
        model::{
            AssistantTurn, Backend, ChatModel, CompletionOptions, ModelFunctionCall, ModelKey,
            ModelMessage, ModelTool, ModelToolCall, SessionConversation,
        },
    };
    use dekopon_model_token_governor::{Budget, ModelUsage};
    use dekopon_process::{CallBudget, CancelSignal, TreeContext};
    use parking_lot::Mutex;
    use serde_json::json;
    use tokio::{
        net::UnixListener,
        runtime::Handle,
        sync::{Notify, watch},
    };
    use tracing::Instrument as _;

    use super::*;
    use crate::{
        routes::{BoundRoute, RoutingTable},
        session::{ModelFactory, SessionCancellation, SessionError, SharedModel},
    };

    mod restart;

    pub(crate) const SUBJECT: &str = "drn:slack:user:t0123abc:u9xyz";
    const WAIT: Duration = Duration::from_secs(10);

    #[derive(Default)]
    pub(crate) struct Script {
        callers: Mutex<Vec<Attestation>>,
        tools: Mutex<Vec<Vec<String>>>,
        pub(crate) descriptions: Mutex<Vec<String>>,
        workspace_notices: Mutex<Vec<usize>>,
        options: Mutex<Vec<CompletionOptions>>,
        entered: Notify,
        pub(crate) release: Notify,
        pub(crate) prompts: Mutex<Vec<String>>,
        stopped: AtomicBool,
        calls: AtomicUsize,
    }

    impl Script {
        pub(crate) async fn entered(&self) {
            tokio::time::timeout(WAIT, self.entered.notified())
                .await
                .expect("the child reached its model");
        }

        pub(crate) fn stopped(&self) -> bool {
            self.stopped.load(Ordering::SeqCst)
        }

        pub(crate) fn calls(&self) -> usize {
            self.calls.load(Ordering::SeqCst)
        }
    }

    fn four_message_answer(messages: &[ModelMessage]) -> AssistantTurn {
        let history = messages
            .iter()
            .skip_while(|m| matches!(m, ModelMessage::System { .. }))
            .collect::<Vec<_>>();
        let [
            ModelMessage::User { .. },
            ModelMessage::Assistant { turn },
            ModelMessage::ToolResults {
                tool_call_id,
                content,
            },
            ModelMessage::User { .. },
        ] = history.as_slice()
        else {
            panic!("expected a full four-message window: {history:?}");
        };
        assert_eq!(turn.tool_calls.len(), 1);
        assert_eq!(turn.tool_calls[0].id, *tool_call_id);
        assert!(
            turn.tool_calls[0]
                .function
                .arguments
                .contains("probe create unique-write")
        );
        assert_eq!(content, "comment 81\n[exit code: 0]");
        crate::tests::answer("comment already posted")
    }

    struct Bound {
        tiny: bool,
        script: Arc<Script>,
        runtime: Handle,
        cancel: watch::Receiver<bool>,
    }

    impl ModelFactory for Arc<Script> {
        fn build_for(
            &self,
            model: &Arc<ModelConfig>,
            runtime: Handle,
            cancel: watch::Receiver<bool>,
            claim: Option<&Attestation>,
        ) -> Result<SharedModel, SessionError> {
            self.callers.lock().extend(claim.cloned());
            self.build_bound(model, runtime, cancel)
        }

        fn build_bound(
            &self,
            model: &Arc<ModelConfig>,
            runtime: Handle,
            cancel: watch::Receiver<bool>,
        ) -> Result<SharedModel, SessionError> {
            Ok(Arc::new(Bound {
                tiny: model.name() == "tiny",
                script: Arc::clone(self),
                runtime,
                cancel,
            }))
        }
    }

    impl ChatModel for Bound {
        fn model_key(&self) -> ModelKey {
            ModelKey::new(Backend::OpenAiCompatible, "child-upstream")
        }

        fn complete(
            &self,
            messages: &[ModelMessage],
            tools: &[ModelTool],
            options: &CompletionOptions,
            _on_event: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
        ) -> Result<AssistantTurn, InferenceError> {
            self.script.calls.fetch_add(1, Ordering::SeqCst);
            self.script.options.lock().push(options.clone());
            self.script
                .descriptions
                .lock()
                .push(tools[0].description.clone());
            self.script.workspace_notices.lock().push(messages.iter().filter(|message| {
                matches!(message, ModelMessage::System {content} if content.contains("including unpushed changes"))
            }).count());
            self.script
                .tools
                .lock()
                .push(tools.iter().map(|tool| tool.name.clone()).collect());
            let prompt = serde_json::to_string(messages).unwrap();
            self.script.prompts.lock().push(prompt.clone());
            let usage = Some(ModelUsage {
                input_tokens: Some(1000),
                output_tokens: Some(234),
                ..ModelUsage::default()
            });
            let output = messages.iter().find_map(|message| match message {
                ModelMessage::ToolResults { content, .. } => Some(content),
                ModelMessage::System { .. }
                | ModelMessage::User { .. }
                | ModelMessage::Assistant { .. }
                | ModelMessage::Journal { .. } => None,
            });
            let steps = messages
                .iter()
                .filter(|message| matches!(message, ModelMessage::ToolResults { .. }))
                .count();
            if self.tiny {
                return Ok(four_message_answer(messages));
            }
            if prompt.contains("[write]") && steps == 0 {
                return Ok(crate::tests::script_call("probe create unique-write"));
            }
            if prompt.contains("[two steps]") && steps < 2 {
                let step = steps + 1;
                Ok(AssistantTurn::new(
                    Some(format!("checking part {step}")),
                    vec![ModelToolCall {
                        id: format!("check-{step}").into(),
                        kind: "function".to_owned(),
                        function: ModelFunctionCall {
                            name: "bash".to_owned(),
                            arguments: json!({"command": format!("echo part-$(({step} + 40))")})
                                .to_string(),
                        },
                    }],
                    usage,
                ))
            } else if prompt.contains("[fail again]")
                || prompt.contains("[fail]") && !prompt.contains("[message from your parent agent")
            {
                Err(InferenceError::DeadlineExceeded)
            } else if prompt.contains("[big]") {
                Ok(AssistantTurn::new(
                    Some("€".repeat(30_000)),
                    Vec::new(),
                    usage,
                ))
            } else if (prompt.contains("[jobs]") || prompt.contains("[repeat]"))
                && let Some(output) = output
            {
                Ok(AssistantTurn::new(Some(output.clone()), Vec::new(), usage))
            } else if (prompt.contains("[probe]")
                || prompt.contains("[jobs]")
                || prompt.contains("[repeat]"))
                && output.is_none()
            {
                let command = if prompt.contains("[repeat]") {
                    "wake every 1d review; wake on https://github.com/acme/widget/pull/42 check"
                } else if prompt.contains("[jobs]") {
                    "wait 1; jobs --result 1; kill 1; echo first & echo second & wait"
                } else if prompt.contains("[background]") {
                    "probe hold &"
                } else {
                    "probe"
                };
                Ok(AssistantTurn::new(
                    None,
                    vec![ModelToolCall {
                        id: "probe-call".into(),
                        kind: "function".to_owned(),
                        function: ModelFunctionCall {
                            name: "bash".to_owned(),
                            arguments: json!({"command": command}).to_string(),
                        },
                    }],
                    usage,
                ))
            } else if prompt.contains("[pause]")
                && !prompt.contains("[message from your parent agent")
            {
                self.script.entered.notify_one();
                self.runtime.block_on(async {
                    tokio::time::timeout(WAIT, self.script.release.notified())
                        .await
                        .unwrap();
                });
                Ok(AssistantTurn::new(
                    Some("first".to_owned()),
                    Vec::new(),
                    usage,
                ))
            } else if prompt.contains("[wait on pickup]") && !prompt.contains("correction")
                || prompt.contains("[wait]") && !prompt.contains("[message from your parent agent")
            {
                self.script.entered.notify_one();
                let mut cancel = self.cancel.clone();
                let stopped = self.runtime.block_on(async move {
                    tokio::time::timeout(WAIT, cancel.wait_for(|cancelled| *cancelled))
                        .await
                        .is_ok_and(|seen| seen.is_ok())
                });
                self.script.stopped.store(stopped, Ordering::SeqCst);
                if prompt.contains("[hold cancellation]") {
                    self.runtime.block_on(async {
                        tokio::time::timeout(WAIT, self.script.release.notified())
                            .await
                            .unwrap();
                    });
                }
                Err(InferenceError::Cancelled)
            } else {
                Ok(AssistantTurn::new(
                    Some("child answer".to_owned()),
                    Vec::new(),
                    usage,
                ))
            }
        }
    }

    pub(crate) struct Broker {
        pub(crate) socket: PathBuf,
        pub(crate) requests: Arc<Mutex<Vec<RequestEnvelope>>>,
        pub(crate) workspace: Arc<AtomicBool>,
        pub(crate) relaxed: Arc<AtomicBool>,
        pub(crate) deny_spawn: Arc<AtomicBool>,
        pub(crate) comments: Arc<Mutex<Vec<String>>>,
        pub(crate) listing: Arc<AtomicBool>,
        pub(crate) messaging: Arc<AtomicBool>,
        pub(crate) logs: Arc<AtomicBool>,
        held: Arc<Notify>,
        pub(crate) closed: Arc<AtomicBool>,
        server: tokio::task::JoinHandle<()>,
    }

    impl Drop for Broker {
        fn drop(&mut self) {
            self.server.abort();
        }
    }

    impl Broker {
        async fn callback(stream: &mut DescriptorStream) -> ResponseEnvelope {
            use std::os::fd::AsFd;
            use tokio::io::AsyncReadExt;
            let (mut output, writer) = tokio::net::UnixStream::pair().unwrap();
            let frame = FrameLimits::default();
            stream
                .write_frame(
                    &ResponseEnvelope {
                        api_version: ProtocolVersion::V1Alpha2,
                        response: BrokerResponse::Upcall {
                            parent: "invoke-parent".parse().unwrap(),
                            script: PAIR.to_owned(),
                            trace_parent: None,
                            stdin: dekopon_broker_protocol::UpcallStdin::None,
                        },
                    },
                    &[writer.as_fd()],
                    frame,
                )
                .await
                .unwrap();
            drop(writer);
            let (reply, _) = stream.read_frame::<RequestEnvelope>(frame).await.unwrap();
            assert!(
                matches!(reply.request, BrokerRequest::UpcallResult { status: 0, .. }),
                "{reply:?}"
            );
            let mut stdout = String::new();
            output.read_to_string(&mut stdout).await.unwrap();
            crate::tests::rendered(&stdout, "", 0)
        }

        pub(crate) fn serve(directory: &Path, hold: bool) -> Self {
            let socket = directory.join("broker.sock");
            let listener = UnixListener::bind(&socket).unwrap();
            fs::set_permissions(&socket, fs::Permissions::from_mode(0o600)).unwrap();
            let requests = Arc::new(Mutex::new(Vec::new()));
            let held = Arc::new(Notify::new());
            let closed = Arc::new(AtomicBool::new(false));
            let comments = Arc::new(Mutex::new(Vec::new()));
            let [deny_spawn, workspace, relaxed, listing, messaging, logs] =
                std::array::from_fn(|_| Arc::new(AtomicBool::new(false)));
            let server = tokio::spawn({
                let comments = Arc::clone(&comments);
                let deny_spawn = Arc::clone(&deny_spawn);
                let workspace = Arc::clone(&workspace);
                let relaxed = Arc::clone(&relaxed);
                let listing = Arc::clone(&listing);
                let messaging = Arc::clone(&messaging);
                let logs = Arc::clone(&logs);
                let requests = Arc::clone(&requests);
                let held = Arc::clone(&held);
                let closed = Arc::clone(&closed);
                async move {
                    let barrier = Arc::new(tokio::sync::Barrier::new(2));
                    while let Ok((stream, _)) = listener.accept().await {
                        let barrier = Arc::clone(&barrier);
                        let requests = Arc::clone(&requests);
                        let held = Arc::clone(&held);
                        let closed = Arc::clone(&closed);
                        let comments = Arc::clone(&comments);
                        let passes = !deny_spawn.load(Ordering::Acquire);
                        let workspace = workspace.load(Ordering::Acquire);
                        let relaxed = relaxed.load(Ordering::Acquire);
                        let listing = listing.load(Ordering::Acquire);
                        let messaging = messaging.load(Ordering::Acquire);
                        let logs = logs.load(Ordering::Acquire);
                        tokio::spawn(async move {
                            let mut stream = DescriptorStream::new(stream);
                            let Ok((request, _descriptors)) = stream
                                .read_frame::<RequestEnvelope>(FrameLimits::default())
                                .await
                            else {
                                return;
                            };
                            let asked = if let BrokerRequest::WouldPass { question, .. } =
                                &request.request
                            {
                                Some(question.requests.len())
                            } else {
                                None
                            };
                            let command = if let BrokerRequest::Run { argv, .. } = &request.request
                            {
                                Some(argv.clone())
                            } else {
                                None
                            };
                            requests.lock().push(request);
                            let response = if let Some(asked) = asked {
                                ResponseEnvelope {
                                    api_version: ProtocolVersion::V1Alpha2,
                                    response: BrokerResponse::WouldPass {
                                        passes: vec![passes; asked],
                                    },
                                }
                            } else if command.is_none() {
                                let (word, help) = if workspace {
                                    ("fs", "inspect directories")
                                } else {
                                    ("probe", "check a result")
                                };
                                ResponseEnvelope::chat_capabilities(
                                    [
                                        (workspace, "fs.read"),
                                        (listing, dekopon_broker_protocol::gateway_control::MODELS_CAPABILITY),
                                        (messaging, MESSAGE_CAPABILITY),
                                        (logs, LOGS_CAPABILITY),
                                    ]
                                    .into_iter()
                                    .filter(|(granted, _)| *granted)
                                    .map(|(_, id)| crate::tests::capability(id))
                                    .collect(),
                                    vec![word.to_owned()],
                                    BTreeMap::from([(word.into(), help.into())]),
                                    Some("alice".parse().unwrap()),
                                )
                                .with_continuity_policy(
                                    if relaxed {
                                        dekopon_broker_protocol::ContinuityPolicy::Relaxed
                                    } else {
                                        dekopon_broker_protocol::ContinuityPolicy::Paranoid
                                    },
                                )
                            } else if matches!(command.as_deref(), Some([Arg::Text(word)]) if word == "callback")
                            {
                                tokio::time::timeout(WAIT, Self::callback(&mut stream))
                                    .await
                                    .unwrap()
                            } else if matches!(command.as_deref(), Some([Arg::Text(word)]) if word == "meet")
                            {
                                tokio::time::timeout(WAIT, barrier.wait()).await.unwrap();
                                crate::tests::upper_proposal("meet")
                            } else if hold
                                || matches!(command.as_deref(), Some([Arg::Text(word)]) if word == "hold")
                            {
                                if let Some([Arg::Text(word), Arg::Text(text)]) = command.as_deref()
                                    && word == "create"
                                {
                                    comments.lock().push(text.clone());
                                }
                                held.notify_one();
                                let _ended = stream
                                    .read_frame::<RequestEnvelope>(FrameLimits::default())
                                    .await;
                                closed.store(true, Ordering::SeqCst);
                                return;
                            } else {
                                let stdout = match command.as_deref() {
                                    Some([Arg::Text(word)]) if word == "read" => "value-9572\n",
                                    Some([Arg::Text(word), Arg::Text(text)])
                                        if word == "create" =>
                                    {
                                        comments.lock().push(text.clone());
                                        "comment 81\n"
                                    }
                                    Some([Arg::Text(word)]) if word == "disconnect" => return,
                                    _ => "probed\n",
                                };
                                crate::tests::rendered(stdout, "", 0)
                            };
                            let _written = stream
                                .write_frame(&response, &[], FrameLimits::default())
                                .await;
                        });
                    }
                }
            });
            Self {
                socket,
                deny_spawn,
                comments,
                relaxed,
                workspace,
                listing,
                messaging,
                logs,
                requests,
                held,
                closed,
                server,
            }
        }

        pub(crate) async fn held(&self) {
            tokio::time::timeout(WAIT, self.held.notified())
                .await
                .expect("the child's broker call arrived");
        }

        pub(crate) fn runs(
            &self,
        ) -> Vec<(
            Option<Attestation>,
            InvocationId,
            dekopon_broker_protocol::TraceParent,
        )> {
            self.requests
                .lock()
                .iter()
                .filter_map(|request| match &request.request {
                    BrokerRequest::Run {
                        attestation,
                        invocation,
                        trace_parent,
                        ..
                    } => Some((attestation.clone(), invocation.clone(), *trace_parent)),
                    BrokerRequest::Capabilities { .. }
                    | BrokerRequest::Invoke { .. }
                    | BrokerRequest::UpcallResult { .. }
                    | BrokerRequest::ObserveGeneration
                    | BrokerRequest::CarryWorkspace { .. }
                    | BrokerRequest::ManageSpools { .. }
                    | BrokerRequest::ResolveWriter { .. }
                    | BrokerRequest::SignAwsPost { .. }
                    | BrokerRequest::WouldPass { .. }
                    | BrokerRequest::SpoolOutput { .. } => None,
                })
                .collect()
        }
    }

    pub(crate) async fn routes() -> Arc<RoutingTable> {
        routes_with(|_| {}).await
    }

    pub(crate) async fn routes_with(
        configure: impl FnOnce(&mut serde_json::Value),
    ) -> Arc<RoutingTable> {
        let directory = crate::tests::temporary();
        let mut document = crate::tests::document(directory.path());
        document["models"]["hidden"] = document["models"]["local-qwen"].clone();
        document["models"]["hidden"]["mount"] = json!(false);
        document["models"]["vendor/model"] = document["models"]["local-qwen"].clone();
        document["models"]["second-model"] = document["models"]["local-qwen"].clone();
        document["models"]["second-model"]["description"] = json!("quick lookups");
        document["routes"] = json!({
         "/fauxlack/dev/channel":{"agent":"reviewer","model":"local-qwen"},
         "/fauxlack/dev/dm":{"agent":"writer","model":"second-model"},
         "/fauxlack/dev/dm/third":{"agent":"helper","model":"second-model","id":"uthird"}
        });
        configure(&mut document);
        let config = crate::tests::load(directory.path(), &document)
            .await
            .unwrap();
        let base = crate::tests::catalog_text(true, Some("reasoning"));
        let second = base.replace("name: reviewer", "name: writer");
        let third = base
            .replace("name: reviewer", "name: helper")
            .replace("Reviews things", "Helps out");
        let unrouted = base.replace("name: reviewer", "name: unrouted");
        let catalog = LocalCatalog::from_str(
            Path::new("catalog.yaml"),
            &format!("{base}\n---\n{second}\n---\n{third}\n---\n{unrouted}"),
        )
        .unwrap();
        Arc::new(RoutingTable::bind(&config, &catalog).unwrap())
    }

    pub(crate) fn route(routes: &RoutingTable, agent: &str) -> BoundRoute {
        routes
            .routes()
            .find(|r| r.agent.as_str() == agent)
            .unwrap()
            .clone()
    }

    pub(crate) fn direct(id: &str) -> Conversation {
        Conversation {
            kind: ConversationKind::DirectMessage,
            container: None,
            id: id.to_owned(),
            thread: None,
        }
    }

    pub(crate) fn claim(
        agent: &str,
        kind: ChatTransportKind,
        conversation: Conversation,
        level: Option<ConversationLevel>,
    ) -> Attestation {
        Attestation::for_chat(
            AttestedSubject::one(SUBJECT.parse().unwrap()).unwrap(),
            agent.parse().unwrap(),
            ChatScopeClaim {
                transport: "dev".parse().unwrap(),
                kind,
                conversation,
                trigger: Trigger::Message,
                delivery: None,
                participant: None,
                github: None,
                level,
            },
        )
    }

    pub(crate) fn scope_of(
        claim: &Attestation,
        principal: &str,
        invocation: &InvocationId,
    ) -> Scope {
        let chat = claim.scope.as_ref().unwrap();
        Scope {
            principal: principal.parse().unwrap(),
            subject: claim.subjects.name().clone(),
            agent: claim.agent.clone(),
            transport: chat.transport.clone(),
            transport_kind: chat.kind,
            conversation: chat.conversation.clone(),
            invocation: invocation.clone(),
            provider: None,
        }
    }

    pub(crate) fn task(task: &str) -> Assignment {
        Assignment::Start(
            Task {
                task: task.to_owned(),
                input: String::new(),
                assets: vec![],
                effort: None,
            },
            json!({"task":task,"input":""}).to_string(),
            Default::default(),
        )
    }

    pub(crate) struct Parent {
        pub(crate) invocation: InvocationId,
        pub(crate) identifiers: IdSequence,
        pub(crate) scope: Scope,
        _registered: Box<dyn Send>,
    }

    pub(crate) struct Fixture {
        pub(crate) live: Arc<LiveCalls>,
        pub(crate) children: Arc<Children>,
        pub(crate) script: Arc<Script>,
        pub(crate) owner: Arc<Owner>,
        pub(crate) broker: Broker,
        pub(crate) routes: Arc<RoutingTable>,
        pub(crate) memory: crate::config::MemoryPolicy,
        pub(crate) assets: Option<Arc<crate::asset::SessionAssets>>,
        threads: ShellThreads,
        _directory: tempfile::TempDir,
    }

    impl Fixture {
        pub(crate) async fn new(hold: bool, budgets: Vec<Budget>, slots: u32) -> Self {
            let directory = crate::tests::temporary();
            let broker = Broker::serve(directory.path(), hold);
            let script = Arc::new(Script::default());
            let live = Arc::new(LiveCalls::default());
            dekopon_test_support::supply_worker();
            let threads = ShellThreads::new(8, Handle::current());
            let owner = Owner::new(slots);
            let children = Arc::new(Children {
                jobs: Arc::new(crate::jobs::Jobs::new(8, Owner::new(8))),
                calls: Arc::clone(&live),
                broker: ResolvedBroker {
                    socket_path: broker.socket.clone(),
                    server_uid: crate::current_uid(),
                    frame: FrameLimits::default(),
                    connect_window: crate::config::DEFAULT_CONNECT_WINDOW,
                },
                models: Arc::new(ModelCache::new(Arc::new(Arc::clone(&script)))),
                metering: Arc::new(Metering::new(budgets, Metering::system_clock())),
                owner: Arc::clone(&owner),
                threads: threads.clone(),
            });
            Self {
                live,
                children,
                script,
                owner,
                broker,
                routes: routes().await,
                memory: crate::config::MemoryPolicy::OneShot,
                assets: None,
                threads,
                _directory: directory,
            }
        }

        pub(crate) async fn drain(&self) {
            tokio::time::timeout(WAIT, self.owner.drain())
                .await
                .unwrap();
        }

        pub(crate) async fn with_vendor(endpoint: &str) -> Self {
            let mut fixture = Self::new(false, Vec::new(), 4).await;
            Arc::get_mut(&mut fixture.children).unwrap().models = Arc::new(ModelCache::new(
                Arc::new(crate::session::ConfiguredModels::default()),
            ));
            let model = serde_json::from_value(json!({
                "kind": "openaiCompatible", "name": "local-qwen", "model": "fixture",
                "endpoint": endpoint, "timeoutMs": 5000, "effort": "medium"
            }))
            .unwrap();
            Arc::get_mut(&mut fixture.routes)
                .unwrap()
                .mount_for_test("local-qwen".into(), Arc::new(model));
            fixture
        }

        pub(crate) fn metering(&self) -> &Arc<Metering> {
            &self.children.metering
        }

        pub(crate) fn tree(&self, timeout: Duration) -> TreeContext {
            TreeContext::new(
                ShellLimits {
                    timeout,
                    ..ShellLimits::default()
                },
                CallBudget::new(8),
                self.threads.clone(),
            )
        }

        pub(crate) fn register(&self, claim: &Attestation, tree: &TreeContext) -> Parent {
            self.register_reporting(claim, tree, None)
        }

        pub(crate) fn register_reporting(
            &self,
            claim: &Attestation,
            tree: &TreeContext,
            progress: Option<Arc<dyn dekopon_agent::ProgressSink>>,
        ) -> Parent {
            let identifiers = IdSequence::for_session();
            let invocation = identifiers.next_invocation();
            let mut calls = TurnCalls::new(Arc::clone(&self.live), Arc::clone(&self.routes));
            calls.assets = self.assets.clone();
            if claim.scope.as_ref().is_some_and(|scope| {
                scope.conversation.kind == ConversationKind::GroupDirectMessage
            }) {
                Arc::get_mut(&mut calls.turn).unwrap().shared = true;
            }
            let watch = calls.bound(
                &identifiers,
                &BoundRoute {
                    memory: self.memory,
                    ..route(&self.routes, claim.agent.as_str())
                },
                progress.as_ref(),
            );
            let registered = watch.begin(CallStart {
                invocation: &invocation,
                tree,
                claim: Some(claim),
                principal: Some(&"alice".parse().unwrap()),
            });
            Parent {
                scope: scope_of(claim, "alice", &invocation),
                invocation,
                identifiers,
                _registered: registered,
            }
        }

        pub(crate) fn call(&self, parent: &Parent) -> Arc<ParentCall> {
            self.live.parent(&parent.scope).unwrap()
        }

        pub(crate) fn call_id(&self, parent: &Scope) -> String {
            self.live
                .parent(parent)
                .unwrap()
                .origin
                .notes
                .lock()
                .runs
                .snapshot()
                .last()
                .unwrap()
                .details
                .id
                .clone()
        }

        pub(crate) fn subagent_of(&self, parent: &Scope) -> Parent {
            self.subagent_with_id(parent, HelperId(getrandom::u64().unwrap()))
        }

        fn subagent_with_id(&self, parent: &Scope, id: HelperId) -> Parent {
            let call = self.live.parent(parent).unwrap();
            let child = named_child(
                &self.children.jobs,
                &call.origin.turn,
                call.origin.caller,
                id,
                "check",
            );
            let origin = Origin {
                caller: child.caller,
                parent: Some(id),
                notes: Arc::new(dekopon_concurrency::Mutex::new(
                    "test.notes",
                    Default::default(),
                )),
                ..(*call.origin).clone()
            };
            let identifiers = origin.identifiers.clone();
            let invocation = identifiers.next_invocation();
            let watch =
                TurnCalls::for_child(Arc::clone(&self.live), &origin, Arc::clone(&call.model))
                    .bound(&identifiers, &origin.route, origin.progress.as_ref());
            let registered = watch.begin(CallStart {
                invocation: &invocation,
                tree: &call.tree,
                claim: call.claim.as_ref(),
                principal: call.principal.as_ref(),
            });
            Parent {
                scope: Scope {
                    invocation: invocation.clone(),
                    ..parent.clone()
                },
                invocation,
                identifiers,
                _registered: Box::new((registered, child)),
            }
        }

        async fn writer(
            &self,
            timeout: Duration,
            task: Assignment,
        ) -> Result<String, ChildRefusal> {
            let tree = self.tree(timeout);
            let parent = self.register(
                &claim("writer", ChatTransportKind::Local, direct("second"), None),
                &tree,
            );
            self.children
                .run(self.call(&parent), "local-qwen", task)
                .await
        }
    }

    pub(crate) struct HeldChild {
        pub(crate) caller: Caller,
        running: subagent::Running,
    }

    impl HeldChild {
        pub(crate) fn child(&self) -> &Subagent {
            &self.running.child
        }
    }

    pub(crate) fn named_child(
        jobs: &crate::jobs::Jobs,
        turn: &HelperTurn,
        parent: Caller,
        id: HelperId,
        task: &str,
    ) -> HeldChild {
        let caller = parent.child(id);
        let running = Subagent::launch(
            id,
            "local-qwen",
            task,
            std::time::Instant::now() + WAIT,
            WAIT,
            None,
        );
        jobs.attach(caller, turn, &running.child, &MayAsk::Ungranted);
        HeldChild { caller, running }
    }

    pub(crate) fn attached(
        jobs: &crate::jobs::Jobs,
        parent: Caller,
    ) -> (Caller, impl Send + use<>) {
        let child = named_child(jobs, &HelperTurn::default(), parent, HelperId(7), "check");
        (child.caller, child)
    }

    pub(crate) fn idle() -> (Arc<LiveCalls>, Arc<Children>) {
        let live = Arc::new(LiveCalls::default());
        let children = Arc::new(Children {
            jobs: Arc::new(crate::jobs::Jobs::new(1, Owner::new(0))),
            calls: Arc::clone(&live),
            broker: ResolvedBroker {
                socket_path: PathBuf::from("/nonexistent/broker.sock"),
                server_uid: crate::current_uid(),
                frame: FrameLimits::default(),
                connect_window: crate::config::DEFAULT_CONNECT_WINDOW,
            },
            models: Arc::new(ModelCache::new(Arc::new(Arc::new(Script::default())))),
            metering: Arc::new(Metering::new(Vec::new(), Metering::system_clock())),
            owner: Owner::new(0),
            threads: ShellThreads::new(0, Handle::current()),
        });
        (live, children)
    }

    pub(crate) async fn settled(flag: impl Fn() -> bool) -> bool {
        tokio::time::timeout(WAIT, async {
            while !flag() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .is_ok()
    }

    fn first_id(parent: &ParentCall) -> HelperId {
        HelperId(
            parent.origin.notes.lock().runs.snapshot()[0].details.id[1..]
                .parse()
                .unwrap(),
        )
    }

    pub(crate) fn follow_up(fixture: &Fixture, parent: &ParentCall, id: HelperId) -> Assignment {
        let Some(Destination::Ended(spawn)) = fixture.live.histories.lookup(id, parent, None)
        else {
            panic!("missing {id}")
        };
        Assignment::Continue(
            spawn.pickup("local-qwen").unwrap(),
            "continue".into(),
            None,
            Default::default(),
        )
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_write_cut_by_stop_or_deadline_is_reported_once_and_never_repeated() {
        for stop in [Stop::ParentCancel, Stop::Cutoff] {
            let mut fixture = Fixture::new(true, Vec::new(), 1).await;
            fixture.memory = crate::config::MemoryPolicy::Persistent(crate::tests::window());
            fixture.broker.messaging.store(true, Ordering::Release);
            fixture.broker.logs.store(true, Ordering::Release);
            let model = crate::tests::ModelScript::new([
                crate::tests::script_call("probe create unique-write"),
                crate::tests::answer("continued"),
            ]);
            Arc::get_mut(&mut fixture.children).unwrap().models =
                Arc::new(ModelCache::new(Arc::new(Arc::clone(&model))));
            let timeout = match stop {
                Stop::Cutoff => CUTOFF_MARGIN + Duration::from_secs(1),
                Stop::ParentCancel | Stop::Dropped => Duration::from_secs(60),
            };
            let (cancel, signal) = CancelSignal::pair();
            let tree = fixture.tree(timeout).with_cancel(vec![signal]);
            let claim = claim("writer", ChatTransportKind::Local, direct("second"), None);
            let turn = fixture.register(&claim, &tree);
            let parent = fixture.call(&turn);
            let (outcome, id) = tokio::join!(
                fixture
                    .children
                    .run(Arc::clone(&parent), "local-qwen", task("write")),
                async {
                    fixture.broker.held().await;
                    let id = first_id(&parent);
                    if matches!(stop, Stop::ParentCancel) {
                        cancel.cancel();
                    }
                    id
                }
            );
            assert!(matches!(
                (stop, outcome),
                (Stop::ParentCancel, Err(ChildRefusal::Cancelled))
                    | (Stop::Cutoff, Err(ChildRefusal::Deadline(_)))
            ));
            if let Stop::Cutoff = stop {
                let runs = parent.origin.notes.lock().runs.snapshot();
                assert!(runs[0].to_string().ends_with(&format!(
                    r#"dekopon agent message {id} "..." goes on from here]"#
                )));
            }
            drop((parent, turn));
            fixture.drain().await;
            let turn = fixture.register(&claim, &fixture.tree(Duration::from_secs(60)));
            let parent = fixture.call(&turn);
            let leg = BrokerLeg::connect(fixture.children.client().unwrap(), parent.claim.clone())
                .await
                .unwrap();
            let log = fixture
                .live
                .histories
                .logs(&parent, &leg, id, None)
                .unwrap();
            let ending = match stop {
                Stop::ParentCancel | Stop::Dropped => "stopped after",
                Stop::Cutoff => "timed out after",
            };
            assert!(log.contains(ending), "{log}");
            let next = follow_up(&fixture, &parent, id);
            assert_eq!(
                fixture
                    .children
                    .run(parent, "local-qwen", next)
                    .await
                    .unwrap(),
                "continued"
            );
            assert_eq!(fixture.broker.comments.lock().as_slice(), ["unique-write"]);
            assert_eq!(fixture.broker.runs().len(), 1);
            let prompts = model.prompts.lock();
            assert_eq!(prompts[1][..prompts[0].len()], prompts[0]);
            let [
                ModelMessage::Assistant { turn },
                ModelMessage::ToolResults {
                    content,
                    tool_call_id,
                },
                message @ ModelMessage::User { .. },
            ] = &prompts[1][prompts[0].len()..]
            else {
                panic!("{:?}", prompts[1])
            };
            assert_eq!(turn.tool_calls.len(), 1);
            assert_eq!(turn.tool_calls[0].id, *tool_call_id);
            assert!(
                turn.tool_calls[0]
                    .function
                    .arguments
                    .contains("probe create unique-write")
            );
            assert!(content.contains("may have taken effect"), "{content}");
            assert!(message.content().unwrap().ends_with("continue"));
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn only_one_attempt_can_reopen_the_same_ended_run() {
        let fixture = Fixture::new(false, Vec::new(), 2).await;
        fixture.broker.messaging.store(true, Ordering::Release);
        let turn = fixture.register(
            &claim("writer", ChatTransportKind::Local, direct("second"), None),
            &fixture.tree(Duration::from_secs(60)),
        );
        let parent = fixture.call(&turn);
        let run = |task| {
            fixture
                .children
                .run(Arc::clone(&parent), "local-qwen", task)
        };
        run(task("review")).await.unwrap();
        fixture.drain().await;
        let id = first_id(&parent);
        let Some(Destination::Ended(spawn)) = fixture.live.histories.lookup(id, &parent, None)
        else {
            panic!("missing {id}")
        };
        let resume = |model| {
            fixture.children.run(
                Arc::clone(&parent),
                model,
                Assignment::Continue(
                    spawn.pickup(model).unwrap(),
                    "continue".into(),
                    None,
                    Default::default(),
                ),
            )
        };
        let (one, two) = tokio::join!(resume("local-qwen"), resume("second-model"));
        assert!(
            matches!(
                (&one, &two),
                (Ok(_), Err(ChildRefusal::Finishing)) | (Err(ChildRefusal::Finishing), Ok(_))
            ),
            "{one:?} {two:?}"
        );
        assert_eq!(fixture.script.calls(), 2);
    }

    pub(crate) fn group_claim(subject: &str) -> Attestation {
        let mut speaker = claim(
            "writer",
            ChatTransportKind::Slack,
            Conversation {
                kind: ConversationKind::GroupDirectMessage,
                ..direct("group")
            },
            None,
        );
        speaker.subjects = AttestedSubject::one(subject.parse().unwrap()).unwrap();
        speaker
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn two_speakers_who_saw_the_same_ended_run_cannot_both_resume_it() {
        let mut fixture = Fixture::new(false, Vec::new(), 3).await;
        fixture.memory = crate::config::MemoryPolicy::Persistent(crate::tests::window());
        fixture.broker.messaging.store(true, Ordering::Release);
        let tree = fixture.tree(Duration::from_secs(60));
        let first = fixture.register(&group_claim(SUBJECT), &tree);
        let second = fixture.register(&group_claim("drn:slack:user:t0123abc:u8xyz"), &tree);
        let parent = fixture.call(&first);
        fixture
            .children
            .run(Arc::clone(&parent), "local-qwen", task("review"))
            .await
            .unwrap();
        fixture.drain().await;
        let id = first_id(&parent);
        let resume = |speaker: &Parent| {
            let parent = fixture.call(speaker);
            let Some(Destination::Ended(spawn)) = fixture.live.histories.lookup(id, &parent, None)
            else {
                panic!("missing {id}")
            };
            fixture.children.run(
                parent,
                "local-qwen",
                Assignment::Continue(
                    spawn.pickup("local-qwen").unwrap(),
                    "[wait on pickup]".into(),
                    None,
                    Default::default(),
                ),
            )
        };
        let (one, two) = (resume(&first), resume(&second));
        tokio::pin!(one, two);
        let (lost, winner) = tokio::select! {
            result = &mut one => (result, two),
            result = &mut two => (result, one),
        };
        assert!(
            matches!(lost, Err(ChildRefusal::RunningForOther(other)) if other == id),
            "{lost:?}"
        );
        let (stopped, ()) = tokio::join!(winner, async {
            fixture.script.entered().await;
            assert!(fixture.live.histories.only_live_child().stop());
        });
        assert!(
            matches!(stopped, Err(ChildRefusal::Stopped(Ok(other))) if other == id),
            "{stopped:?}"
        );
        assert_eq!(fixture.script.calls(), 2);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn terminal_tool_rejection_keeps_the_last_result_for_pickup() {
        let mut fixture = Fixture::new(false, Vec::new(), 1).await;
        fixture.broker.messaging.store(true, Ordering::Release);
        let invalid = || crate::tests::tool_call("bad", "missing", json!({}));
        let model = crate::tests::ModelScript::new([
            crate::tests::script_call("echo settled"),
            invalid(),
            invalid(),
            invalid(),
            crate::tests::answer("finished"),
        ]);
        Arc::get_mut(&mut fixture.children).unwrap().models =
            Arc::new(ModelCache::new(Arc::new(Arc::clone(&model))));
        let tree = fixture.tree(Duration::from_secs(60));
        let turn = fixture.register(
            &claim("writer", ChatTransportKind::Local, direct("second"), None),
            &tree,
        );
        let parent = fixture.call(&turn);
        let result = fixture
            .children
            .run(Arc::clone(&parent), "local-qwen", task("review"))
            .await;
        assert!(matches!(result, Err(ChildRefusal::Failed(_))), "{result:?}");
        fixture.drain().await;
        let next = follow_up(&fixture, &parent, first_id(&parent));
        assert_eq!(
            fixture
                .children
                .run(parent, "local-qwen", next)
                .await
                .unwrap(),
            "finished"
        );
        let prompts = model.prompts.lock();
        let results: Vec<_> = prompts[4]
            .iter()
            .filter_map(|m| match m {
                ModelMessage::ToolResults { content, .. } => Some(content),
                ModelMessage::System { .. }
                | ModelMessage::User { .. }
                | ModelMessage::Assistant { .. }
                | ModelMessage::Journal { .. } => None,
            })
            .collect();
        assert_eq!(results.len(), 4);
        assert_eq!(results[0], "settled\n[exit code: 0]");
        assert_eq!(results[1], results[3]);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn logs_omit_private_reasoning_replayed_to_the_model() {
        use crate::tests::memory::{Router, router_answer, router_reasoned_call, vendor};

        let vendor = vendor(vec![
            router_reasoned_call("one", "echo visible", "reasoning-only"),
            router_answer("done"),
        ])
        .await;
        let mut fixture = Fixture::new(false, Vec::new(), 1).await;
        fixture.broker.logs.store(true, Ordering::Release);
        Arc::get_mut(&mut fixture.children).unwrap().models =
            Arc::new(ModelCache::new(Arc::new(Router::new(&vendor))));
        let tree = fixture.tree(Duration::from_secs(60));
        let turn = fixture.register(
            &claim("writer", ChatTransportKind::Local, direct("second"), None),
            &tree,
        );
        let parent = fixture.call(&turn);
        fixture
            .children
            .run(Arc::clone(&parent), "local-qwen", task("review"))
            .await
            .unwrap();
        let leg = BrokerLeg::connect(fixture.children.client().unwrap(), parent.claim.clone())
            .await
            .unwrap();
        let log = fixture
            .live
            .histories
            .logs(&parent, &leg, first_id(&parent), None)
            .unwrap();
        assert!(
            vendor.bodies.lock()[1]
                .to_string()
                .contains("cipher-reasoning-only")
        );
        assert!(
            log.contains("$ echo visible\n   visible")
                && log.contains("done")
                && !log.contains("reasoning-only"),
            "{log}"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn pickup_refuses_a_history_that_only_fits_if_the_assistant_is_truncated() {
        let mut fixture = Fixture::new(false, Vec::new(), 1).await;
        let mut call = crate::tests::script_call("echo settled");
        call.content = Some("x".repeat(4 * 1024 * 1024));
        let model =
            crate::tests::ModelScript::results([Ok(call), Err(InferenceError::DeadlineExceeded)]);
        let directory = crate::tests::temporary();
        let store = crate::store::DurableStore::acquire(&restart::settings(directory.path()))
            .unwrap()
            .store;
        fixture.install(Arc::clone(&store), &model);
        let result = fixture
            .writer(Duration::from_secs(60), task("review"))
            .await;
        assert!(
            matches!(
                result,
                Err(ChildRefusal::Model {
                    pickup: Err(Unavailable::TooLarge),
                    ..
                })
            ),
            "{result:?}"
        );
        fixture.live.histories.assert_only_lost_metadata();
        let restored = Histories::restore(store, std::time::SystemTime::now()).unwrap();
        assert_eq!(restored.retained.load(Ordering::Relaxed), 0);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_lost_broker_reply_marks_a_successful_script_without_rerunning_it() {
        let mut fixture = Fixture::new(false, Vec::new(), 1).await;
        fixture.broker.messaging.store(true, Ordering::Release);
        let model = crate::tests::ModelScript::results([
            Ok(crate::tests::script_call("probe disconnect; echo done")),
            Err(InferenceError::DeadlineExceeded),
            Ok(crate::tests::answer("continued")),
        ]);
        Arc::get_mut(&mut fixture.children).unwrap().models =
            Arc::new(ModelCache::new(Arc::new(Arc::clone(&model))));
        let tree = fixture.tree(Duration::from_secs(60));
        let turn = fixture.register(
            &claim("writer", ChatTransportKind::Local, direct("second"), None),
            &tree,
        );
        let parent = fixture.call(&turn);
        let result = fixture
            .children
            .run(Arc::clone(&parent), "local-qwen", task("review"))
            .await;
        let Err(ChildRefusal::Model { pickup: Ok(id), .. }) = result else {
            panic!("{result:?}")
        };
        fixture.drain().await;
        let next = follow_up(&fixture, &parent, id);
        fixture
            .children
            .run(parent, "local-qwen", next)
            .await
            .unwrap();
        for index in [1, 2] {
            let text = crate::tests::tool_message(&model, index);
            assert!(
                text.contains("done") && text.contains("may have taken effect"),
                "{text}"
            );
        }
        assert_eq!(fixture.broker.runs().len(), 1);
    }

    #[test]
    fn login_and_rate_limit_failures_keep_their_own_diagnostic_at_explicit_effort() {
        use dekopon_model::error::{AuthError, RateLimitError};

        let mut login = ProviderFailure::new(400, "login failed");
        login.phase = FailurePhase::BeforeSend;
        for error in [
            InferenceError::Provider(login),
            AuthError::Provider(ProviderFailure::new(401, "unauthorized")).into(),
            RateLimitError(ProviderFailure::new(429, "slow down")).into(),
            InferenceError::Provider(ProviderFailure::new(503, "unavailable")),
        ] {
            let expected = error.to_string();
            assert!(
                matches!(refusal(error.into(), Some(Effort::Max), Ok(HelperId(7))),
                ChildRefusal::Model { failure: ModelFailure::Other(line), .. } if line == expected)
            );
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_child_that_runs_out_of_tokens_hands_its_parent_the_findings() {
        use dekopon_model_token_governor::{MeterSpec, Tokens, UnixMillis};
        let agent = Budget::new(
            "writer".parse().unwrap(),
            None,
            &[MeterSpec::Session {
                limit: Tokens(1_000_000),
                length: Duration::from_secs(3600),
            }],
            UnixMillis::now(),
        );
        let shared = Budget::for_model(
            "local-qwen".into(),
            &[MeterSpec::Rolling {
                limit: Tokens(1_000_000),
                period: Duration::from_secs(3600),
            }],
            UnixMillis::now(),
        );
        for (budget, messaging, unavailable) in [
            (agent, true, Some("your token budget ran out")),
            (shared.clone(), false, Some("agent message isn't granted")),
            (shared, true, None),
        ] {
            child_runs_out(budget, messaging, unavailable).await;
        }
    }

    async fn child_runs_out(budget: Budget, messaging: bool, unavailable: Option<&str>) {
        use dekopon_process::SubagentLimit;

        let spends = |turn: AssistantTurn| {
            let usage = Some(ModelUsage {
                input_tokens: Some(1_000),
                output_tokens: Some(989_000),
                ..ModelUsage::default()
            });
            AssistantTurn::new(turn.content.clone(), turn.tool_calls.clone(), usage)
        };
        let mut fixture = Fixture::new(false, vec![budget], 1).await;
        fixture.broker.messaging.store(messaging, Ordering::Release);
        let model = crate::tests::ModelScript::new([
            spends(crate::tests::script_call("echo found")),
            crate::tests::answer("two files read"),
        ]);
        Arc::get_mut(&mut fixture.children).unwrap().models =
            Arc::new(ModelCache::new(Arc::new(Arc::clone(&model))));

        let tree = fixture.tree(Duration::from_secs(60));
        let turn = fixture.register(
            &claim("writer", ChatTransportKind::Local, direct("second"), None),
            &tree,
        );
        let parent = fixture.call(&turn);
        let answer = fixture
            .children
            .run(Arc::clone(&parent), "local-qwen", task("count the files"))
            .await
            .unwrap();
        assert_eq!(answer, "two files read");
        assert_eq!(
            crate::tests::tool_message(&model, 1),
            "found\n[exit code: 0]"
        );
        fixture.drain().await;
        let refused = fixture
            .children
            .run(Arc::clone(&parent), "local-qwen", task("check again"))
            .await;
        let Err(ChildRefusal::OverBudget(refusal, Ok(id))) = refused else {
            panic!("{refused:?}")
        };
        let runs = parent.origin.notes.lock().runs.snapshot();
        assert_eq!(runs.len(), 2);
        assert_eq!(runs[1].details.id, id.to_string());
        assert!(
            runs[0]
                .to_string()
                .contains("out of tokens, findings above")
        );
        for run in runs {
            let turn = Some(parent.origin.notes.lock().turn);
            let line = run.for_parent(turn, None).to_string();
            let id = &run.details.id;
            assert!(line.starts_with(&format!("[{id} out of tokens")), "{line}");
            if let dekopon_model_token_governor::BudgetOwner::Model(_) = refusal.owner {
                assert!(line.contains("The model local-qwen is at"), "{line}");
                assert!(line.contains("Try again in "), "{line}");
            }
            if let Some(reason) = unavailable {
                assert!(
                    line.ends_with(&format!("cannot continue: {reason}]")),
                    "{line}"
                );
                assert!(!line.contains("dekopon agent message"), "{line}");
                continue;
            }
            assert!(!line.contains("cannot continue"), "{line}");
            assert!(
                line.contains(&format!("dekopon agent message {id} --model NAME")),
                "{line}"
            );
            for limit in [SubagentLimit::Calls, SubagentLimit::Time] {
                let limited = run.for_parent(turn, Some(limit)).to_string();
                assert!(!limited.contains("dekopon agent message"), "{limited}");
                assert!(limited.contains("Try again in "), "{limited}");
            }
            let expired = run.for_parent(None, None).to_string();
            assert!(
                expired.ends_with("cannot continue: the turn that started this helper ended]"),
                "{expired}"
            );
        }
        if unavailable.is_none() {
            fixture.drain().await;
            let refused = fixture
                .children
                .run(
                    Arc::clone(&parent),
                    "local-qwen",
                    task(&"x".repeat(3 * 1024 * 1024)),
                )
                .await;
            let Err(ChildRefusal::OverBudget(limit, Err(Unavailable::TooLarge))) = refused else {
                panic!("{refused:?}")
            };
            let line = parent
                .origin
                .notes
                .lock()
                .runs
                .snapshot()
                .last()
                .unwrap()
                .to_string();
            assert!(line.contains(&limit.to_string()), "{line}");
            assert!(
                line.ends_with("cannot continue: the subagent's history exceeds 4 MiB]"),
                "{line}"
            );
            assert!(!line.contains("dekopon agent message"), "{line}");
        }
        assert_eq!(model.requests(), 2);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_child_reports_refused_searches_once_across_scripts_and_jobs() {
        use crate::tests::{answer, rendered, script_call, stub_broker, tool_message};
        for ending in [
            Ok(answer("No findings.")),
            Err(InferenceError::DeadlineExceeded),
        ] {
            let directory = crate::tests::temporary();
            let listing = || {
                ResponseEnvelope::capabilities(
                    vec![crate::tests::capability(MESSAGE_CAPABILITY)],
                    vec!["gh".into()],
                    BTreeMap::new(),
                )
            };
            let mut replies = vec![listing()];
            replies.extend((0..6).map(|_| rendered("", "refused", 3)));
            for _ in 0..2 {
                replies.extend([listing(), rendered("", "refused", 3)]);
            }
            let (broker, _requests) = stub_broker(directory.path(), replies).await;
            let mut fixture = Fixture::new(false, Vec::new(), 1).await;
            let model = crate::tests::ModelScript::results([
                Ok(script_call(
                    "for i in 1 2 3 4 5 6; do gh search; done; true",
                )),
                Ok(script_call(
                    "gh search | jq . & wait; jobs --result 1 | cat; gh search | jq . & wait",
                )),
                ending,
            ]);
            let children = Arc::get_mut(&mut fixture.children).unwrap();
            children.broker = broker;
            children.models = Arc::new(ModelCache::new(Arc::new(Arc::clone(&model))));
            let tree = fixture.tree(Duration::from_secs(60));
            let registered = fixture.register(
                &claim("writer", ChatTransportKind::Local, direct("second"), None),
                &tree,
            );
            let parent = fixture.call(&registered);
            let result = fixture
                .children
                .run(Arc::clone(&parent), "local-qwen", task("review"))
                .await;
            let runs = parent.origin.notes.lock().runs.snapshot();
            let [run] = runs.as_slice() else {
                panic!("{result:?} {runs:?}")
            };
            let report = run.to_string();
            assert!(
                report.contains(" · failed in its scripts: gh exit 3 ×8"),
                "{report}"
            );
            match result {
                Ok(answer) => {
                    assert_eq!(answer, "No findings.");
                    assert!(
                        report.contains(" completed · ") && report.ends_with("×8]"),
                        "{report}"
                    );
                }
                Err(error) => {
                    assert!(matches!(error, ChildRefusal::Model { .. }));
                    assert!(
                        report.contains(" failed: ") && report.contains("goes on from here"),
                        "{report}"
                    );
                }
            }
            assert!(tool_message(&model, 1).contains("[failed, script continued: gh exit 3 ×6]"));
            assert!(
                tool_message(&model, 2)
                    .contains("[failed, script continued: job 1: gh exit 3, job 2: gh exit 3]"),
                "{}",
                tool_message(&model, 2)
            );
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_child_cut_off_mid_script_reports_the_search_that_already_failed() {
        use crate::tests::{rendered, script_call, stub_broker};
        let directory = crate::tests::temporary();
        let listing = ResponseEnvelope::capabilities(
            vec![crate::tests::capability(MESSAGE_CAPABILITY)],
            vec!["gh".into()],
            BTreeMap::new(),
        );
        let (broker, _requests) =
            stub_broker(directory.path(), vec![listing, rendered("", "refused", 3)]).await;
        let mut fixture = Fixture::new(false, Vec::new(), 1).await;
        let model = crate::tests::ModelScript::new([script_call("gh search | jq .; sleep 60")]);
        let children = Arc::get_mut(&mut fixture.children).unwrap();
        children.broker = broker;
        children.models = Arc::new(ModelCache::new(Arc::new(model)));
        let tree = fixture.tree(CUTOFF_MARGIN + Duration::from_secs(3));
        let registered = fixture.register(
            &claim("writer", ChatTransportKind::Local, direct("second"), None),
            &tree,
        );
        let parent = fixture.call(&registered);
        let result = fixture
            .children
            .run(Arc::clone(&parent), "local-qwen", task("review"))
            .await;
        assert!(
            matches!(result, Err(ChildRefusal::Deadline(_))),
            "{result:?}"
        );
        let runs = parent.origin.notes.lock().runs.snapshot();
        fixture.drain().await;
        let report = runs[0].to_string();
        assert!(report.contains(" timed out after "), "{report}");
        assert!(
            report.contains(" · failed in its scripts: gh exit 3 · "),
            "{report}"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_child_with_little_time_left_hands_its_parent_the_findings() {
        let mut fixture = Fixture::new(false, Vec::new(), 1).await;
        fixture.broker.messaging.store(true, Ordering::Release);
        let model = crate::tests::ModelScript::new([
            crate::tests::script_call("echo the first file"),
            crate::tests::answer("one file read"),
        ]);
        Arc::get_mut(&mut fixture.children).unwrap().models =
            Arc::new(ModelCache::new(Arc::new(Arc::clone(&model))));
        let tree = fixture.tree(Duration::from_secs(60));
        let parent = fixture.register(
            &claim("writer", ChatTransportKind::Local, direct("second"), None),
            &tree,
        );
        let parent = fixture.call(&parent);
        let config = parent.origin.route.mounted["local-qwen"].clone();
        let ticket = fixture.owner.reserve(&fixture.threads).ok().unwrap();
        let running = Subagent::start(
            "local-qwen",
            std::time::Instant::now() + Duration::from_secs(30),
            Duration::from_secs(265),
        );

        let outcome = fixture
            .children
            .child(&parent, config, task("read the files"), ticket, &running)
            .await;
        running.child.started.get().unwrap().report(
            &running.child,
            &outcome,
            Duration::from_secs(240),
        );
        assert_eq!(
            running.child.note.lock().to_string(),
            format!(
                r#"[{id} timed out after 240 s, findings above · local-qwen default · tokens unknown · dekopon agent message {id} "..." goes on from here]"#,
                id = running.child.id
            ),
        );
        let answer = outcome.unwrap();
        assert_eq!(answer.answer, "one file read");
        assert_eq!(
            answer.limit,
            Some(Limit::Time {
                allowed: Duration::from_secs(265)
            })
        );
        assert_eq!(model.requests(), 2);
        let prompts = model.prompts.lock();
        let text = |index: usize| serde_json::to_string(&prompts[index]).unwrap();
        assert!(!text(0).contains("time limit"));
        assert!(text(1).contains("the first file\\n[exit code: 0]"));
        assert!(text(1).contains("You have reached your time limit of 265 seconds"));
    }

    #[tokio::test]
    async fn a_childs_call_that_drops_partway_is_asked_again_and_so_is_its_closing_one() {
        use crate::tests::failover::{answer_events, dropped_after, streamed};
        use dekopon_test_support::{CaptureLayer, LoopbackServer};
        use tracing_subscriber::prelude::*;

        let command = json!({"choices": [{"delta": {"tool_calls": [{
            "index": 0, "id": "command", "type": "function",
            "function": {"name": "bash", "arguments": r#"{"command":"echo the first file"}"#}
        }]}}]});
        let vendor = LoopbackServer::sequence([
            dropped_after(&answer_events("I will look at the files")),
            streamed(&format!("data: {command}\n\n")),
            dropped_after(&answer_events("half of the findings")),
            streamed(&answer_events("one file read")),
        ]);
        let fixture = Fixture::with_vendor(&vendor.url()).await;
        let capture = CaptureLayer::new();
        let _subscriber = tracing_subscriber::registry()
            .with(capture.clone())
            .set_default();
        let tree = fixture.tree(Duration::from_secs(60));
        let parent = fixture.register(
            &claim("writer", ChatTransportKind::Local, direct("second"), None),
            &tree,
        );
        let parent = fixture.call(&parent);
        let config = parent.origin.route.mounted["local-qwen"].clone();
        let ticket = fixture.owner.reserve(&fixture.threads).ok().unwrap();
        let running = Subagent::start(
            "local-qwen",
            std::time::Instant::now() + Duration::from_secs(30),
            Duration::from_secs(265),
        );

        let answer = fixture
            .children
            .child(&parent, config, task("read the files"), ticket, &running)
            .await
            .unwrap();

        assert_eq!(answer.answer, "one file read");
        assert_eq!(
            answer.limit,
            Some(Limit::Time {
                allowed: Duration::from_secs(265)
            })
        );
        let asked: Vec<_> = (0..4)
            .map(|_| {
                let request = vendor.request_text();
                request.split_once("\r\n\r\n").unwrap().1.to_owned()
            })
            .collect();
        assert_eq!((&asked[0], &asked[2]), (&asked[1], &asked[3]));
        assert!(asked[2].contains("You have reached your time limit"));
        assert!(!asked[2].contains("I will look"));
        let charges = capture.events_where("meter", &[("message", "model.call.charged")]);
        let outcomes: Vec<_> = charges
            .iter()
            .map(|charge| charge.field("outcome"))
            .collect();
        assert_eq!(
            outcomes,
            ["failed", "succeeded", "failed", "succeeded"].map(Some)
        );
        for dropped in [&charges[0], &charges[2]] {
            assert_ne!(dropped.field("usage.output_tokens"), Some("0"));
        }
        vendor.join();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_child_whose_parent_has_20_seconds_left_still_runs_a_command_and_finishes() {
        let fixture = Fixture::new(false, Vec::new(), 1).await;
        let answer = fixture
            .writer(Duration::from_secs(20), task("[probe]"))
            .await;
        assert_eq!(answer.unwrap(), "child answer");
    }

    #[test]
    fn a_child_whose_last_call_failed_ends_at_its_deadline() {
        let allowed = Duration::from_secs(265);
        assert!(matches!(
            refusal(PromptError::OutOfTime { allowed }, Some(Effort::Max), Ok(HelperId(7))),
            ChildRefusal::Deadline(after) if after == allowed
        ));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn each_child_of_one_parent_keeps_its_own_cache_key_on_every_call() {
        let fixture = Fixture::new(false, Vec::new(), 2).await;
        let tree = fixture.tree(Duration::from_secs(60));
        let parent = fixture.register(
            &claim("writer", ChatTransportKind::Local, direct("second"), None),
            &tree,
        );
        for _ in 0..2 {
            fixture
                .children
                .run(fixture.call(&parent), "local-qwen", task("[probe]"))
                .await
                .unwrap();
            fixture.drain().await;
        }

        let seen = fixture.script.options.lock();
        let keys: Vec<_> = seen
            .iter()
            .map(|options| options.prompt_cache_key().unwrap())
            .collect();
        let [first, first_again, second, second_again] = keys[..] else {
            panic!("each child makes two calls: {keys:?}")
        };
        assert_eq!((first, second), (first_again, second_again));
        assert_ne!(first, second);
        assert!(keys.iter().all(|key| key.starts_with("gatewayd-subagent-")));
        let prompts = fixture.script.prompts.lock();
        assert!(prompts.iter().all(|prompt| !prompt.contains("last reply")));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_childs_model_call_names_the_parents_thread() {
        let fixture = Fixture::new(false, Vec::new(), 2).await;
        let threads = ["1761900000.000100", "1761900000.000200"];
        for thread in threads {
            let conversation = Conversation {
                kind: ConversationKind::Channel,
                container: Some("T0123ABCD".to_owned()),
                id: "C0123ABCD".to_owned(),
                thread: Some(thread.to_owned()),
            };
            let tree = fixture.tree(Duration::from_secs(60));
            let parent = fixture.register(
                &claim("writer", ChatTransportKind::Local, conversation, None),
                &tree,
            );
            let answer = fixture
                .children
                .run(fixture.call(&parent), "local-qwen", task("say hi"))
                .await
                .unwrap();
            assert_eq!(answer, "child answer");
        }

        let seen = fixture.script.options.lock().clone();
        for (options, thread) in seen.iter().zip(threads) {
            let expected = CompletionOptions::default()
                .with_live_text(LiveText::Hidden)
                .with_prompt_cache_key(options.prompt_cache_key().unwrap())
                .with_session(
                    "writer".parse().unwrap(),
                    SessionConversation {
                        history_id: None,
                        kind: "channel",
                        container: Some("T0123ABCD".to_owned()),
                        id: "C0123ABCD".to_owned(),
                        thread: Some(thread.to_owned()),
                    },
                )
                .with_stable_system(1)
                .with_instruction_prefix(1)
                .with_stable_prefix(1);
            assert_eq!(*options, expected);
        }
        assert_eq!(seen.len(), threads.len());
    }

    #[derive(Clone, Copy, Debug)]
    enum Stop {
        ParentCancel,
        Dropped,
        Cutoff,
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_parent_cancel_a_dropped_request_and_the_cutoff_each_stop_the_model_and_broker_call()
     {
        for broker_call in [false, true] {
            for stop in [Stop::ParentCancel, Stop::Dropped, Stop::Cutoff] {
                let fixture = Fixture::new(true, Vec::new(), 1).await;
                let timeout = match stop {
                    Stop::Cutoff => CUTOFF_MARGIN + Duration::from_secs(1),
                    Stop::ParentCancel | Stop::Dropped => Duration::from_secs(60),
                };
                let (cancel, signal) = CancelSignal::pair();
                let tree = fixture.tree(timeout).with_cancel(vec![signal]);
                let parent = fixture.register(
                    &claim("writer", ChatTransportKind::Local, direct("second"), None),
                    &tree,
                );
                let mut run = Box::pin(fixture.children.run(
                    fixture.call(&parent),
                    "local-qwen",
                    task(if broker_call { "[probe]" } else { "[wait]" }),
                ));
                let reached = async {
                    if broker_call {
                        fixture.broker.held().await;
                    } else {
                        fixture.script.entered().await;
                    }
                };
                tokio::select! {
                    outcome = &mut run => panic!("{stop:?} ended before the stop: {outcome:?}"),
                    () = reached => {}
                }
                match stop {
                    Stop::ParentCancel => {
                        cancel.cancel();
                        assert!(matches!(
                            tokio::time::timeout(WAIT, run).await.unwrap(),
                            Err(ChildRefusal::Cancelled)
                        ));
                    }
                    Stop::Dropped => drop(run),
                    Stop::Cutoff => assert!(matches!(
                        tokio::time::timeout(WAIT, run).await.unwrap(),
                        Err(ChildRefusal::Deadline(_))
                    )),
                }
                let stopped = if broker_call {
                    settled(|| fixture.broker.closed.load(Ordering::SeqCst)).await
                } else {
                    settled(|| fixture.script.stopped()).await
                };
                assert!(
                    stopped,
                    "{stop:?} left the child's {broker_call} call running"
                );
            }
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn interrupting_the_parent_turns_model_leaves_the_child_running() {
        let fixture = Fixture::new(false, Vec::new(), 1).await;
        let session = SessionCancellation::new();
        let tree = fixture
            .tree(Duration::from_secs(60))
            .with_cancel(vec![session.signal()]);
        let parent = fixture.register(
            &claim("writer", ChatTransportKind::Local, direct("second"), None),
            &tree,
        );
        let mut run = Box::pin(fixture.children.run(
            fixture.call(&parent),
            "local-qwen",
            task("[wait]"),
        ));
        tokio::select! {
            outcome = &mut run => panic!("the child ended early: {outcome:?}"),
            () = fixture.script.entered() => {}
        }

        session.interrupt_model();

        assert!(
            tokio::time::timeout(Duration::from_millis(300), &mut run)
                .await
                .is_err()
        );
        assert!(!fixture.script.stopped());
        drop(run);
        assert!(settled(|| fixture.script.stopped()).await);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_cap_of_five_seconds_or_less_is_a_deadline_before_any_work() {
        let fixture = Fixture::new(false, Vec::new(), 1).await;

        let outcome = tokio::time::timeout(
            Duration::from_millis(500),
            fixture.writer(CUTOFF_MARGIN, task("say hi")),
        )
        .await
        .unwrap();

        assert!(matches!(outcome, Err(ChildRefusal::Deadline(after)) if after.is_zero()));
        assert_eq!(fixture.script.calls(), 0);
        assert!(fixture.broker.requests.lock().is_empty());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_clipped_text_fetch_points_to_the_file_only_with_both_command_and_grant() {
        use crate::asset::{AssetAccess, NativeInputs, SessionAssets};
        use crate::tests::{
            ModelScript, answer, asset_store, capability, fetch_asset_call, invoked, pending,
            plain_response, private_conversation_key, script_call, tool_message,
        };
        use dekopon_broker_protocol::Streams;
        use dekopon_test_support::BrokerFixture;

        let mut log = "line\n".repeat(10_000);
        log.replace_range(4_999 * 5..5_000 * 5, "FAIL\n");
        let store = Arc::new(asset_store());
        let access = AssetAccess::one_shot(
            private_conversation_key("dev", "second", SUBJECT),
            "grant".into(),
        );
        let files = store.assets_for_access(
            &access,
            vec![
                pending("first.txt", "text/plain", 2),
                pending("log.txt", "text/plain", log.len() as u64),
            ],
            std::time::Instant::now(),
        );
        assert_eq!(files.arrived, [1, 2]);
        drop(store.admit(&access, 2, log.as_bytes()).unwrap());
        let assets = Arc::new(SessionAssets::new(
            store,
            access,
            None,
            Handle::current(),
            NativeInputs::ALL,
        ));

        for (grant, words, readable) in [
            ("asset.cat", vec!["asset".into()], true),
            ("asset.ls", vec!["asset".into()], false),
            ("asset.cat", vec![], false),
        ] {
            let directory = crate::tests::temporary();
            let broker = BrokerFixture::scripted(directory.path(), move |request, mut fds| {
                if let BrokerRequest::Capabilities { .. } = &request.request {
                    return Some(plain_response(ResponseEnvelope::capabilities(
                        vec![capability(grant)],
                        words.clone(),
                        BTreeMap::new(),
                    )));
                }
                let BrokerRequest::Run {
                    word,
                    argv,
                    assets,
                    streams,
                    ..
                } = &request.request
                else {
                    panic!("{:?}", request.request)
                };
                assert_eq!(word, "asset");
                assert_eq!(
                    *argv,
                    [Arg::Text("cat".into()), Arg::Asset(0.try_into().unwrap())]
                );
                let [row] = assets.as_slice() else {
                    panic!("{assets:?}")
                };
                assert_eq!(row.id, 2);
                let streams = Streams::split_from(&mut fds, *streams).unwrap();
                let mut file = fs::File::from(fds.pop().unwrap());
                std::io::copy(&mut file, &mut fs::File::from(streams.stdout)).unwrap();
                Some(plain_response(invoked(
                    "asset.cat",
                    json!({"source": "chat-asset:2"}),
                )))
            });
            let mut turns = vec![fetch_asset_call(2)];
            if readable {
                turns.push(script_call("asset cat chat-asset:2 | grep FAIL"));
            }
            turns.push(answer("Checked."));
            let model = ModelScript::new(turns);
            let mut fixture = Fixture::new(false, Vec::new(), 1).await;
            fixture.assets = Some(Arc::clone(&assets));
            let children = Arc::get_mut(&mut fixture.children).unwrap();
            children.broker.socket_path = broker.socket().to_owned();
            children.models = Arc::new(ModelCache::new(Arc::new(Arc::clone(&model))));
            let parent = fixture.register(
                &claim("writer", ChatTransportKind::Local, direct("second"), None),
                &fixture.tree(Duration::from_secs(60)),
            );
            let selection = assets
                .select(&[dekopon_shell::Arg::Asset(2.try_into().unwrap())])
                .await
                .unwrap();
            let body = json!({"task":"review","input":"","assets":["chat-asset:2"]});
            let review = Assignment::Start(
                serde_json::from_value(body.clone()).unwrap(),
                body.to_string(),
                selection,
            );
            fixture
                .children
                .run(fixture.call(&parent), "local-qwen", review)
                .await
                .unwrap();
            fixture.drain().await;

            let preview = tool_message(&model, 1);
            let footer = preview.lines().last().unwrap();
            assert!(
                footer.starts_with("[incomplete: 50000 bytes, 10000 lines;"),
                "{footer}"
            );
            assert!(!preview.contains("FAIL"));
            if readable {
                assert!(
                    footer.contains("read it with asset cat chat-asset:2 |"),
                    "{footer}"
                );
                assert!(!preview.contains("unavailable"));
                assert_eq!(tool_message(&model, 2), "FAIL\n[exit code: 0]");
            } else {
                assert!(footer.contains("asset cat is unavailable"), "{footer}");
                assert!(!preview.contains("read it with"));
                assert!(!preview.contains("asset cat chat-asset:"));
            }
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn probe_helper_output_reports_why_it_kept_no_copy() {
        use crate::tests::{ModelScript, answer, script_call, spooled_output::BIG, tool_message};

        let mut fixture = Fixture::new(false, Vec::new(), 1).await;
        let model = ModelScript::new([script_call(BIG), answer("done")]);
        Arc::get_mut(&mut fixture.children).unwrap().models =
            Arc::new(ModelCache::new(Arc::new(Arc::clone(&model))));
        let mut parent = claim("writer", ChatTransportKind::Local, direct("second"), None);
        parent.scope.as_mut().unwrap().trigger = Trigger::Probe;
        let registered = fixture.register(&parent, &fixture.tree(Duration::from_secs(60)));
        fixture
            .children
            .run(fixture.call(&registered), "local-qwen", task("check"))
            .await
            .unwrap();
        assert!(
            tool_message(&model, 1).contains("not kept: checks and digests don't keep full output")
        );
    }

    const PAIR: &str = "{ probe meet && echo met; } & { probe meet && echo met; } & wait";

    #[tokio::test(flavor = "multi_thread")]
    async fn a_child_runs_jobs_together_directly_and_through_a_provider_on_the_same_budget() {
        use crate::tests::{ModelScript, answer, script_call, tool_message};
        for (command, trigger, expected) in [
            (PAIR, Trigger::Message, Trigger::Job),
            ("probe callback", Trigger::Probe, Trigger::Probe),
        ] {
            let mut fixture = Fixture::new(false, Vec::new(), 1).await;
            let model = ModelScript::new([script_call(command), answer("done")]);
            Arc::get_mut(&mut fixture.children).unwrap().models =
                Arc::new(ModelCache::new(Arc::new(Arc::clone(&model))));
            let tree = fixture.tree(Duration::from_secs(60));
            let mut parent = claim("writer", ChatTransportKind::Local, direct("second"), None);
            parent.scope.as_mut().unwrap().trigger = trigger;
            let registered = fixture.register(&parent, &tree);
            let mut notices = fixture.children.jobs.take_notices();
            fixture
                .children
                .run(fixture.call(&registered), "local-qwen", task("check"))
                .await
                .unwrap();
            let output = tool_message(&model, 1);
            assert_eq!(output.matches("met\n").count(), 2, "{command}: {output}");
            assert_eq!(tree.calls().used(), 2);
            parent.scope.as_mut().unwrap().trigger = expected;
            for (attestation, invocation, _) in fixture.broker.runs() {
                assert!(attestation == Some(parent.bound_to(invocation)));
            }
            assert!(notices.try_recv().is_err());
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_child_cannot_control_its_starter_and_falls_back_when_it_holds_the_only_slot() {
        let (job, scope) = crate::jobs::tests::Job::with_slots(1).await;
        let parent = job.fixture.live.parent(&scope).unwrap();
        assert_eq!(job.fixture.children.jobs.free_permits(), 0);
        let output = tokio::time::timeout(
            WAIT,
            job.fixture
                .children
                .run(parent, "local-qwen", task("[jobs]")),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(output.matches("no job 1 of yours").count(), 3, "{output}");
        assert_eq!(
            output
                .matches("the only background slot is busy, so this job runs in the foreground")
                .count(),
            2,
            "{output}"
        );
        assert!(output.contains("first\nsecond\n"), "{output}");
        job.stop().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn answering_or_reaching_the_cutoff_stops_a_childs_job_without_a_chat_turn() {
        for (timeout, request) in [
            (Duration::from_secs(60), "[probe] [background] [pause]"),
            (
                CUTOFF_MARGIN + Duration::from_secs(1),
                "[probe] [background] [wait]",
            ),
        ] {
            let fixture = Fixture::new(false, Vec::new(), 1).await;
            let jobs = &fixture.children.jobs;
            let mut notices = jobs.take_notices();
            let run = fixture.writer(timeout, task(request));
            tokio::pin!(run);
            tokio::select! {
                outcome = &mut run => panic!("ended early: {outcome:?}"),
                () = fixture.broker.held() => {}
            }
            assert_eq!(jobs.free_permits(), 7);
            if request.contains("[pause]") {
                fixture.script.release.notify_one();
                assert_eq!(run.await.unwrap(), "first");
            } else {
                assert!(matches!(run.await, Err(ChildRefusal::Deadline(_))));
            }
            assert!(settled(|| fixture.broker.closed.load(Ordering::SeqCst) && jobs.free_permits() == 8).await);
            assert!(notices.try_recv().is_err());
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_childs_broker_calls_carry_the_parent_legs_claim_and_trace() {
        let fixture = Fixture::new(false, Vec::new(), 1).await;
        let thread = Conversation {
            kind: ConversationKind::Channel,
            container: Some("t0123abc".to_owned()),
            id: "c0123".to_owned(),
            thread: Some("1700000000.000100".to_owned()),
        };
        let mut parent_claim = claim(
            "writer",
            ChatTransportKind::Slack,
            thread,
            Some(ConversationLevel::Channel),
        );
        if let Some(scope) = parent_claim.scope.as_mut() {
            scope.participant = Some("bob".to_owned());
        }
        let tree = fixture.tree(Duration::from_secs(60));
        let parent = fixture.register(&parent_claim, &tree);

        let answer = fixture
            .children
            .run(fixture.call(&parent), "local-qwen", task("[probe]"))
            .await;

        assert_eq!(answer.unwrap(), "child answer");
        assert_eq!(
            fixture.script.callers.lock().as_slice(),
            std::slice::from_ref(&parent_claim)
        );
        let runs = fixture.broker.runs();
        assert_eq!(runs.len(), 1);
        let (attestation, invocation, trace_parent) = &runs[0];
        assert!(attestation.as_ref() == Some(&parent_claim.bound_to(invocation.clone())));
        assert_eq!(
            attestation
                .as_ref()
                .and_then(|claim| claim.scope.as_ref())
                .and_then(|scope| scope.level),
            Some(ConversationLevel::Channel)
        );
        assert_eq!(
            invocation.as_str(),
            format!("{}-2", parent.identifiers.trace())
        );
        assert_eq!(trace_parent.trace(), parent.identifiers.trace());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_childs_command_runs_whatever_participant_its_model_names() {
        let (capture, _guard) = crate::tests::capture_spans();
        for participant in ["", "p9"] {
            let mut fixture = Fixture::new(false, Vec::new(), 1).await;
            let mut call = crate::tests::script_call("probe asker");
            call.tool_calls[0].function.arguments =
                json!({"command": "probe asker", "as": participant}).to_string();
            let model = crate::tests::ModelScript::new([call, crate::tests::answer("done")]);
            Arc::get_mut(&mut fixture.children).unwrap().models =
                Arc::new(ModelCache::new(Arc::new(Arc::clone(&model))));

            let answer = fixture
                .writer(Duration::from_secs(60), task("count the files"))
                .await;

            assert_eq!(answer.unwrap(), "done");
            assert_eq!(
                crate::tests::tool_message(&model, 1),
                "probed\n[exit code: 0]"
            );
            assert_eq!(fixture.broker.runs().len(), 1);
        }
        assert!(
            capture
                .events_where("dekopon_agent", &[("tool_call.ignored_arguments", "as")])
                .is_empty()
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_oversized_answer_is_cut_at_a_character_boundary_inside_the_limit() {
        let fixture = Fixture::new(false, Vec::new(), 1).await;

        let answer = fixture
            .writer(Duration::from_secs(60), task("[big]"))
            .await
            .unwrap();

        assert!(answer.len() <= ANSWER_LIMIT);
        let kept = answer.strip_suffix(ANSWER_CUT).unwrap();
        assert!(kept.len() > ANSWER_LIMIT - ANSWER_CUT.len() - '€'.len_utf8());
        assert!(kept.chars().all(|character| character == '€'));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_childs_prompt_span_joins_the_handlers_trace() {
        use opentelemetry::trace::TracerProvider as _;
        use tracing_subscriber::prelude::*;

        let (provider, exported) = crate::tests::exporting_provider();
        let _subscriber = tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("subagent-test")))
            .set_default();
        let fixture = Fixture::new(false, Vec::new(), 1).await;
        let handler = tracing::info_span!("gateway.subagent");

        let answer = fixture
            .writer(Duration::from_secs(60), task("say hi"))
            .instrument(handler.clone())
            .await;
        fixture.owner.drain().await;
        drop(handler);
        provider.force_flush().unwrap();

        assert!(answer.is_ok());
        let spans = exported.0.lock();
        let handler = spans
            .iter()
            .find(|span| span.name == "gateway.subagent")
            .unwrap();
        let step = spans
            .iter()
            .find(|span| span.name == "prompt.step")
            .unwrap();
        assert_eq!(
            step.span_context.trace_id(),
            handler.span_context.trace_id()
        );
        assert_eq!(step.parent_span_id, handler.span_context.span_id());
        assert!(spans.iter().all(|span| span.name != "prompt.session"));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn only_a_child_with_workspace_tools_sees_the_workspace_warning() {
        let fixture = Fixture::new(false, Vec::new(), 1).await;
        for workspace in [true, false] {
            fixture.broker.workspace.store(workspace, Ordering::Release);
            fixture
                .writer(Duration::from_secs(60), task("say hi"))
                .await
                .unwrap();
            fixture.owner.drain().await;
        }
        assert_eq!(*fixture.script.workspace_notices.lock(), [1, 0]);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_child_cannot_repeat_or_follow_and_tells_the_parent_how_to_ask() {
        let fixture = Fixture::new(false, Vec::new(), 1).await;
        let result = fixture
            .writer(Duration::from_secs(60), task("[repeat]"))
            .await
            .unwrap();
        assert_eq!(
            result.matches("Ask in your reply and use --asked").count(),
            2,
            "{result}"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_child_is_offered_no_chat_acting_tool() {
        let fixture = Fixture::new(false, Vec::new(), 1).await;

        fixture
            .writer(Duration::from_secs(60), task("say hi"))
            .await
            .unwrap();

        let descriptions = fixture.script.descriptions.lock();
        assert!(descriptions[0].contains("Use `wait` before answering."));
        assert!(!descriptions[0].contains("Background jobs report later"));
        assert_eq!(
            *fixture.script.tools.lock(),
            vec![vec![
                "bash".to_owned(),
                "suggest_improvement".to_owned(),
                "drop_unsent_reply".to_owned(),
            ]]
        );
    }
}
