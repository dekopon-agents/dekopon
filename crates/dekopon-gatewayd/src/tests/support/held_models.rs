use crate::tests::*;
use tracing::instrument::WithSubscriber as _;

pub(crate) struct InterruptibleModel {
    interruptible_request: usize,
    turns: Mutex<VecDeque<AssistantTurn>>,
    pub(crate) prompts: Mutex<Vec<Vec<ModelMessage>>>,
    tools: Mutex<Vec<Vec<String>>>,
    entered: tokio::sync::Notify,
    release: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    release_signal: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
    pub(crate) interrupted: AtomicUsize,
}

impl InterruptibleModel {
    pub(crate) fn new(turns: impl IntoIterator<Item = AssistantTurn>) -> Arc<Self> {
        Self::at_request(turns, 1)
    }

    pub(crate) fn at_request(
        turns: impl IntoIterator<Item = AssistantTurn>,
        interruptible_request: usize,
    ) -> Arc<Self> {
        let (release, release_signal) = tokio::sync::oneshot::channel();
        Arc::new(Self {
            interruptible_request,
            turns: Mutex::new(turns.into_iter().collect()),
            prompts: Mutex::new(Vec::new()),
            tools: Mutex::new(Vec::new()),
            entered: tokio::sync::Notify::new(),
            release: Mutex::new(Some(release)),
            release_signal: Mutex::new(Some(release_signal)),
            interrupted: AtomicUsize::new(0),
        })
    }

    pub(crate) async fn wait_until_entered(&self) {
        tokio::time::timeout(Duration::from_secs(10), self.entered.notified())
            .await
            .expect("model entered");
    }

    pub(crate) fn release(&self) {
        self.release
            .lock()
            .take()
            .expect("one release")
            .send(())
            .expect("model still waiting");
    }

    pub(crate) fn prompt(&self, index: usize) -> Vec<(String, String)> {
        self.prompts.lock()[index]
            .iter()
            .map(task_time::payload_message)
            .collect()
    }

    pub(crate) fn requests(&self) -> usize {
        self.prompts.lock().len()
    }

    pub(crate) fn tool_names(&self, index: usize) -> Vec<String> {
        self.tools.lock()[index].clone()
    }
}

impl ModelFactory for Arc<InterruptibleModel> {
    fn build_bound(
        &self,
        _model: &Arc<ModelConfig>,
        runtime: tokio::runtime::Handle,
        cancel: tokio::sync::watch::Receiver<bool>,
    ) -> Result<SharedModel, SessionError> {
        Ok(Arc::new(InterruptibleHandle {
            model: Arc::clone(self),
            runtime,
            cancel,
        }))
    }
}

pub(crate) struct InterruptibleHandle {
    model: Arc<InterruptibleModel>,
    runtime: tokio::runtime::Handle,
    cancel: tokio::sync::watch::Receiver<bool>,
}

impl ChatModel for InterruptibleHandle {
    fn complete(
        &self,
        messages: &[ModelMessage],
        tools: &[ModelTool],
        _options: &CompletionOptions,
        _on_event: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
    ) -> Result<AssistantTurn, InferenceError> {
        let request = {
            let mut prompts = self.model.prompts.lock();
            prompts.push(messages.to_vec());
            prompts.len()
        };
        self.model
            .tools
            .lock()
            .push(tools.iter().map(|tool| tool.name.clone()).collect());
        if request == self.model.interruptible_request {
            let release = self
                .model
                .release_signal
                .lock()
                .take()
                .expect("one interruptible request");
            let mut cancel = self.cancel.clone();
            self.model.entered.notify_one();
            let interrupted = self.runtime.block_on(async {
                tokio::time::timeout(Duration::from_secs(10), async {
                    tokio::select! {
                        stopped = cancel.wait_for(|stopped| *stopped) => {
                            assert!(stopped.is_ok(), "model cancellation stays open");
                            true
                        }
                        released = release => {
                            released.expect("test releases the model");
                            false
                        }
                    }
                })
                .await
                .expect("model released or cancelled")
            });
            if interrupted {
                self.model.interrupted.fetch_add(1, Ordering::SeqCst);
                return Err(InferenceError::Cancelled);
            }
        }
        Ok(self.model.turns.lock().pop_front().expect("scripted turn"))
    }
}

pub(crate) struct BlockedModel {
    entered: Mutex<Option<std::sync::mpsc::Sender<()>>>,
    entered_signal: tokio::sync::Mutex<std::sync::mpsc::Receiver<()>>,
    release: Mutex<Option<std::sync::mpsc::Sender<()>>>,
    release_signal: Mutex<Option<std::sync::mpsc::Receiver<()>>>,
    turn: AssistantTurn,
}

impl BlockedModel {
    pub(crate) fn new(answer_text: &str) -> Arc<Self> {
        Self::with_turn(answer(answer_text))
    }

    pub(crate) fn with_turn(turn: AssistantTurn) -> Arc<Self> {
        let (entered, entered_signal) = std::sync::mpsc::channel();
        let (release, release_signal) = std::sync::mpsc::channel();
        Arc::new(Self {
            entered: Mutex::new(Some(entered)),
            entered_signal: tokio::sync::Mutex::new(entered_signal),
            release: Mutex::new(Some(release)),
            release_signal: Mutex::new(Some(release_signal)),
            turn,
        })
    }

    pub(crate) async fn wait_until_entered(&self) {
        let guard = self.entered_signal.lock().await;
        tokio::task::block_in_place(|| {
            guard
                .recv_timeout(Duration::from_secs(10))
                .expect("the session reached the model");
        });
    }

    pub(crate) fn release(&self) {
        if let Some(sender) = self.release.lock().take() {
            #[allow(
                clippy::let_underscore_must_use,
                reason = "a blocked model that already gave up on being released fails the test at \
                          its own recv_timeout, not here"
            )]
            let _ = sender.send(());
        }
    }
}

impl ModelFactory for Arc<BlockedModel> {
    fn build_bound(
        &self,
        _model: &Arc<ModelConfig>,
        _runtime: tokio::runtime::Handle,
        _cancel: tokio::sync::watch::Receiver<bool>,
    ) -> Result<SharedModel, SessionError> {
        Ok(Arc::new(BlockedHandle(Arc::clone(self))))
    }
}

pub(crate) struct BlockedHandle(pub(crate) Arc<BlockedModel>);

impl ChatModel for BlockedHandle {
    #[allow(
        clippy::let_underscore_must_use,
        reason = "both halves are the test's own rendezvous: an unobserved entry signal fails \
                  wait_until_entered, and a release that never arrives is bounded by the timeout"
    )]
    fn complete(
        &self,
        _messages: &[ModelMessage],
        _tools: &[ModelTool],
        _options: &CompletionOptions,
        _on_event: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
    ) -> Result<AssistantTurn, InferenceError> {
        if let Some(sender) = self.0.entered.lock().take() {
            let _ = sender.send(());
        }
        if let Some(receiver) = self.0.release_signal.lock().take() {
            let _ = receiver.recv_timeout(Duration::from_secs(30));
        }
        Ok(self.0.turn.clone())
    }
}

pub(crate) struct UnbuildableModel;

impl ModelFactory for UnbuildableModel {
    fn build_bound(
        &self,
        _model: &Arc<ModelConfig>,
        _runtime: tokio::runtime::Handle,
        _cancel: tokio::sync::watch::Receiver<bool>,
    ) -> Result<SharedModel, SessionError> {
        Err(SessionError::Model(InferenceError::Protocol(
            dekopon_model::error::ProtocolFailure::NoChoices,
        )))
    }
}

impl ModelFactory for Arc<dekopon_test_support::ScriptedStreamModel> {
    fn build_bound(
        &self,
        _model: &Arc<ModelConfig>,
        _runtime: tokio::runtime::Handle,
        _cancel: tokio::sync::watch::Receiver<bool>,
    ) -> Result<SharedModel, SessionError> {
        Ok(Arc::clone(self) as SharedModel)
    }
}

pub(crate) fn image_model() -> ModelConfig {
    let mut model = model_config();
    if let ModelConfig::OpenaiCompatible { modalities, .. } = &mut model {
        *modalities = vec![crate::config::Modality::Image];
    }
    model
}

pub(crate) async fn begin_parked_turn(
    runner: &mut Arc<SessionRunner>,
    route: crate::routes::BoundRoute,
    inbound: InboundMessage,
    driver: Arc<dyn ChatDriver>,
) -> (
    Arc<dekopon_test_support::ScriptedStreamModel>,
    tokio::task::JoinHandle<()>,
) {
    begin_parked_turn_with_answer(runner, route, inbound, driver, answer("too late")).await
}

pub(crate) async fn begin_parked_turn_with_answer(
    runner: &mut Arc<SessionRunner>,
    route: crate::routes::BoundRoute,
    inbound: InboundMessage,
    driver: Arc<dyn ChatDriver>,
    turn: AssistantTurn,
) -> (
    Arc<dekopon_test_support::ScriptedStreamModel>,
    tokio::task::JoinHandle<()>,
) {
    let model = Arc::new(dekopon_test_support::ScriptedStreamModel::parked(
        turn,
        Duration::from_secs(30),
    ));
    Arc::get_mut(runner).expect("no active session").models =
        Arc::new(ModelCache::new(Arc::new(Arc::clone(&model))));
    let session = tokio::spawn(
        run_session(Arc::clone(runner), route, inbound, driver).with_current_subscriber(),
    );
    model.wait_until_asked().await;
    (model, session)
}

pub(crate) async fn finish_wall_clock_turn(
    model: &dekopon_test_support::ScriptedStreamModel,
    session: tokio::task::JoinHandle<()>,
) {
    tokio::time::advance(Duration::from_secs(31)).await;
    for _ in 0..64 {
        tokio::task::yield_now().await;
    }
    model.release_next();
    session.await.expect("the stopped turn unwinds");
}
