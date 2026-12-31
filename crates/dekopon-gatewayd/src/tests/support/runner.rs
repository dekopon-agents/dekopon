use crate::tests::*;

tokio::task_local! {
    pub(crate) static GATEWAY_STORE: Arc<std::sync::OnceLock<std::sync::Weak<crate::store::DurableStore>>>;
    pub(crate) static BEFORE_RESUME: Arc<ResumePause>;
}

#[derive(Default)]
pub(crate) struct ResumePause {
    pub(crate) follows: std::sync::OnceLock<std::sync::Weak<crate::follow::FollowTable>>,
    pub(crate) release: tokio::sync::Notify,
}

pub(crate) async fn before_resume(follow: Option<&Arc<crate::follow::FollowTable>>) {
    if let Ok(pause) = BEFORE_RESUME.try_with(Arc::clone) {
        pause.follows.set(Arc::downgrade(follow.unwrap())).unwrap();
        pause.release.notified().await;
    }
}

pub(crate) fn observe_store(store: &Arc<crate::store::DurableStore>) {
    if let Ok(slot) = GATEWAY_STORE.try_with(Arc::clone) {
        slot.set(Arc::downgrade(store)).unwrap();
    }
}

pub(crate) fn fixture_liveness() -> BTreeMap<ConversationKind, Arc<ResolvedLiveness>> {
    let liveness = Arc::new(ResolvedLiveness {
        settings: LivenessSettings {
            working: WorkingReaction::Auto,
            seen: SeenReaction::On,
            progress: ProgressSurface::Off,
            stream: true,
        },
        ..ResolvedLiveness::default()
    });
    [
        ConversationKind::DirectMessage,
        ConversationKind::GroupDirectMessage,
        ConversationKind::Channel,
        ConversationKind::Thread,
    ]
    .into_iter()
    .map(|kind| (kind, Arc::clone(&liveness)))
    .collect()
}

pub(crate) fn runner(
    broker: ResolvedBroker,
    models: Arc<ModelScript>,
    max_concurrent: usize,
) -> Arc<SessionRunner> {
    runner_with(
        broker,
        Arc::new(models) as Arc<dyn ModelFactory>,
        max_concurrent,
    )
}

pub(crate) fn runner_with(
    broker: ResolvedBroker,
    models: Arc<dyn ModelFactory>,
    max_concurrent: usize,
) -> Arc<SessionRunner> {
    runner_tracking(broker, models, max_concurrent, 1024)
}

pub(crate) fn unmetered() -> Arc<dekopon_model_token_governor::Metering> {
    Arc::new(dekopon_model_token_governor::Metering::new(
        Vec::new(),
        dekopon_model_token_governor::Metering::system_clock(),
    ))
}

pub(crate) fn metered_runner(
    broker: ResolvedBroker,
    models: Arc<dyn ModelFactory>,
    agent: &str,
    limit: u64,
) -> Arc<SessionRunner> {
    let runner = runner_with(broker, models, 4);
    let mut runner = Arc::into_inner(runner).expect("a fresh runner has one owner");
    runner.metering = Arc::new(dekopon_model_token_governor::Metering::new(
        vec![dekopon_model_token_governor::Budget::new(
            agent.parse().expect("valid agent fixture"),
            None,
            &[dekopon_model_token_governor::MeterSpec::Rolling {
                limit: dekopon_model_token_governor::Tokens(limit),
                period: Duration::from_secs(5 * 3_600),
            }],
            dekopon_model_token_governor::UnixMillis::now(),
        )],
        dekopon_model_token_governor::Metering::system_clock(),
    ));
    Arc::new(runner)
}

pub(crate) fn model_limit(name: &str, limit: u64) -> Arc<dekopon_model_token_governor::Metering> {
    use dekopon_model_token_governor::{Budget, MeterSpec, Metering, Tokens, UnixMillis};
    Arc::new(Metering::new(
        vec![Budget::for_model(
            name.into(),
            &[MeterSpec::Rolling {
                limit: Tokens(limit),
                period: Duration::from_secs(5 * 3600),
            }],
            UnixMillis::now(),
        )],
        Metering::system_clock(),
    ))
}

pub(crate) fn serving_threads() -> dekopon_process::ShellThreads {
    dekopon_test_support::supply_worker();
    match tokio::runtime::Handle::try_current() {
        Ok(runtime) => dekopon_process::ShellThreads::new(16, runtime),
        Err(_outside_runtime) => dekopon_test_support::shell_threads(),
    }
}

pub(crate) fn runner_tracking(
    broker: ResolvedBroker,
    models: Arc<dyn ModelFactory>,
    max_concurrent: usize,
    max_conversations: usize,
) -> Arc<SessionRunner> {
    let thread_owner = crate::threads::Owner::new(16);
    Arc::new(SessionRunner {
        pending_notices: dekopon_concurrency::Mutex::new(
            "session.pending_notices",
            Default::default(),
        ),
        broker,
        models: Arc::new(ModelCache::new(models)),
        gate: SessionGate::new(max_concurrent),
        reply_on_busy: true,
        conversations: ConversationStore::new(max_conversations),
        journal: None,
        summaries: None,
        follow: None,
        assets: Arc::new(AssetStore::new(
            max_conversations,
            Duration::from_secs(60 * 60),
        )),
        asset_fetchers: HashMap::new(),
        thread_ownership: HashMap::new(),
        wakes: None,
        durable: None,
        footer_templates: Arc::new(crate::progress::FooterTemplates::new(max_conversations)),
        mail: Arc::new(crate::store::MailStore::at_boot(None).expect("mail in memory")),
        jobs: Arc::new(crate::jobs::Jobs::new(
            crate::config::DEFAULT_MAX_JOBS,
            Arc::clone(&thread_owner),
        )),
        metering: unmetered(),
        shell_threads: serving_threads(),
        thread_owner,
        running: crate::session::Folder::new(None),
    })
}

pub(crate) async fn native_join<F: std::future::Future>(join: F) -> F::Output {
    if !matches!(
        tokio::runtime::Handle::current().runtime_flavor(),
        tokio::runtime::RuntimeFlavor::CurrentThread
    ) {
        return join.await;
    }
    let clock = tokio::time::Instant::now();
    std::thread::yield_now();
    if tokio::time::Instant::now() != clock {
        return join.await;
    }
    // A blocking task holds a paused clock; yielding does not, because a thread paused between
    // marking this task woken and queueing it leaves the runtime idle.
    let (joined, held) = std::sync::mpsc::channel::<()>();
    let hold = tokio::task::spawn_blocking(move || held.recv());
    let output = join.await;
    drop(joined);
    drop(hold.await);
    output
}

pub(crate) struct GatewayChild(Option<std::process::Child>);

impl GatewayChild {
    pub(crate) fn start(path: PathBuf) -> Self {
        Self::fixture("tests::support::runner::gateway_subprocess", path)
    }

    pub(crate) fn fixture(test: &str, path: PathBuf) -> Self {
        let mut command = std::process::Command::new(std::env::current_exe().unwrap());
        let child = command
            .args(["--ignored", "--exact", test])
            .env("DEKOPON_GATEWAY_TEST_CONFIG", path)
            // The CI shard reads the parent's stdout as a single libtest run.
            .stdout(std::process::Stdio::null())
            .spawn()
            .expect("the fixture gateway subprocess starts");
        Self(Some(child))
    }

    pub(crate) fn terminate(mut self) -> std::io::Result<std::process::ExitStatus> {
        let child = self.0.as_mut().unwrap();
        child.kill()?;
        let result = child.wait()?;
        self.0 = None;
        Ok(result)
    }
}

impl Drop for GatewayChild {
    fn drop(&mut self) {
        if let Some(child) = &mut self.0 {
            if let Err(error) = child.kill() {
                eprintln!("fixture gateway kill: {error}");
            }
            if let Err(error) = child.wait() {
                eprintln!("fixture gateway wait: {error}");
            }
        }
    }
}

#[tokio::test]
#[ignore = "started by GatewayChild"]
async fn gateway_subprocess() {
    let Some(path) = std::env::var_os("DEKOPON_GATEWAY_TEST_CONFIG") else {
        return;
    };
    dekopon_test_support::supply_worker();
    crate::run(path, futures_util::stream::pending(), Duration::ZERO, 32)
        .await
        .unwrap();
}
