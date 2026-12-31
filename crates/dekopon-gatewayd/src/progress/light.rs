use super::Chat;
use super::chat::{Calls, Pace, due};
use crate::{
    config::{LivenessSettings, WorkingReaction},
    routes::BoundRoute,
    transport::{ChatDriver, InboundMessage, LivenessTarget, Status},
};
use std::{
    sync::{Arc, atomic::AtomicBool},
    time::Duration,
};
use tokio::{
    sync::{oneshot, watch},
    time::Instant,
};

pub(crate) struct SignInputs {
    target: Arc<LivenessTarget>,
    transport: String,
    settings: LivenessSettings,
}
impl SignInputs {
    pub(crate) fn of(route: &BoundRoute, message: &InboundMessage) -> Option<Self> {
        Some(Self {
            target: Arc::new(message.liveness.clone()?),
            transport: message.transport.clone(),
            settings: route
                .indicators
                .get(&message.conversation.kind)
                .map_or_else(LivenessSettings::default, |resolved| resolved.settings),
        })
    }
}
enum Lift {
    Take(oneshot::Sender<Light>),
    Clear(oneshot::Sender<()>),
}
pub(crate) struct WaitingSign {
    lift: oneshot::Sender<Lift>,
    target: Arc<LivenessTarget>,
    visible: Arc<AtomicBool>,
}
pub(crate) struct ShownSign {
    inputs: Box<SignInputs>,
    lift: oneshot::Receiver<Lift>,
    visible: Arc<AtomicBool>,
}
impl WaitingSign {
    pub(crate) fn raise(inputs: Box<SignInputs>) -> (Self, ShownSign) {
        let (sender, lift) = oneshot::channel();
        let waiting = Self {
            lift: sender,
            target: Arc::clone(&inputs.target),
            visible: Arc::default(),
        };
        let shown = ShownSign {
            inputs,
            lift,
            visible: Arc::clone(&waiting.visible),
        };
        (waiting, shown)
    }
    pub(super) fn visibility_for(&self, target: &LivenessTarget) -> Option<Arc<AtomicBool>> {
        (self.target.as_ref() == target).then(|| Arc::clone(&self.visible))
    }
    pub(crate) async fn clear(self) {
        let (tx, rx) = oneshot::channel();
        if self.lift.send(Lift::Clear(tx)).is_ok() {
            drop(dekopon_concurrency::wait("progress.sign", rx).await);
        }
    }
}
impl ShownSign {
    pub(crate) async fn show(mut self, driver: Arc<dyn ChatDriver>) {
        let calls = Calls::new(driver, self.inputs.transport, self.visible);
        let mut light = Light::new(self.inputs.target, self.inputs.settings);
        light.open(&calls).await;
        loop {
            tokio::select! {
                biased;
                lift = &mut self.lift => {
                    match lift {
                        Ok(Lift::Take(tx)) => {
                            if let Err(mut light) = tx.send(light) {
                                light.put_out(&calls).await;
                            }
                        }
                        Ok(Lift::Clear(tx)) => {
                            light.put_out(&calls).await;
                            drop(tx);
                        }
                        Err(_closed) => light.put_out(&calls).await,
                    }
                    break;
                }
                () = due(light.next()) => light.renew(&calls).await,
            }
        }
        calls.record_skips();
    }
}

struct Light {
    target: Arc<LivenessTarget>,
    settings: LivenessSettings,
    status: Pace,
    typing: Pace,
    reaction: Pace,
    status_active: bool,
    typing_active: bool,
    status_at: Option<Instant>,
    typing_at: Option<Instant>,
}
impl Light {
    fn new(target: Arc<LivenessTarget>, settings: LivenessSettings) -> Self {
        Self {
            target,
            settings,
            status: Pace::new("status"),
            typing: Pace::new("typing"),
            reaction: Pace::new("reaction"),
            status_active: false,
            typing_active: false,
            status_at: None,
            typing_at: None,
        }
    }
    async fn take_over(&mut self, calls: &Calls, sign: WaitingSign) {
        let (tx, rx) = oneshot::channel();
        if sign.lift.send(Lift::Take(tx)).is_ok()
            && let Ok(mut old) = dekopon_concurrency::wait("progress.sign", rx).await
        {
            if old.target == self.target && old.settings == self.settings {
                *self = old;
                return;
            }
            old.put_out(calls).await;
        }
        self.open(calls).await;
    }
    fn next(&self) -> Option<Instant> {
        self.status_at.into_iter().chain(self.typing_at).min()
    }
    async fn react(calls: &Calls, target: &LivenessTarget, pace: &mut Pace) {
        if !pace.attempted()
            && let Some(mark) = calls.driver.reaction()
        {
            drop(pace.indicate(calls, mark.set(target, true)).await);
        }
    }

    async fn open(&mut self, calls: &Calls) {
        self.status_at = calls.driver.status().map(|_| Instant::now());
        self.typing_at = calls.driver.typing().map(|_| Instant::now());
        if self.settings.working == WorkingReaction::On {
            let target = Arc::clone(&self.target);
            let mut reaction = Pace::new("reaction");
            tokio::join!(biased; Self::react(calls, &target, &mut reaction), self.renew(calls));
            self.reaction = reaction;
        } else {
            self.renew(calls).await
        }
    }

    async fn renew(&mut self, calls: &Calls) {
        let driver = &calls.driver;
        if self.status_at.take_if(|at| *at <= Instant::now()).is_some()
            && let Some(status) = driver.status()
        {
            self.status_active = self
                .status
                .indicate(calls, status.set(&self.target, Status::Working))
                .await
                .is_ok();
            self.status_at = driver
                .session_status_renewal()
                .filter(|_| !self.status.given_up())
                .map(|every| {
                    Instant::now()
                        + if self.status_active {
                            every
                        } else {
                            Duration::from_secs(15)
                        }
                });
        }
        if self.typing_at.take_if(|at| *at <= Instant::now()).is_some()
            && let Some(typing) = driver.typing()
        {
            self.typing_active = self
                .typing
                .indicate(calls, typing.renew(&self.target))
                .await
                .is_ok();
            self.typing_at =
                (!self.typing.given_up()).then(|| Instant::now() + typing.renew_every());
        }
        if self.settings.working == WorkingReaction::Auto
            && !self.status_active
            && !self.typing_active
        {
            Self::react(calls, &self.target, &mut self.reaction).await;
        }
    }

    async fn put_out(&mut self, calls: &Calls) {
        if self.status.attempted()
            && let Some(status) = calls.driver.status()
        {
            drop(
                self.status
                    .update(calls, status.set(&self.target, Status::Idle))
                    .await,
            );
        }
        if self.reaction.attempted()
            && let Some(mark) = calls.driver.reaction()
        {
            drop(
                self.reaction
                    .update(calls, mark.set(&self.target, false))
                    .await,
            );
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Stage {
    Waiting,
    Working,
    Delivering,
}

pub(super) async fn keep(
    chat: &Chat,
    sign: Option<WaitingSign>,
    mut stage: watch::Receiver<Stage>,
) {
    let ready = stage
        .wait_for(|phase| *phase != Stage::Waiting)
        .await
        .is_ok();
    let Some(target) = chat.inputs.target.as_ref().filter(|_| ready) else {
        if let Some(sign) = sign {
            sign.clear().await
        }
        return;
    };
    let mut light = Light::new(Arc::new(target.clone()), chat.inputs.settings);
    match sign {
        Some(sign) => light.take_over(&chat.calls, sign).await,
        None => light.open(&chat.calls).await,
    }
    loop {
        tokio::select! {
            biased;
            changed = stage.changed() => {
                if changed.is_err() {
                    break;
                }
                if !light.status_active && light.status_at.is_some() {
                    light.status_at = Some(Instant::now());
                }
            }
            () = due(light.next()) => light.renew(&chat.calls).await,
        }
    }
    light.put_out(&chat.calls).await;
}
