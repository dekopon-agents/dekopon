use std::{future::Future, time::Duration};

use tokio::time::{Instant, error::Elapsed, timeout_at};

tokio::task_local! {
    static OUT_OF_TIME: ();
}

pub(crate) async fn within<F: Future>(limit: Duration, call: F) -> Result<F::Output, Elapsed> {
    by(Instant::now() + limit, call).await
}

// A dropped call cannot tell a deadline from a stop, so the deadline says so while it drops it.
pub(crate) async fn by<F: Future>(deadline: Instant, call: F) -> Result<F::Output, Elapsed> {
    let mut call = Box::pin(call);
    let answered = timeout_at(deadline, call.as_mut()).await;
    if answered.is_err() {
        OUT_OF_TIME.sync_scope((), || drop(call));
    }
    answered
}

pub(super) fn out_of_time() -> bool {
    OUT_OF_TIME.try_with(|()| ()).is_ok()
}
