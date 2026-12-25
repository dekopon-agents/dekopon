use std::process::ExitCode;

use dekopon_concurrency::offload;
use dekopon_telemetry::Install;

pub(crate) fn finish(
    runtime: tokio::runtime::Runtime,
    work: impl Future<Output = ExitCode>,
) -> ExitCode {
    let code = runtime.block_on(work);
    // Blocking work still running here outlived the shutdown deadline; it ends with the process.
    runtime.shutdown_background();
    code
}

pub(crate) async fn observed<E: std::error::Error + 'static>(
    install: Install,
    work: impl Future<Output = Result<(), E>>,
    deadline: Option<dekopon_brokerd::ShutdownDeadline>,
) -> ExitCode {
    let telemetry = match install.install() {
        Ok(guard) => guard,
        Err(error) => {
            eprintln!("dekopon-brokerd: could not install tracing subscriber: {error}");
            return ExitCode::FAILURE;
        }
    };
    let code = match work.await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            const CLASS: &str = "startup-or-serve";
            if deadline
                .as_ref()
                .and_then(dekopon_brokerd::ShutdownDeadline::get)
                .is_none()
            {
                dekopon_core::error_event!(
                    event: "broker_exit",
                    class: CLASS,
                    error: &error
                );
            }
            if deadline.is_none() {
                ExitCode::FAILURE
            } else {
                diagnostic(
                    &format!(
                        "{}\n",
                        serde_json::json!({
                            "level": "ERROR",
                            "event": "broker_exit",
                            "error.type": CLASS,
                            "error": dekopon_core::cause_chain(&error),
                            "message": dekopon_core::EventMessage("broker_exit").to_string(),
                            "target": "dekopon_brokerd",
                        })
                    ),
                    ExitCode::FAILURE,
                )
            }
        }
    };
    let flushed = match deadline
        .as_ref()
        .and_then(dekopon_brokerd::ShutdownDeadline::get)
    {
        None => match offload(move || telemetry.shutdown()).await {
            Ok(flushed) => flushed,
            Err(error) => {
                return diagnostic(
                    &format!(
                        "dekopon-brokerd: telemetry flush failed: {}\n",
                        dekopon_core::TaskOutcome::from(error)
                    ),
                    code,
                );
            }
        },
        Some(deadline) if tokio::time::Instant::now() >= deadline => {
            return diagnostic(
                "dekopon-brokerd: telemetry flush abandoned at the shutdown deadline\n",
                code,
            );
        }
        Some(deadline) => {
            let flush = offload(move || telemetry.shutdown());
            match tokio::time::timeout_at(deadline, flush).await {
                Ok(Ok(flushed)) => flushed,
                Ok(Err(error)) => {
                    return diagnostic(
                        &format!(
                            "dekopon-brokerd: telemetry flush failed: {}\n",
                            dekopon_core::TaskOutcome::from(error)
                        ),
                        code,
                    );
                }
                Err(_) => {
                    return diagnostic(
                        "dekopon-brokerd: telemetry flush abandoned at the shutdown deadline\n",
                        code,
                    );
                }
            }
        }
    };
    if let Err(error) = flushed {
        dekopon_core::error_event!(
            event: "broker_telemetry_shutdown_failed",
            class: "telemetry-shutdown",
            error: &error
        );
    }
    code
}

fn diagnostic(message: &str, code: ExitCode) -> ExitCode {
    use rustix::fs::{OFlags, fcntl_getfl, fcntl_setfl};

    let stderr = std::io::stderr();
    let written = (|| {
        let flags = fcntl_getfl(&stderr)?;
        fcntl_setfl(&stderr, flags | OFlags::NONBLOCK)?;
        let result = rustix::io::write(&stderr, message.as_bytes());
        let restored = fcntl_setfl(&stderr, flags);
        result?;
        restored
    })();
    match written {
        Ok(()) | Err(_) => code,
    }
}
