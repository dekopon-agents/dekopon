use crate::{JobRead, JobWait, job::Collection};
use serde_json::Value;

use super::{BuiltinContext, CommandFailure, CommandResult};
use dekopon_process::{ExitCode, JobId, JobState};

fn id(word: &str) -> Result<JobId, CommandFailure> {
    let digits = word.strip_prefix('%').unwrap_or(word);
    let number = digits
        .parse::<u64>()
        .map_err(|_invalid| CommandFailure::usage("expected a job id: %N or N"))?;
    if number == 0 {
        return Err(CommandFailure::usage("expected a job id: %N or N"));
    }
    Ok(JobId::new(number))
}

fn control<'a>(context: &'a BuiltinContext<'_>) -> &'a dyn crate::JobControl {
    context
        .invoker
        .job_control()
        .unwrap_or(context.jobs.local.as_ref())
}

#[derive(Debug)]
pub(crate) enum Display {
    Result(JobRead),
    Room(String),
}

fn room(control: &dyn crate::JobControl, tree: &dekopon_process::TreeContext) -> String {
    let room = control.room(tree);
    let calls = tree.calls();
    let left = calls.maximum().saturating_sub(calls.used());
    let seconds = room.runtime.as_secs();
    let time = if seconds >= 60 && seconds.is_multiple_of(60) {
        format!("{} min", seconds / 60)
    } else if seconds > 0 {
        format!("{seconds} s")
    } else {
        format!("{} ms", room.runtime.as_millis())
    };
    format!(
        "{} of {} slots free. A job started now can run {time}. This turn has {left} capability calls left.",
        room.free, room.maximum
    )
}

fn authorize(
    control: &dyn crate::JobControl,
    context: &BuiltinContext<'_>,
    capability: &str,
) -> Result<(), CommandFailure> {
    if control.requires_authorization()
        && !crate::authorize_host_action(
            context.invoker,
            capability,
            serde_json::json!({}),
            context.budget.tree(),
        )
    {
        return Err(CommandFailure::failed(
            "That background job action is not authorized. Run `cap --list` to see your grants.",
        ));
    }
    Ok(())
}

pub(crate) fn jobs(
    context: &mut BuiltinContext<'_>,
    arguments: &[String],
    _input: Option<Value>,
) -> Result<CommandResult, CommandFailure> {
    let ids_only = match arguments {
        [] => false,
        [one] if one == "-l" => false,
        [one] if one == "-p" => true,
        [option, word] if option == "--result" => {
            let id = id(word)?;
            let control = control(context);
            authorize(control, context, crate::job::WAIT_JOBS_CAPABILITY)?;
            let result = control
                .result(id)
                .map_err(|error| CommandFailure::failed(error.to_string()))?;
            use dekopon_core::spool::CopyStatus;
            let receipt = &result.output().receipt;
            let kept = match &receipt.copy {
                CopyStatus::Whole { id } => {
                    serde_json::json!({"spool": format!("spool/{id}"), "whole": true})
                }
                CopyStatus::Prefix { id, .. } => {
                    serde_json::json!({"spool": format!("spool/{id}"), "whole": false})
                }
                CopyStatus::NotKept { reason } => serde_json::json!({"nowhere": reason}),
            };
            let (outcome, finished) = match &result {
                JobRead::Running(_) => ("running", None),
                JobRead::Finished(job) => (job.outcome.as_str(), Some(job)),
            };
            let mut value = serde_json::json!({
                "id": id.get(),
                "outcome": outcome,
                "exit": finished.map(|job| job.exit.get()),
                "output": "",
                "bytes": receipt.bytes,
                "lines": receipt.lines,
                "kept": kept,
                "truncated": false,
                "assets": finished.into_iter().flat_map(|job| &job.assets).map(|id| format!("chat-asset:{id}")).collect::<Vec<_>>(),
            });
            if let Some(job) = finished
                && !job.asset_errors.is_empty()
            {
                value["asset_errors"] = serde_json::json!(job.asset_errors);
            }
            let mut command = CommandResult::value(value);
            command.job = Some(Display::Result(result));
            return Ok(command);
        }
        _ => return Err(CommandFailure::usage("usage: jobs [-l | -p | --result N]")),
    };
    let control = control(context);
    authorize(control, context, crate::job::LIST_JOBS_CAPABILITY)?;
    let lines = control
        .list()
        .into_iter()
        .map(|row| {
            if ids_only {
                return row.id.to_string();
            }
            let end = row
                .text
                .char_indices()
                .map(|(index, _)| index)
                .take_while(|index| *index <= 200)
                .last()
                .unwrap_or(0);
            let text = if row.text.len() <= 200 {
                &row.text
            } else {
                &row.text[..end]
            };
            match row.state {
                JobState::Running { elapsed } => {
                    let mut line = format!("[{}] running {}s", row.id, elapsed.as_secs());
                    for child in row.subagents {
                        line.push_str(&format!(
                            " [subagent {} {}s left]",
                            child.model,
                            child.remaining.as_secs()
                        ));
                    }
                    format!("{line} {text}")
                }
                JobState::Finished {
                    outcome,
                    exit,
                    after,
                } => format!(
                    "[{}] {outcome} exit {} after {}s {text}",
                    row.id,
                    exit.get(),
                    after.as_secs()
                ),
            }
        })
        .collect();
    let mut result = CommandResult::lines(lines);
    if !ids_only {
        result.job = Some(Display::Room(room(control, context.budget.tree())));
    }
    Ok(result)
}

pub(crate) fn wait(
    context: &mut BuiltinContext<'_>,
    arguments: &[String],
    _input: Option<Value>,
) -> Result<CommandResult, CommandFailure> {
    let control = control(context);
    let ids = arguments
        .iter()
        .map(|word| id(word))
        .collect::<Result<Vec<_>, _>>()?;
    authorize(control, context, crate::job::WAIT_JOBS_CAPABILITY)?;
    let ids = if arguments.is_empty() {
        context.jobs.targets.keys().copied().collect()
    } else {
        ids
    };
    let mut interrupted = false;
    let mut status = ExitCode::SUCCESS;
    let mut refusal = None;
    let answers = control.wait(&ids, &|| {
        !context.budget.tree().is_cancelled() && context.budget.check_deadline().is_ok()
    });
    for (id, answer) in ids.into_iter().zip(answers) {
        match answer {
            Ok(JobWait::Exited(result)) => {
                status = result.exit;
                context.jobs.ready.push((id, Collection::Exited(result)));
            }
            Ok(JobWait::Interrupted) => interrupted = true,
            Err(error) => {
                if error == crate::JobRefusal::NotYours(id)
                    && context.jobs.targets.contains_key(&id)
                {
                    context.jobs.ready.push((id, Collection::Evicted));
                }
                refusal = Some(error);
            }
        }
    }
    if interrupted {
        context.budget.charge_step()?;
    }
    if let Some(error) = refusal {
        return Err(CommandFailure::failed(error.to_string()));
    }
    Ok(CommandResult::status(status))
}

pub(crate) fn kill(
    context: &mut BuiltinContext<'_>,
    arguments: &[String],
    _input: Option<Value>,
) -> Result<CommandResult, CommandFailure> {
    let control = control(context);
    let mut words = arguments.iter();
    let first = words
        .next()
        .ok_or_else(|| CommandFailure::usage("usage: kill [-s SIG | -SIG] job ..."))?;
    let first_id = if first == "-s" {
        words
            .next()
            .ok_or_else(|| CommandFailure::usage("usage: kill -s SIG job ..."))?;
        None
    } else if first.starts_with('-') {
        None
    } else {
        Some(first)
    };
    let ids = first_id
        .into_iter()
        .chain(words)
        .map(|word| id(word))
        .collect::<Result<Vec<_>, _>>()?;
    if ids.is_empty() {
        return Err(CommandFailure::usage("usage: kill [-s SIG | -SIG] job ..."));
    }
    authorize(control, context, crate::job::CANCEL_JOB_CAPABILITY)?;
    let mut refusal = None;
    for id in ids {
        if let Err(error) = control.kill(id) {
            refusal = Some(error);
        }
    }
    if let Some(error) = refusal {
        return Err(CommandFailure::failed(error.to_string()));
    }
    Ok(CommandResult::status(ExitCode::SUCCESS))
}
