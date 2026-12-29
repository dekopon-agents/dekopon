use crate::{JobRead, JobWait, job::Collection};
use serde_json::Value;
use std::num::{NonZeroU64, ParseIntError};

use super::{BuiltinContext, CommandFailure, CommandResult};
use dekopon_process::{ExitCode, JobId, JobState, SubagentHandle};

fn parse_job_id(word: &str) -> Result<JobId, ParseIntError> {
    word.strip_prefix('%')
        .unwrap_or(word)
        .parse::<NonZeroU64>()
        .map(|number| JobId::new(number.get()))
}

fn id(word: &str) -> Result<JobId, CommandFailure> {
    parse_job_id(word).map_err(|_invalid| CommandFailure::usage("expected a job id: %N or N"))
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

fn room(room: &crate::JobRoom) -> String {
    let seconds = room.runtime.as_secs();
    let time = if seconds >= 60 && seconds.is_multiple_of(60) {
        format!("{} min", seconds / 60)
    } else if seconds > 0 {
        format!("{seconds} s")
    } else {
        format!("{} ms", room.runtime.as_millis())
    };
    format!(
        "{} of {} slots free. A job started now can run {time}. This turn has {} capability calls left.",
        room.free, room.maximum, room.calls_left
    )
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
            let result = control(context)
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
                JobRead::Finished(job) | JobRead::Recovered { result: job, .. } => {
                    context.failures.read(id, job);
                    (job.outcome.as_str(), Some(job))
                }
            };
            let mut value = serde_json::json!({
                "id": id.get(),
                "outcome": outcome,
                "exit": finished.filter(|job| job.outcome != dekopon_process::JobOutcome::Interrupted).map(|job| job.exit.get()),
                "output": "",
                "bytes": receipt.bytes,
                "lines": receipt.lines,
                "kept": kept,
                "truncated": false,
                "assets": finished.into_iter().flat_map(|job| &job.assets).map(|id| format!("chat-asset:{id}")).collect::<Vec<_>>(),
            });
            let subagents = match finished {
                Some(job) => job.subagents.clone(),
                None => control(context)
                    .list()
                    .into_iter()
                    .find(|row| row.id == id)
                    .map_or_else(Vec::new, |row| row.subagents),
            };
            if !subagents.is_empty() {
                value["subagents"] =
                    serde_json::json!(subagents.iter().map(|run| &run.details).collect::<Vec<_>>());
            }
            if let JobRead::Recovered { script, .. } = &result {
                value["script"] = serde_json::json!(script);
            }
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
    let mut lines: Vec<_> = control
        .list()
        .into_iter()
        .map(|row| {
            if ids_only {
                return row.id.to_string();
            }
            let text = crate::job::head(&row.text);
            let mut line = match row.state {
                JobState::Running { elapsed } => {
                    format!("[{}] running {}s", row.id, elapsed.as_secs())
                }
                JobState::Finished {
                    outcome: dekopon_process::JobOutcome::Interrupted,
                    after,
                    ..
                } => format!("[{}] interrupted {}s", row.id, after.as_secs()),
                JobState::Finished {
                    outcome,
                    exit,
                    after,
                } => format!(
                    "[{}] {outcome} exit {} after {}s",
                    row.id,
                    exit.get(),
                    after.as_secs()
                ),
            };
            for child in row.subagents {
                line.push_str(&format!(" {}", child.details));
            }
            format!("{line} {text}")
        })
        .collect();
    if ids_only {
        return Ok(CommandResult::lines(lines));
    }
    let available = control.room(context.budget.tree());
    lines.extend(available.helpers.lines().map(str::to_owned));
    let mut result = CommandResult::lines(lines);
    result.job = Some(Display::Room(room(&available)));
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
    let ids = if arguments.is_empty() {
        context.jobs.targets.keys().copied().collect()
    } else {
        ids
    };
    let mut status = ExitCode::SUCCESS;
    let mut refusal = None;
    let answers = control.wait(&ids, &|| {
        !context.budget.tree().is_cancelled() && context.budget.check_deadline().is_ok()
    });
    for (id, answer) in ids.into_iter().zip(answers) {
        match answer {
            Ok(JobWait::Exited(result)) => {
                if let Some(job) = &context.budget.tree().job_artifacts {
                    job.collect_subagents(&result.subagents);
                }
                context.failures.waited(id, &result);
                if !arguments.is_empty() {
                    status = result.exit;
                }
                context.jobs.ready.push((id, Collection::Exited(result)));
            }
            Ok(JobWait::Interrupted) => context.jobs.cut_off.push(id),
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
    if arguments.is_empty() || refusal.is_some() || !context.jobs.cut_off.is_empty() {
        context.failures.discard_status();
    }
    if !context.jobs.cut_off.is_empty() {
        context.budget.charge_step()?;
    }
    if let Some(error) = refusal {
        return Err(CommandFailure::failed(error.to_string()));
    }
    Ok(CommandResult::status(status))
}

#[derive(Eq, Ord, PartialEq, PartialOrd)]
enum Target {
    Job(JobId),
    Subagent(SubagentHandle),
}

impl Target {
    fn parse(word: &str) -> Result<Self, CommandFailure> {
        const HINT: &str = "Use `jobs` to find IDs. `kill s7` stops one subagent and its work. `kill 4` or `kill %4` stops the whole job and its descendants.";
        let invalid = |error| CommandFailure::usage(format!("{error}. {HINT}"));
        let Some(digits) = word.strip_prefix('s') else {
            return parse_job_id(word).map(Self::Job).map_err(invalid);
        };
        let handle = SubagentHandle(digits.parse().map_err(invalid)?);
        if handle.0 == 0 || handle.to_string() != word {
            return Err(CommandFailure::usage(HINT));
        }
        Ok(Self::Subagent(handle))
    }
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
        .ok_or_else(|| CommandFailure::usage("usage: kill [-s SIG | -SIG] job-or-subagent ..."))?;
    let first_id = if first == "-s" {
        words
            .next()
            .ok_or_else(|| CommandFailure::usage("usage: kill -s SIG job-or-subagent ..."))?;
        None
    } else if first.starts_with('-') {
        None
    } else {
        Some(first)
    };
    let mut ids = first_id
        .into_iter()
        .chain(words)
        .map(|word| Target::parse(word))
        .collect::<Result<Vec<_>, _>>()?;
    if ids.is_empty() {
        return Err(CommandFailure::usage(
            "usage: kill [-s SIG | -SIG] job-or-subagent ...",
        ));
    }
    // A job's number is above its starter's, so `kill 1 2` never finds 2 already ended by 1.
    ids.sort_unstable_by(|left, right| right.cmp(left));
    let mut refusal = None;
    for id in ids {
        let result = match id {
            Target::Job(job) => control.kill(job),
            Target::Subagent(child) => control.kill_subagent(child),
        };
        if let Err(error) = result {
            refusal = Some(error);
        }
    }
    if let Some(error) = refusal {
        return Err(CommandFailure::failed(error.to_string()));
    }
    Ok(CommandResult::status(ExitCode::SUCCESS))
}
