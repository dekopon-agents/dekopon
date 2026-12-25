// `dekopon-test-support` links another build of this crate, whose types these tests cannot use.
use crate::{
    CapabilityInvoker, CommandProposal, CommandRun, RunCall, RunResult, Streams, render_command,
    render_run,
};
use dekopon_process::TreeContext;

pub(crate) fn run_parsed<I: CapabilityInvoker>(
    invoker: &I,
    call: RunCall,
    streams: Streams,
    tree: &TreeContext,
    parse_command: impl FnOnce(&I, &str, &[String], bool) -> Option<Result<CommandProposal, CommandRun>>,
) -> RunResult {
    let argv = call
        .argv
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>();
    match parse_command(invoker, &call.word, &argv, streams.stdin.is_some()) {
        Some(Ok(proposal)) => {
            let capability = proposal.capability.clone();
            let input = proposal.input.clone();
            let secret_use = proposal.secret_use.clone();
            if !invoker.is_granted(&capability) {
                return render_command(
                    streams,
                    "",
                    format!(
                        "dekopon-shell: {}: requires capability {capability}, which is not granted in this session\n",
                        call.word
                    ),
                    127,
                );
            }
            let result = invoker.invoke(proposal, streams, tree);
            RunResult::Invoked {
                capability,
                input,
                secret_use,
                result,
            }
        }
        Some(Err(rendered)) => render_run(call, Some(rendered), streams),
        None => render_run(call, None, streams),
    }
}
