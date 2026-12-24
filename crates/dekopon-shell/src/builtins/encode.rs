use crate::interp::telemetry::StageObservation;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use dekopon_process::pipe::{CHUNK_BYTES, PipeReader, ReadOutcome};

use super::{CommandFailure, unsupported_flag};
use crate::limits::Budget;

pub(crate) const HELP: &str = "-d";

pub(crate) fn stream(
    arguments: &[String],
    reader: &mut PipeReader<StageObservation>,
    budget: &mut Budget,

    mut emit: impl FnMut(&[u8]) -> Result<bool, CommandFailure>,
) -> Result<(), CommandFailure> {
    let mut decode = false;
    let mut literal = None;
    for argument in arguments {
        match argument.as_str() {
            "-d" | "-D" | "--decode" => decode = true,
            "-" => {}
            flag if flag.starts_with('-') && flag.len() > 1 => {
                return Err(unsupported_flag("base64", flag, HELP));
            }
            other if literal.is_none() => literal = Some(other.as_bytes()),
            _ => {
                return Err(CommandFailure::usage(
                    "base64: at most one literal argument is supported",
                ));
            }
        }
    }
    let mut pending = Vec::with_capacity(if decode { 4 } else { CHUNK_BYTES + 2 });
    let mut decoded = Vec::new();
    let mut finished = false;
    let mut encoded = false;
    let mut process = |chunk: &[u8]| -> Result<bool, CommandFailure> {
        if !decode {
            encoded |= !chunk.is_empty();
            pending.extend_from_slice(chunk);
            let complete = pending.len() / 3 * 3;
            if complete == 0 {
                return Ok(true);
            }
            let output = STANDARD.encode(&pending[..complete]);
            pending.drain(..complete);
            return emit(output.as_bytes());
        }
        decoded.clear();
        for &byte in chunk {
            if byte.is_ascii_whitespace() {
                continue;
            }
            if finished {
                return Err(CommandFailure::failed(
                    "base64: invalid input after padding",
                ));
            }
            pending.push(byte);
            if pending.len() == 4 {
                let valid = decoded.len();
                if let Err(error) = STANDARD.decode_vec(&pending, &mut decoded) {
                    if valid > 0 && !emit(&decoded[..valid])? {
                        return Ok(false);
                    }
                    return Err(CommandFailure::failed(format!(
                        "base64: invalid input: {error}"
                    )));
                }
                finished = pending.contains(&b'=');
                pending.clear();
                if finished {
                    if !emit(&decoded)? {
                        return Ok(false);
                    }
                    decoded.clear();
                }
            }
        }
        Ok(decoded.is_empty() || emit(&decoded)?)
    };
    if let Some(literal) = literal {
        budget.charge_step()?;
        for chunk in literal.chunks(CHUNK_BYTES) {
            if !process(chunk)? {
                return Ok(());
            }
        }
    } else {
        while let ReadOutcome::Bytes(chunk) = reader.read(budget.tree())? {
            budget.charge_step()?;
            if !process(&chunk)? {
                return Ok(());
            }
        }
    }
    if decode && !pending.is_empty() {
        return Err(CommandFailure::failed(
            "base64: invalid input: incomplete group",
        ));
    }
    if encoded {
        budget.charge_step()?;
        emit((STANDARD.encode(&pending) + "\n").as_bytes())?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    use dekopon_process::{
        Limits,
        pipe::{CHUNK_BYTES, PipeReader},
    };

    use crate::limits::Budget;

    fn transformed(arguments: &[&str], input: &[u8]) -> Vec<u8> {
        let mut writes = 0;
        let mut reader =
            PipeReader::from_bytes(input.to_vec(), None, crate::interp::telemetry::stage_read);
        let mut budget = Budget::start(Limits::default());
        let mut output = Vec::new();
        super::stream(
            &arguments
                .iter()
                .map(|argument| (*argument).to_owned())
                .collect::<Vec<_>>(),
            &mut reader,
            &mut budget,
            |part| {
                writes += 1;
                output.extend_from_slice(part);
                Ok(true)
            },
        )
        .expect("valid base64 operation");
        assert!(
            writes <= input.len().div_ceil(CHUNK_BYTES) * 2,
            "{writes} writes"
        );
        output
    }

    #[test]
    fn base64_batches_binary_output_across_read_boundaries() {
        let bytes: Vec<_> = (0..=255).cycle().take(2 * CHUNK_BYTES).collect();
        let encoded = STANDARD.encode(&bytes);
        assert_eq!(transformed(&[], &bytes), format!("{encoded}\n").as_bytes());
        let wrapped = format!(" \n{encoded}\t");
        assert_eq!(transformed(&["-d"], wrapped.as_bytes()), bytes);
    }

    #[test]
    fn decoding_emits_the_valid_prefix_together_before_an_error() {
        for (input, expected) in [
            ("YWJjZGVm!!!!", "abcdef"),
            ("YWJjZGVmY", "abcdef"),
            ("YWJjZGVm Z2g= x", "abcdefgh"),
        ] {
            let mut reader = PipeReader::from_bytes(
                input.as_bytes().to_vec(),
                None,
                crate::interp::telemetry::stage_read,
            );
            let mut parts = Vec::new();
            let result = super::stream(
                &["-d".into()],
                &mut reader,
                &mut Budget::start(Limits::default()),
                |part| {
                    parts.push(part.to_vec());
                    Ok(true)
                },
            );
            assert!(matches!(
                result,
                Err(super::CommandFailure::Status {
                    status: dekopon_process::ExitCode::FAILURE,
                    ..
                })
            ));
            assert_eq!(parts, [expected.as_bytes()]);
        }
    }

    #[test]
    fn a_dash_operand_reads_standard_input() {
        assert_eq!(transformed(&["-"], b"x"), b"eA==\n");
        assert_eq!(transformed(&[], b""), b"");
        assert_eq!(transformed(&["hi"], b"x"), b"aGk=\n");
    }
}
