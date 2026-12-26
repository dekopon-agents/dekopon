use std::time::Instant;

use serde::{Deserialize, Serialize};

use super::CommandFailure;

// A variable whose value is made at each read, until the script sets it.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
pub(super) enum Live {
    Random,
    Seconds(#[serde(with = "elapsed")] Instant),
}

impl Live {
    pub(super) fn read(self) -> Result<String, CommandFailure> {
        match self {
            Self::Random => random(getrandom::fill),
            Self::Seconds(started) => Ok(started.elapsed().as_secs().to_string()),
        }
    }
}

fn random(
    fill: impl FnOnce(&mut [u8]) -> Result<(), getrandom::Error>,
) -> Result<String, CommandFailure> {
    let mut bytes = [0; 2];
    fill(&mut bytes).map_err(|error| {
        CommandFailure::failed(format!(
            "dekopon-shell: RANDOM: the system gave no random number: {error}"
        ))
    })?;
    Ok((u16::from_ne_bytes(bytes) & 0x7fff).to_string())
}

// An `Instant` means nothing in a job's own process, so the time passed so far crosses instead.
mod elapsed {
    use std::time::{Duration, Instant};

    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub(super) fn serialize<S: Serializer>(
        started: &Instant,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        started.elapsed().serialize(serializer)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Instant, D::Error> {
        let passed = Duration::deserialize(deserializer)?;
        let now = Instant::now();
        Ok(now.checked_sub(passed).unwrap_or(now))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_system_without_randomness_fails_the_command_and_says_why() {
        let failure = random(|_| Err(getrandom::Error::UNEXPECTED)).unwrap_err();
        let CommandFailure::Status { message, status } = failure else {
            panic!("{failure:?}");
        };
        assert_eq!(status, dekopon_process::ExitCode::FAILURE);
        assert_eq!(
            message,
            format!(
                "dekopon-shell: RANDOM: the system gave no random number: {}",
                getrandom::Error::UNEXPECTED
            )
        );
    }
}
