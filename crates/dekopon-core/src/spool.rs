use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SpoolInfo {
    pub id: String,
    pub bytes: u64,
    pub modified: std::time::SystemTime,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Receipt {
    pub bytes: u64,
    pub lines: u64,
    pub copy: CopyStatus,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum CopyStatus {
    Whole { id: String },
    Prefix { id: String, bytes: u64 },
    NotKept { reason: String },
}

impl Receipt {
    #[must_use]
    pub fn spool(&self) -> Option<(&str, u64)> {
        match &self.copy {
            CopyStatus::Whole { id } => Some((id, self.bytes)),
            CopyStatus::Prefix { id, bytes } => Some((id, *bytes)),
            CopyStatus::NotKept { .. } => None,
        }
    }
}

impl std::fmt::Display for Receipt {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "[incomplete: {} bytes, {} lines; ",
            grouped(self.bytes),
            grouped(self.lines)
        )?;
        let id = match &self.copy {
            CopyStatus::NotKept { reason } => {
                return write!(
                    f,
                    "not kept: {reason}; for a read, the missing part comes back by running it again through grep, head or tail]"
                );
            }
            CopyStatus::Whole { id } => {
                write!(f, "the whole output is in spool/{id}; read it")?;
                id
            }
            CopyStatus::Prefix { id, bytes } => {
                write!(
                    f,
                    "the first {} bytes are in spool/{id}; read them",
                    grouped(*bytes)
                )?;
                id
            }
        };
        write!(
            f,
            " with fs cat spool/{id} --lines A:B or rg -n PATTERN spool/{id}]"
        )
    }
}

fn grouped(value: u64) -> String {
    let digits = value.to_string();
    let mut grouped = String::with_capacity(digits.len() + digits.len() / 3);
    for (index, digit) in digits.chars().enumerate() {
        if index > 0 && (digits.len() - index).is_multiple_of(3) {
            grouped.push(',');
        }
        grouped.push(digit);
    }
    grouped
}
