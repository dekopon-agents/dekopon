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
        let (id, whole) = match &self.copy {
            CopyStatus::NotKept { reason } => {
                return write!(
                    f,
                    "not kept: {reason}; for a read, the missing part comes back by running it again through grep, head or tail]"
                );
            }
            CopyStatus::Whole { id } => {
                write!(f, "the whole output is in spool/{id}; read it")?;
                (id, true)
            }
            CopyStatus::Prefix { id, bytes } => {
                write!(
                    f,
                    "the first {} bytes are in spool/{id}; read them",
                    grouped(*bytes)
                )?;
                (id, false)
            }
        };
        if self.lines == 1 {
            write!(f, " with cut -c 1-200 spool/{id}")?;
            if whole {
                write!(f, " or, for JSON, jq '.status' spool/{id}")?;
            }
            f.write_str("]")
        } else {
            write!(
                f,
                " with fs cat spool/{id} --lines A:B or rg -n PATTERN spool/{id}]"
            )
        }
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

#[test]
fn a_one_line_prefix_reports_both_sizes_and_only_suggests_a_character_range() {
    let receipt = Receipt {
        bytes: 131_000,
        lines: 1,
        copy: CopyStatus::Prefix {
            id: "sample".into(),
            bytes: 65_536,
        },
    };
    assert_eq!(
        receipt.to_string(),
        "[incomplete: 131,000 bytes, 1 lines; the first 65,536 bytes are in spool/sample; read them with cut -c 1-200 spool/sample]"
    );
}
