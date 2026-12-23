use dekopon_core::AgentId;
use thiserror::Error;

use crate::{
    budget::Refusal,
    meter::{Tokens, UnixMillis},
    metering::Metering,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RowId(pub i64);

#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
#[error("the call's budget row could not be saved, so the call was not sent")]
pub struct Unsaved;

#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum NotAdmitted {
    #[error("{0}")]
    OverBudget(Refusal),
    #[error(transparent)]
    Unsaved(Unsaved),
}

#[derive(Clone, Copy)]
pub struct AdmittedCall<'a> {
    pub agent: &'a AgentId,
    pub model: &'a str,
    pub at: UnixMillis,
    pub estimate: Tokens,
    pub metering: &'a Metering,
}

pub type SaveAdmitted = Box<dyn Fn(AdmittedCall<'_>) -> Result<RowId, Unsaved> + Send + Sync>;
pub type SaveSettled = Box<dyn Fn(RowId, UnixMillis, Tokens) + Send + Sync>;

pub struct Ledger {
    pub admitted: SaveAdmitted,
    pub settled: SaveSettled,
}
