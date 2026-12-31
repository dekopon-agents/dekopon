#![forbid(unsafe_code)]
#![cfg_attr(test, allow(clippy::unwrap_used))]
#![cfg_attr(
    test,
    allow(
        clippy::disallowed_methods,
        clippy::disallowed_types,
        reason = "tests spawn and abort freely; production sites carry their own expectation"
    )
)]

mod budget;
mod ledger;
mod meter;
mod metering;
mod usage;

#[cfg(test)]
mod tests;

pub use budget::{Budget, BudgetOwner, GuestRefusal, Refusal, Reservation, Retry, WaitingRefusal};
pub use ledger::{AdmittedCall, Ledger, NotAdmitted, RowId, SaveAdmitted, SaveSettled, Unsaved};
pub use meter::{Meter, MeterKind, MeterSpec, MeterStatus, Opening, Tokens, UnixMillis, Verdict};
pub use metering::{
    Admission, Call, Clock, DEFAULT_OUTPUT_RESERVE, Estimate, HistoryRow, IMAGE_TOKENS, InputHint,
    LimitChange, Metering, Openings, Outcome, REASONING_OUTPUT_RESERVE, ReloadFailed, Settlement,
    Sizes, Unadmitted, Via,
};
pub use usage::{Cost, ModelUsage};
