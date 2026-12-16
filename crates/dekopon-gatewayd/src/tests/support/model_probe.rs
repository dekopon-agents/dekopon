use crate::tests::*;

pub(crate) const PROBE_KEY_VARIABLE: &str = "DEKOPON_GATEWAYD_PROBE_TEST_KEY";

pub(crate) const PROBE_KEY: &str = "sk-or-probe-test-4F1B02";

pub(crate) fn probe_environment(variable: &str) -> Option<OsString> {
    (variable == PROBE_KEY_VARIABLE).then(|| PROBE_KEY.into())
}

pub(crate) struct FakeVendor {
    pub(crate) endpoint: String,
    pub(crate) asked: Arc<Mutex<Vec<String>>>,
    pub(crate) requests: Arc<Mutex<Vec<Value>>>,
}

pub(crate) async fn probed(
    directory: &Path,
    scope: &crate::ProbeScope,
    vendor: &FakeVendor,
) -> crate::CheckReport {
    let vendor = crate::probe::Vendor {
        openrouter_endpoint: Some(vendor.endpoint.clone()),
        environment: probe_environment,
    };
    crate::load_candidate(
        directory,
        None,
        config::LoadMode::Check,
        Some((scope, &vendor)),
    )
    .await
    .1
}
