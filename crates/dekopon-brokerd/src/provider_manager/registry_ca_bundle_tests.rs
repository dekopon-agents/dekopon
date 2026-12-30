use super::*;

#[tokio::test]
async fn private_ca_registry_requires_the_bundle() {
    use crate::test_tls::{TestTls, TokenApi, response};
    let tls = TestTls::new();
    let path = "/v2/example/provider/manifests/1.0.0";
    let refused = TokenApi::serving(&tls, vec![response("200 OK", "{}")]);
    let client = RegistryClient::new(Vec::new(), None).expect("client");
    assert!(
        client
            .send_request(
                Method::GET,
                Url::parse(&format!("{}{path}", refused.endpoint)).expect("URL"),
                None,
                RegistryOperation::Manifest,
                REGISTRY_OPERATION_TIMEOUT,
            )
            .await
            .is_err()
    );
    assert!(
        refused
            .requests
            .recv_timeout(Duration::from_secs(5))
            .is_err()
    );

    let reached = TokenApi::serving(&tls, vec![response("200 OK", "{}")]);
    let directory = tempfile::tempdir().expect("CA directory");
    let file = directory.path().join("ca.pem");
    fs::write(&file, &tls.ca_pem).expect("write CA");
    let bundle = load_registry_ca_bundle(Some(file.as_os_str()), socket::current_uid())
        .await
        .expect("bundle");
    let client = RegistryClient::new(Vec::new(), bundle).expect("client");
    client
        .send_request(
            Method::GET,
            Url::parse(&format!("{}{path}", reached.endpoint)).expect("URL"),
            None,
            RegistryOperation::Manifest,
            REGISTRY_OPERATION_TIMEOUT,
        )
        .await
        .expect("trusted registry");
    let requests: Vec<_> = reached.requests.iter().collect();
    assert_eq!(requests.len(), 1);
    assert!(requests[0].starts_with(format!("GET {path} HTTP/1.1\r\n").as_bytes()));
}

async fn registry_ca_bundle_refusal(path: &Path) -> RegistryCaBundleCause {
    match load_registry_ca_bundle(Some(path.as_os_str()), socket::current_uid()).await {
        Err(ProviderManagerError::RegistryCaBundle {
            path: actual,
            cause,
        }) => {
            assert_eq!(actual, path);
            cause
        }
        other => panic!("expected typed refusal, got {other:?}"),
    }
}

#[tokio::test]
async fn unusable_registry_ca_bundles_are_typed_refusals() {
    let root = tempfile::tempdir().expect("fixtures");
    let path = |name: &str, contents: &[u8]| {
        let path = root.path().join(name);
        fs::write(&path, contents).expect("fixture");
        path
    };
    assert!(matches!(
        registry_ca_bundle_refusal(&path("empty", b"")).await,
        RegistryCaBundleCause::NoPemCertificate
    ));
    assert!(matches!(
        registry_ca_bundle_refusal(&path("text", b"not PEM")).await,
        RegistryCaBundleCause::NoPemCertificate
    ));
    assert!(matches!(
        registry_ca_bundle_refusal(&path("large", &[0; 65_537])).await,
        RegistryCaBundleCause::File(file) if matches!(
            *file,
            ProviderManagerError::Configuration { reason: STATE_TOO_LARGE, .. }
        )
    ));
    assert!(matches!(
        registry_ca_bundle_refusal(&root.path().join("missing")).await,
        RegistryCaBundleCause::File(file) if matches!(
            *file,
            ProviderManagerError::Io { ref source, .. }
                if source.kind() == io::ErrorKind::NotFound
        )
    ));
}

#[tokio::test]
async fn a_registry_ca_bundle_another_user_can_replace_is_refused() {
    use std::os::unix::fs::symlink;
    let tls = crate::test_tls::TestTls::new();
    let root = tempfile::tempdir().expect("fixtures");
    let writable = root.path().join("world-writable.pem");
    fs::write(&writable, &tls.ca_pem).expect("bundle");
    fs::set_permissions(&writable, fs::Permissions::from_mode(0o666)).expect("mode");
    assert!(matches!(
        registry_ca_bundle_refusal(&writable).await,
        RegistryCaBundleCause::File(file) if matches!(
            *file,
            ProviderManagerError::FileSecurity { source: Some(ref hygiene), .. }
                if matches!(
                    hygiene.downcast_ref::<FileHygieneError>(),
                    Some(FileHygieneError::InsecureMode { .. })
                )
        )
    ));

    let target = root.path().join("target.pem");
    fs::write(&target, &tls.ca_pem).expect("bundle");
    let linked = root.path().join("linked.pem");
    symlink(&target, &linked).expect("symlink");
    assert!(matches!(
        registry_ca_bundle_refusal(&linked).await,
        RegistryCaBundleCause::File(file) if matches!(
            *file,
            ProviderManagerError::FileSecurity { source: Some(ref hygiene), .. }
                if matches!(
                    hygiene.downcast_ref::<FileHygieneError>(),
                    Some(FileHygieneError::NotRegular { .. })
                )
        )
    ));
}

#[tokio::test]
async fn unset_or_empty_registry_ca_bundle_leaves_the_client_unchanged() {
    for value in [None, Some(std::ffi::OsStr::new(""))] {
        let bundle = load_registry_ca_bundle(value, socket::current_uid())
            .await
            .expect("no bundle");
        assert!(bundle.is_none());
        RegistryClient::new(Vec::new(), bundle).expect("default client");
    }
}
