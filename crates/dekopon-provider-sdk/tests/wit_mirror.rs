use dekopon_provider_sdk::ASSET_WIT;

#[test]
fn vendored_asset_contract_matches_the_canonical_package() {
    assert_eq!(ASSET_WIT, include_str!("../../../wit/asset/asset.wit"));
}

#[test]
fn asset_dependency_mirrors_match_the_canonical_package() {
    for mirror in [
        include_str!("../../../wit/http/deps/asset.wit"),
        include_str!("../../dekopon-broker-host/wit/deps/asset.wit"),
        include_str!("../wit/deps/asset.wit"),
        include_str!("../../../examples/providers/http-probe/wit/deps/asset.wit"),
    ] {
        assert_eq!(ASSET_WIT, mirror);
    }
}

#[test]
fn stdio_dependency_mirrors_match_the_canonical_package() {
    let canonical = include_str!("../../../wit/stdio/stdio.wit");
    for mirror in [
        include_str!("../../../wit/spawn/deps/stdio.wit"),
        include_str!("../wit/deps/stdio.wit"),
        include_str!("../../dekopon-broker-host/wit/deps/stdio.wit"),
        include_str!("../../../examples/providers/cli-probe/wit/deps/stdio.wit"),
        include_str!("../../../examples/providers/clock-probe/wit/deps/stdio.wit"),
        include_str!("../../../examples/providers/clock-raw-probe/wit/deps/stdio.wit"),
        include_str!("../../../examples/providers/http-probe/wit/deps/stdio.wit"),
        include_str!("../../../examples/providers/http-raw-probe/wit/deps/stdio.wit"),
        include_str!("../../../examples/providers/memory-reservation-probe/wit/deps/stdio.wit"),
        include_str!("../../../examples/providers/storage-probe/wit/deps/stdio.wit"),
    ] {
        assert_eq!(canonical, mirror);
    }
}

#[test]
fn sdk_import_packages_match_broker_host_byte_for_byte() {
    for (sdk, broker) in [
        (
            include_str!("../wit/deps/http.wit"),
            include_str!("../../dekopon-broker-host/wit/deps/http.wit"),
        ),
        (
            include_str!("../wit/deps/clock.wit"),
            include_str!("../../dekopon-broker-host/wit/deps/clock.wit"),
        ),
        (
            include_str!("../wit/deps/settings.wit"),
            include_str!("../../dekopon-broker-host/wit/deps/settings.wit"),
        ),
        (
            include_str!("../wit/deps/storage.wit"),
            include_str!("../../dekopon-broker-host/wit/deps/storage.wit"),
        ),
        (
            include_str!("../wit/deps/stop.wit"),
            include_str!("../../dekopon-broker-host/wit/deps/stop.wit"),
        ),
    ] {
        assert_eq!(sdk, broker);
    }
}

#[test]
fn spawn_dependency_mirrors_match_the_canonical_package() {
    let canonical = include_str!("../../../wit/spawn/spawn.wit");
    for mirror in [
        include_str!("../wit/deps/spawn.wit"),
        include_str!("../../dekopon-broker-host/wit/deps/spawn.wit"),
    ] {
        assert_eq!(canonical, mirror);
    }
}

#[test]
fn signed_download_mirrors_match_the_new_published_contract() {
    let canonical = include_str!("../../../wit/signed-download/signed-download.wit");
    assert_eq!(canonical, include_str!("../wit/deps/signed-download.wit"));
    assert_eq!(
        canonical,
        include_str!("../../dekopon-broker-host/wit/deps/signed-download.wit")
    );
}
