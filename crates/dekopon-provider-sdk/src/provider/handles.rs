use std::marker::PhantomData;

use serde::de::DeserializeOwned;

use super::{Capability, ImportSet, Needs, Provider, SdkFailure, WorkPhase, sealed};

pub struct Http(PhantomData<()>);

impl Http {
    pub fn send(
        &self,
        request: crate::http::Request,
    ) -> Result<crate::http::Response, crate::http::HttpError> {
        #[cfg(target_arch = "wasm32")]
        {
            crate::http::send(request)
        }
        #[cfg(not(target_arch = "wasm32"))]
        {
            super::port::send(request)
        }
    }

    pub fn stream(
        &self,
        request: crate::http::StreamedRequest<'_>,
    ) -> Result<crate::http::StreamedResponse, crate::http::HttpError> {
        #[cfg(target_arch = "wasm32")]
        {
            crate::http::stream(request)
        }
        #[cfg(not(target_arch = "wasm32"))]
        {
            super::port::stream(request)
        }
    }
}

impl sealed::Needs for Http {
    fn grant() -> Result<Self, SdkFailure> {
        Ok(Self(PhantomData))
    }
}
impl Needs for Http {
    const IMPORTS: ImportSet = ImportSet::HTTP.union(ImportSet::ASSETS);
}

pub struct Clock(PhantomData<()>);

impl Clock {
    #[must_use]
    pub fn now_unix_millis(&self) -> u64 {
        #[cfg(target_arch = "wasm32")]
        {
            crate::clock::now_unix_millis()
        }
        #[cfg(not(target_arch = "wasm32"))]
        {
            super::port::now_unix_millis()
        }
    }
}
impl sealed::Needs for Clock {
    fn grant() -> Result<Self, SdkFailure> {
        #[cfg(not(target_arch = "wasm32"))]
        super::port::require()?;
        Ok(Self(PhantomData))
    }
}
impl Needs for Clock {
    const IMPORTS: ImportSet = ImportSet::CLOCK;
}

pub struct Monotonic(PhantomData<()>);

impl Monotonic {
    #[must_use]
    pub fn now_nanos(&self) -> u64 {
        #[cfg(target_arch = "wasm32")]
        {
            crate::clock::now_nanos()
        }
        #[cfg(not(target_arch = "wasm32"))]
        {
            super::port::now_nanos()
        }
    }
}
impl sealed::Needs for Monotonic {
    fn grant() -> Result<Self, SdkFailure> {
        #[cfg(not(target_arch = "wasm32"))]
        super::port::require()?;
        Ok(Self(PhantomData))
    }
}
impl Needs for Monotonic {
    const IMPORTS: ImportSet = ImportSet::MONOTONIC;
}

pub struct Random(PhantomData<()>);

impl Random {
    pub fn fill(&self, out: &mut [u8]) {
        #[cfg(target_arch = "wasm32")]
        {
            crate::random::fill_chunks(out, crate::random::read)
        }
        #[cfg(not(target_arch = "wasm32"))]
        {
            crate::random::fill_chunks(out, super::port::fill_random)
        }
    }
}
impl sealed::Needs for Random {
    fn grant() -> Result<Self, SdkFailure> {
        #[cfg(not(target_arch = "wasm32"))]
        super::port::require()?;
        Ok(Self(PhantomData))
    }
}
impl Needs for Random {
    const IMPORTS: ImportSet = ImportSet::RANDOM;
}

pub struct Spawn(PhantomData<()>);

impl Spawn {
    pub fn run(
        &self,
        script: &str,
        stdin: crate::spawn::ChildStdin,
    ) -> Result<crate::spawn::Child, crate::spawn::SpawnError> {
        #[cfg(target_arch = "wasm32")]
        {
            crate::spawn::run(script, stdin)
        }
        #[cfg(not(target_arch = "wasm32"))]
        {
            use super::port::NativeChildStdin;
            use crate::spawn::{Child, ChildStdin, Live, SpawnError};
            let live = Live::claim().ok_or(SpawnError::Busy)?;
            let stdin = match stdin {
                ChildStdin::None => NativeChildStdin::None,
                ChildStdin::Inherit => super::stdio::take_native_stdin()
                    .map_or(NativeChildStdin::None, NativeChildStdin::Inherit),
                ChildStdin::Reader(reader) => NativeChildStdin::Reader(reader.into_native()),
            };
            Ok(Child::native(super::port::spawn(script, stdin), live))
        }
    }
}
impl sealed::Needs for Spawn {
    fn grant() -> Result<Self, SdkFailure> {
        #[cfg(not(target_arch = "wasm32"))]
        super::port::require()?;
        Ok(Self(PhantomData))
    }
}
impl Needs for Spawn {
    const IMPORTS: ImportSet = ImportSet::SPAWN;
}

pub struct Stop(PhantomData<()>);

impl Stop {
    pub fn declare<C: Capability>(
        &self,
        phase: WorkPhase,
        cancel: &C::Input,
    ) -> Result<(), SdkFailure> {
        let capability = format!("{}.{}", <C::Provider as Provider>::ID, C::NAME);
        let input =
            serde_json::to_string(cancel).map_err(|_invalid| SdkFailure::SerializationFailed)?;
        #[cfg(target_arch = "wasm32")]
        crate::stop::declare(phase, &capability, &input);
        #[cfg(not(target_arch = "wasm32"))]
        super::port::declare_work(phase, &capability, &input);
        Ok(())
    }
}
impl sealed::Needs for Stop {
    fn grant() -> Result<Self, SdkFailure> {
        #[cfg(not(target_arch = "wasm32"))]
        super::port::require()?;
        Ok(Self(PhantomData))
    }
}
impl Needs for Stop {
    const IMPORTS: ImportSet = ImportSet::STOP;
}

pub struct Settings<T> {
    value: T,
}

impl<T> Settings<T> {
    pub fn into_inner(self) -> T {
        self.value
    }
}
impl<T: DeserializeOwned> sealed::Needs for Settings<T> {
    fn grant() -> Result<Self, SdkFailure> {
        #[cfg(not(target_arch = "wasm32"))]
        super::port::require()?;
        #[cfg(target_arch = "wasm32")]
        let json = settings_bindings::dekopon::settings::config::get();
        #[cfg(not(target_arch = "wasm32"))]
        let json = super::port::settings();
        parse_settings(json).map(|value| Self { value })
    }
}
impl<T: DeserializeOwned> Needs for Settings<T> {
    const IMPORTS: ImportSet = ImportSet::SETTINGS;
}

fn parse_settings<T: DeserializeOwned>(json: Option<String>) -> Result<T, SdkFailure> {
    serde_json::from_str(json.as_deref().unwrap_or("{}"))
        .map_err(|_invalid_json| SdkFailure::InvalidSettings)
}

#[cfg(test)]
mod tests {
    use super::{Clock, DurableFiles, Http, ImportSet, Needs, Settings, Storage, parse_settings};
    use crate::provider::SdkFailure;
    use crate::provider::endpoint::Base;
    use serde::Deserialize;

    #[cfg(not(target_arch = "wasm32"))]
    #[test]
    fn native_handles_require_a_port_before_dispatch() {
        use super::{Monotonic, Random, Spawn, Stop, sealed::Needs as _};
        let missing = Some(SdkFailure::NativePortRequired);
        assert_eq!(Clock::grant().err(), missing);
        assert_eq!(Monotonic::grant().err(), missing);
        assert_eq!(Random::grant().err(), missing);
        assert_eq!(Settings::<String>::grant().err(), missing);
        assert_eq!(Spawn::grant().err(), missing);
        assert_eq!(Stop::grant().err(), missing);
    }

    #[test]
    fn needs_union_deduplicates_interfaces_and_pure_needs_import_nothing() {
        assert_eq!(<() as Needs>::IMPORTS, ImportSet::EMPTY);
        let imports = <(Http, Clock, Storage<DurableFiles>, Http) as Needs>::IMPORTS;
        assert!(imports.contains(ImportSet::HTTP));
        assert!(imports.contains(ImportSet::ASSETS));
        assert!(imports.contains(ImportSet::CLOCK));
        assert!(imports.contains(ImportSet::DURABLE_FILES));
        assert!(!imports.contains(ImportSet::SETTINGS));
        assert_eq!(<(Settings<String>,) as Needs>::IMPORTS, ImportSet::SETTINGS);
    }

    #[test]
    fn invalid_settings_never_expose_json_in_sdk_failure() {
        assert_eq!(
            parse_settings::<u64>(None),
            Err(SdkFailure::InvalidSettings)
        );
        assert_eq!(
            parse_settings::<u64>(Some("secret".into())),
            Err(SdkFailure::InvalidSettings)
        );
        assert_eq!(parse_settings::<u64>(Some("42".into())), Ok(42));
    }

    #[test]
    fn absent_settings_parse_as_an_empty_object() {
        #[derive(Debug, Deserialize, PartialEq)]
        #[serde(rename_all = "camelCase", deny_unknown_fields)]
        struct Endpoint {
            base_url: Option<Base>,
        }
        #[derive(Debug, Deserialize)]
        #[serde(rename_all = "camelCase", deny_unknown_fields)]
        struct Required {
            #[expect(dead_code, reason = "only its presence is parsed")]
            base_url: Base,
        }
        assert_eq!(
            parse_settings::<Endpoint>(None),
            Ok(Endpoint { base_url: None })
        );
        assert!(matches!(
            parse_settings::<Required>(None),
            Err(SdkFailure::InvalidSettings)
        ));
        assert_eq!(
            parse_settings::<Endpoint>(Some(r#"{"baseUrl":"http://127.0.0.1:8787/x/"}"#.into())),
            Ok(Endpoint {
                base_url: Base::parse("http://127.0.0.1:8787/x").ok()
            })
        );
        assert!(matches!(
            parse_settings::<Endpoint>(Some(r#"{"baseUrl":"https://api.example.com?x"}"#.into())),
            Err(SdkFailure::InvalidSettings)
        ));
    }
}

#[cfg(target_arch = "wasm32")]
mod settings_bindings {
    wit_bindgen::generate!({ path: "wit", world: "settings-client", generate_all });
}

pub struct DurableFiles;
pub struct Workspace;

mod storage_kind {
    use super::ImportSet;
    pub trait Kind: Sized {
        const IMPORTS: ImportSet;
        #[cfg(not(target_arch = "wasm32"))]
        fn native() -> bool {
            false
        }
    }
    impl Kind for super::DurableFiles {
        const IMPORTS: ImportSet = ImportSet::DURABLE_FILES;
    }
    impl Kind for super::Workspace {
        const IMPORTS: ImportSet = ImportSet::WORKSPACE;
        #[cfg(not(target_arch = "wasm32"))]
        fn native() -> bool {
            super::super::native_workspace::granted()
        }
    }
}

pub struct Storage<K: storage_kind::Kind>(PhantomData<K>);
impl<K: storage_kind::Kind> sealed::Needs for Storage<K> {
    fn grant() -> Result<Self, SdkFailure> {
        #[cfg(target_arch = "wasm32")]
        {
            Ok(Self(PhantomData))
        }
        #[cfg(not(target_arch = "wasm32"))]
        {
            if K::native() {
                Ok(Self(PhantomData))
            } else {
                Err(SdkFailure::ComponentHarnessRequired)
            }
        }
    }
}
impl<K: storage_kind::Kind + 'static> Needs for Storage<K> {
    const IMPORTS: ImportSet = K::IMPORTS;
}

impl Storage<Workspace> {
    pub fn open(
        &self,
        path: &str,
    ) -> Result<crate::storage::workspace::File, crate::storage::workspace::StorageError> {
        crate::storage::workspace::open(path)
    }
    pub fn stage(
        &self,
        path: &str,
        start: crate::storage::workspace::StageFrom,
    ) -> Result<crate::storage::workspace::StagedFile, crate::storage::workspace::StorageError>
    {
        crate::storage::workspace::stage(path, start)
    }
    pub fn queue(
        &self,
        ops: &[crate::storage::workspace::Op],
    ) -> Result<(), crate::storage::workspace::StorageError> {
        crate::storage::workspace::queue(ops)
    }
    pub fn queue_batched(
        &self,
        ops: &[crate::storage::workspace::Op],
    ) -> Result<(), crate::storage::workspace::StorageError> {
        crate::storage::workspace::queue_batched(ops)
    }
    pub fn queue_directory(
        &self,
        path: &str,
    ) -> Result<(), crate::storage::workspace::StorageError> {
        crate::storage::workspace::queue_directory(path)
    }
    pub fn stat(
        &self,
        path: &str,
    ) -> Result<Option<crate::storage::workspace::EntryStat>, crate::storage::workspace::StorageError>
    {
        crate::storage::workspace::stat(path)
    }
    pub fn list(
        &self,
        dir: &str,
        cursor: Option<&str>,
        max_entries: u32,
    ) -> Result<crate::storage::workspace::Listing, crate::storage::workspace::StorageError> {
        crate::storage::workspace::list(dir, cursor, max_entries)
    }
    pub fn create_directory(
        &self,
        path: &str,
    ) -> Result<(), crate::storage::workspace::StorageError> {
        crate::storage::workspace::create_directory(path)
    }
    pub fn remove(&self, path: &str) -> Result<(), crate::storage::workspace::StorageError> {
        crate::storage::workspace::remove(path)
    }
    pub fn rename(
        &self,
        from: &str,
        to: &str,
    ) -> Result<(), crate::storage::workspace::StorageError> {
        crate::storage::workspace::rename(from, to)
    }
    pub fn usage(&self) -> crate::storage::workspace::PoolUsage {
        crate::storage::workspace::usage()
    }
}

impl Storage<DurableFiles> {
    pub fn open(
        &self,
        name: &str,
        options: crate::storage::durable_files::OpenOptions,
    ) -> Result<crate::storage::durable_files::File, crate::storage::durable_files::StorageError>
    {
        crate::storage::durable_files::open(name, options)
    }
    pub fn stat(
        &self,
        name: &str,
    ) -> Result<
        Option<crate::storage::durable_files::FileStat>,
        crate::storage::durable_files::StorageError,
    > {
        crate::storage::durable_files::stat(name)
    }
    pub fn remove(
        &self,
        name: &str,
        mode: crate::storage::durable_files::Durability,
    ) -> Result<(), crate::storage::durable_files::StorageError> {
        crate::storage::durable_files::remove(name, mode)
    }
    pub fn rename_atomic(
        &self,
        from: &str,
        to: &str,
        replace: bool,
        mode: crate::storage::durable_files::Durability,
    ) -> Result<(), crate::storage::durable_files::StorageError> {
        crate::storage::durable_files::rename_atomic(from, to, replace, mode)
    }
    pub fn random_bytes(
        &self,
        length: u32,
    ) -> Result<Vec<u8>, crate::storage::durable_files::StorageError> {
        crate::storage::durable_files::random_bytes(length)
    }
    pub fn monotonic_time_ns(&self) -> Result<u64, crate::storage::durable_files::StorageError> {
        crate::storage::durable_files::monotonic_time_ns()
    }
    pub fn wall_time_ms(&self) -> Result<u64, crate::storage::durable_files::StorageError> {
        crate::storage::durable_files::wall_time_ms()
    }
}

pub struct Assets(PhantomData<()>);
impl Assets {
    pub fn open(&self, reference: &str) -> Result<crate::asset::Handle, crate::asset::AssetError> {
        crate::asset::open(reference)
    }
    pub fn allocate(
        &self,
        content_type: &str,
        encoding: crate::asset::Encoding,
    ) -> Result<crate::asset::Writer, crate::asset::AssetError> {
        crate::asset::allocate(content_type, encoding)
    }
    pub fn attach(
        &self,
        writer: crate::asset::Writer,
    ) -> Result<crate::asset::Handle, crate::asset::AssetError> {
        crate::asset::attach(writer)
    }
    #[must_use]
    pub fn list(&self) -> Vec<crate::asset::Info> {
        crate::asset::list()
    }
    pub fn remove(&self, handle: &crate::asset::Handle) -> Result<(), crate::asset::AssetError> {
        crate::asset::remove(handle)
    }
    pub fn send(&self, handle: &crate::asset::Handle) -> Result<(), crate::asset::AssetError> {
        crate::asset::send(handle)
    }
}
impl sealed::Needs for Assets {
    fn grant() -> Result<Self, SdkFailure> {
        #[cfg(target_arch = "wasm32")]
        {
            Ok(Self(PhantomData))
        }
        #[cfg(not(target_arch = "wasm32"))]
        {
            Err(SdkFailure::ComponentHarnessRequired)
        }
    }
}
impl Needs for Assets {
    const IMPORTS: ImportSet = ImportSet::ASSETS;
}
