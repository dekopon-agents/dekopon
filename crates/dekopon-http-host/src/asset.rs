use dekopon_concurrency::{Permit, Refuse, Semaphore, offload, wait};
use std::{
    fs::File,
    io::{self, Write as _},
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tempfile::TempPath;
use thiserror::Error;

#[derive(Clone, Debug, Error)]
pub enum AssetIoError {
    #[error("broker asset byte budget is exhausted")]
    OverBudget,
    #[error(
        "asset limit reached: {maximum} live files are open in this call (maxLiveSpoolsPerInvocation); produce fewer outputs at once"
    )]
    TooManySpools { maximum: usize },
    #[error("broker asset I/O failed ({kind:?})")]
    Io { kind: io::ErrorKind },
    #[error("broker asset worker failed")]
    Worker,
}

impl From<io::Error> for AssetIoError {
    fn from(error: io::Error) -> Self {
        if error.kind() == io::ErrorKind::StorageFull {
            Self::OverBudget
        } else {
            Self::Io { kind: error.kind() }
        }
    }
}

const DEFAULT_MAX_LIVE_SPOOLS: usize = 32;

fn spool_slots(maximum: usize) -> Arc<Semaphore<Refuse>> {
    Arc::new(Semaphore::refusing(
        "asset.spool_slots",
        maximum.min(Semaphore::MAX_PERMITS),
    ))
}

#[derive(Debug, Default)]
struct Jobs {
    active: AtomicUsize,
    idle: tokio::sync::Notify,
}

struct Pending(Arc<Jobs>);
impl Drop for Pending {
    fn drop(&mut self) {
        if self.0.active.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.0.idle.notify_waiters();
        }
    }
}

// A cancelled waiter's result must release files and budget before notifying the drain.
pub(crate) struct Completed<T> {
    pub(crate) value: T,
    _pending: Pending,
}

#[derive(Clone, Debug, Default)]
pub struct AssetJobs(Arc<Jobs>);

#[derive(Debug, Error)]
#[error("asset jobs did not finish before the deadline")]
pub struct DrainTimeout;

impl AssetJobs {
    pub(crate) fn spawn<T: Send + 'static>(
        &self,
        work: impl FnOnce() -> T + Send + 'static,
    ) -> dekopon_concurrency::Offload<Completed<T>> {
        self.0.active.fetch_add(1, Ordering::AcqRel);
        let pending = Pending(Arc::clone(&self.0));
        let span = tracing::Span::current();
        offload(move || Completed {
            value: span.in_scope(work),
            _pending: pending,
        })
    }
    pub async fn run<T: Send + 'static>(
        &self,
        work: impl FnOnce() -> Result<T, AssetIoError> + Send + 'static,
    ) -> Result<T, AssetIoError> {
        self.spawn(work)
            .await
            .map_err(|failure| {
                dekopon_core::error_event!(
                    event: "http_asset_worker_failed",
                    class: dekopon_core::TaskOutcome::from(failure).category()
                );
                AssetIoError::Worker
            })?
            .value
    }

    pub async fn drain(&self, remaining: Duration) -> Result<(), DrainTimeout> {
        if self.0.active.load(Ordering::Acquire) == 0 {
            return Ok(());
        }
        if remaining.is_zero() {
            return Err(DrainTimeout);
        }
        let started = tokio::time::Instant::now();
        match tokio::time::timeout(remaining, wait("asset.jobs", self.wait_for_idle())).await {
            Ok(()) if started.elapsed() < remaining => Ok(()),
            Ok(()) | Err(_) => Err(DrainTimeout),
        }
    }

    async fn wait_for_idle(&self) {
        loop {
            let idle = self.0.idle.notified();
            tokio::pin!(idle);
            idle.as_mut().enable();
            if self.0.active.load(Ordering::Acquire) == 0 {
                return;
            }
            idle.await;
        }
    }
}

#[derive(Clone, Debug)]
pub struct AssetDirectory {
    root: PathBuf,
    budget: Arc<Semaphore<Refuse>>,
    jobs: AssetJobs,
    slots: Arc<Semaphore<Refuse>>,
}

impl AssetDirectory {
    pub const fn default_max_live_spools() -> usize {
        DEFAULT_MAX_LIVE_SPOOLS
    }

    pub fn max_live_spools_per_invocation(&self) -> usize {
        self.slots.capacity()
    }

    pub fn new(root: PathBuf, maximum: u64) -> Self {
        let budget = usize::try_from(maximum).map_or(Semaphore::MAX_PERMITS, |maximum| {
            maximum.min(Semaphore::MAX_PERMITS)
        });
        Self {
            root,
            jobs: AssetJobs::default(),
            budget: Arc::new(Semaphore::refusing("asset.spool_bytes", budget)),
            slots: spool_slots(DEFAULT_MAX_LIVE_SPOOLS),
        }
    }

    pub fn with_max_live_spools(mut self, maximum: usize) -> Self {
        self.slots = spool_slots(maximum);
        self
    }

    pub fn invocation(&self, jobs: AssetJobs) -> Self {
        Self {
            root: self.root.clone(),
            budget: Arc::clone(&self.budget),
            jobs,
            slots: spool_slots(self.slots.capacity()),
        }
    }

    pub async fn drain(&self, remaining: Duration) -> Result<(), DrainTimeout> {
        self.jobs.drain(remaining).await
    }

    pub async fn allocate(&self) -> Result<Spool, AssetIoError> {
        let slot = self
            .slots
            .try_acquire()
            .map_err(|_full| AssetIoError::TooManySpools {
                maximum: self.slots.capacity(),
            })?;
        let root = self.root.clone();
        let budget = Arc::clone(&self.budget);
        let jobs = self.jobs.clone();
        self.jobs
            .run(move || {
                let (file, path) = tempfile::NamedTempFile::new_in(root)?.into_parts();
                Ok(Spool {
                    sink: Sink::File { fd: file, path },
                    reservation: Reservation {
                        budget,
                        bytes: 0,
                        permit: None,
                        #[cfg(test)]
                        release_probe: None,
                    },
                    jobs,
                    slot,
                })
            })
            .await
    }
}

#[derive(Debug)]
struct Reservation {
    budget: Arc<Semaphore<Refuse>>,
    bytes: u64,
    permit: Option<Permit>,
    #[cfg(test)]
    release_probe: Option<tests::ReleaseProbe>,
}

impl Reservation {
    fn grow(&mut self, bytes: u64) -> Result<(), AssetIoError> {
        let units = u32::try_from(bytes).map_err(|_too_large| AssetIoError::OverBudget)?;
        let written = self
            .budget
            .try_acquire_many(units)
            .map_err(|_full| AssetIoError::OverBudget)?;
        match &mut self.permit {
            Some(permit) => permit.merge(written),
            none @ None => *none = Some(written),
        }
        self.bytes += bytes;
        Ok(())
    }
}

#[cfg(test)]
impl Drop for Reservation {
    fn drop(&mut self) {
        if let Some(probe) = &self.release_probe {
            probe.verify();
        }
    }
}

// Fields drop in declaration order: the file closes and unlinks before its reservation releases.
#[derive(Debug)]
pub struct Spool {
    sink: Sink,
    reservation: Reservation,
    jobs: AssetJobs,
    slot: Permit,
}

#[derive(Debug)]
enum Sink {
    File { fd: File, path: TempPath },
}

impl Spool {
    pub fn len(&self) -> u64 {
        self.reservation.bytes
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub async fn write(mut self, bytes: Vec<u8>) -> Result<Self, AssetIoError> {
        self.reservation.grow(bytes.len() as u64)?;
        let jobs = self.jobs.clone();
        jobs.run(move || {
            match &mut self.sink {
                Sink::File { fd, .. } => fd.write_all(&bytes)?,
            }
            Ok(self)
        })
        .await
    }

    pub async fn finish(self) -> Result<AssetFile, AssetIoError> {
        self.finish_with_usage(None).await.map(|(file, _)| file)
    }

    pub(crate) async fn finish_with_usage(
        self,
        format: Option<crate::UsageFormat>,
    ) -> Result<(AssetFile, Option<crate::HttpUsage>), AssetIoError> {
        let jobs = self.jobs.clone();
        jobs.run(move || {
            // A failed reopen must drop the intact sink before releasing its reservation.
            let file = match &self.sink {
                Sink::File { path, .. } => File::open(path)?,
            };
            let Self {
                sink: Sink::File { fd: writer, path },
                reservation,
                jobs,
                slot,
            } = self;
            drop(writer);
            // This preserves the same close-before-release ordering on the fallible unlink path as
            // well.
            let output = AssetFile {
                file,
                reservation,
                jobs,
            };
            path.close()?;
            drop(slot);
            let usage = format.and_then(|format| format.read_spool(output.file()));
            Ok((output, usage))
        })
        .await
    }
}

#[derive(Debug)]
pub struct AssetFile {
    file: File,
    reservation: Reservation,
    jobs: AssetJobs,
}

impl AssetFile {
    pub fn file(&self) -> &File {
        &self.file
    }
    pub fn len(&self) -> u64 {
        self.reservation.bytes
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[derive(Clone, Debug)]
pub struct AssetReader {
    owner: Arc<ReaderFile>,
    jobs: AssetJobs,
}
#[derive(Debug)]
enum ReaderFile {
    Input(File),
    Output(Arc<AssetFile>),
}
impl AssetReader {
    pub fn input(file: File, jobs: AssetJobs) -> Self {
        Self {
            owner: Arc::new(ReaderFile::Input(file)),
            jobs,
        }
    }
    pub fn output(file: Arc<AssetFile>) -> Self {
        Self {
            jobs: file.jobs.clone(),
            owner: Arc::new(ReaderFile::Output(file)),
        }
    }
    pub fn output_file(&self) -> Option<Arc<AssetFile>> {
        match self.owner.as_ref() {
            ReaderFile::Input(_) => None,
            ReaderFile::Output(file) => Some(Arc::clone(file)),
        }
    }
    pub(crate) fn file(&self) -> &File {
        match self.owner.as_ref() {
            ReaderFile::Input(file) => file,
            ReaderFile::Output(file) => file.file(),
        }
    }
    pub(crate) fn jobs(&self) -> &AssetJobs {
        &self.jobs
    }
    pub async fn read<T: Send + 'static>(
        &self,
        work: impl FnOnce(&File) -> Result<T, AssetIoError> + Send + 'static,
    ) -> Result<T, AssetIoError> {
        let reader = self.clone();
        self.jobs.run(move || work(reader.file())).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::FileExt as _;

    fn used(directory: &AssetDirectory) -> usize {
        directory.budget.capacity() - directory.budget.available_permits()
    }

    #[tokio::test(start_paused = true)]
    async fn idle_drain_is_ready_even_without_time_left() {
        let jobs = AssetJobs::default();
        tokio::select! {
            biased;
            result = jobs.drain(Duration::ZERO) => result.unwrap(),
            () = std::future::ready(()) => panic!("idle drain suspended"),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn drain_waits_for_the_last_job() {
        let jobs = AssetJobs::default();
        let (started, running) = tokio::sync::oneshot::channel();
        let (release, held) = tokio::sync::oneshot::channel();
        let last = jobs.spawn(move || {
            started.send(()).unwrap();
            held.blocking_recv().unwrap();
        });
        running.await.unwrap();
        let first = jobs.spawn(|| ()).await.unwrap();
        let drain = jobs.drain(Duration::from_secs(1));
        tokio::pin!(drain);
        tokio::select! {
            biased;
            _ = &mut drain => panic!("drain finished with two pending jobs"),
            () = std::future::ready(()) => drop(first),
        }
        tokio::select! {
            biased;
            _ = &mut drain => panic!("drain finished with a running job"),
            () = std::future::ready(()) => release.send(()).unwrap(),
        }
        drop(last.await.unwrap());
        drain.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn drain_times_out_at_its_deadline_with_a_job_still_held() {
        let jobs = AssetJobs::default();
        let held = jobs.spawn(|| ()).await.unwrap();
        let remaining = Duration::from_secs(1);
        let started = tokio::time::Instant::now();
        assert!(matches!(jobs.drain(remaining).await, Err(DrainTimeout)));
        assert_eq!(started.elapsed(), remaining);
        assert!(matches!(
            jobs.drain(Duration::ZERO).await,
            Err(DrainTimeout)
        ));
        drop(held);
        jobs.drain(Duration::ZERO).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_ready_notification_loses_to_an_elapsed_drain_deadline() {
        let jobs = AssetJobs::default();
        let held = jobs.spawn(|| ()).await.unwrap();
        let remaining = Duration::from_secs(1);
        let drain = jobs.drain(remaining);
        tokio::pin!(drain);
        tokio::select! {
            biased;
            _ = &mut drain => panic!("drain finished with a pending job"),
            () = std::future::ready(()) => {}
        }
        tokio::time::advance(remaining).await;
        drop(held);
        assert!(matches!(drain.await, Err(DrainTimeout)));
    }

    #[derive(Debug)]
    pub(super) struct ReleaseProbe {
        descriptor: PathBuf,
        identity: (u64, u64),
        path: PathBuf,
        observed: Arc<std::sync::atomic::AtomicBool>,
    }

    impl ReleaseProbe {
        pub(super) fn verify(&self) {
            use std::os::unix::fs::MetadataExt as _;
            assert_ne!(
                std::fs::metadata(&self.descriptor)
                    .ok()
                    .map(|metadata| (metadata.dev(), metadata.ino())),
                Some(self.identity),
                "writer must close before reservation release"
            );
            assert_eq!(
                std::fs::symlink_metadata(&self.path).unwrap_err().kind(),
                io::ErrorKind::NotFound,
                "temporary path must be removed before reservation release"
            );
            self.observed.store(true, Ordering::Release);
        }
    }

    #[tokio::test]
    async fn failed_readonly_reopen_closes_and_unlinks_before_releasing_capacity() {
        use std::os::{
            fd::AsRawFd as _,
            unix::fs::{MetadataExt as _, symlink},
        };
        let root = tempfile::tempdir().unwrap();
        let directory = AssetDirectory::new(root.path().to_owned(), 4);
        let mut writer = directory
            .allocate()
            .await
            .unwrap()
            .write(b"four".to_vec())
            .await
            .unwrap();
        let Sink::File { fd, path } = &writer.sink;
        let metadata = fd.metadata().unwrap();
        let descriptor = PathBuf::from(format!("/dev/fd/{}", fd.as_raw_fd()));
        let visible = std::fs::metadata(&descriptor).unwrap();
        assert_eq!(visible.ino(), metadata.ino());
        let identity = (visible.dev(), visible.ino());
        let _inode_pin = fd.try_clone().unwrap();
        let path = path.to_path_buf();
        std::fs::remove_file(&path).unwrap();
        symlink(root.path().join("missing-reopen-target"), &path).unwrap();
        let mut bytes = [0; 4];
        fd.read_exact_at(&mut bytes, 0).unwrap();
        assert_eq!(&bytes, b"four");
        assert_eq!(used(&directory), 4);
        let observed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        writer.reservation.release_probe = Some(ReleaseProbe {
            descriptor,
            identity,
            path,
            observed: Arc::clone(&observed),
        });
        assert!(matches!(
            writer.finish().await,
            Err(AssetIoError::Io {
                kind: io::ErrorKind::NotFound
            })
        ));
        directory.drain(Duration::from_secs(1)).await.unwrap();
        assert!(observed.load(Ordering::Acquire));
        assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
        assert_eq!(used(&directory), 0);
        directory
            .allocate()
            .await
            .unwrap()
            .write(vec![0; 4])
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn the_exact_budget_is_accepted_and_one_byte_more_is_refused() {
        let root = tempfile::tempdir().unwrap();
        let directory = AssetDirectory::new(root.path().to_owned(), 4);
        let writer = directory.allocate().await.unwrap();
        let writer = writer.write(b"four".to_vec()).await.unwrap();
        assert!(matches!(
            writer.write(b"!".to_vec()).await,
            Err(AssetIoError::OverBudget)
        ));
        assert_eq!(used(&directory), 0);
        assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
    }

    #[tokio::test]
    async fn a_spool_written_in_ten_chunks_returns_every_byte_when_it_drops() {
        let root = tempfile::tempdir().unwrap();
        let directory = AssetDirectory::new(root.path().to_owned(), 64);
        let mut writer = directory.allocate().await.unwrap();
        for chunk in 1..=10 {
            writer = writer.write(vec![0; chunk]).await.unwrap();
        }
        assert_eq!(writer.len(), 55);
        assert_eq!(used(&directory), 55);
        drop(writer);
        assert_eq!(used(&directory), 0);
    }

    #[tokio::test]
    async fn a_write_past_the_largest_single_take_is_over_budget() {
        let root = tempfile::tempdir().unwrap();
        let directory = AssetDirectory::new(root.path().to_owned(), u64::MAX);
        assert_eq!(directory.budget.capacity(), Semaphore::MAX_PERMITS);
        let mut writer = directory.allocate().await.unwrap();
        let largest = u64::from(u32::MAX);
        assert!(matches!(
            writer.reservation.grow(largest + 1),
            Err(AssetIoError::OverBudget)
        ));
        assert_eq!(used(&directory), 0);
        writer.reservation.grow(largest).unwrap();
        writer.reservation.grow(1).unwrap();
        assert_eq!(writer.len(), largest + 1);
        assert_eq!(used(&directory) as u64, largest + 1);
        drop(writer);
        assert_eq!(used(&directory), 0);
    }

    #[tokio::test]
    async fn each_invocation_has_its_own_spool_slots_and_a_dropped_spool_returns_one() {
        let root = tempfile::tempdir().unwrap();
        let directory = AssetDirectory::new(root.path().to_owned(), 0).with_max_live_spools(1);
        let [first, second] = [(); 2].map(|()| directory.invocation(AssetJobs::default()));
        assert_eq!(first.max_live_spools_per_invocation(), 1);
        let held = first.allocate().await.unwrap();
        assert!(matches!(
            first.allocate().await,
            Err(AssetIoError::TooManySpools { maximum: 1 })
        ));
        second.allocate().await.unwrap();
        drop(held);
        first.allocate().await.unwrap();
        let unbounded = directory.with_max_live_spools(usize::MAX);
        assert_eq!(
            unbounded.max_live_spools_per_invocation(),
            Semaphore::MAX_PERMITS
        );
    }

    #[tokio::test]
    async fn finished_outputs_are_read_only_unlinked_and_charged_until_closed() {
        let root = tempfile::tempdir().unwrap();
        let directory = AssetDirectory::new(root.path().to_owned(), 4);
        let writer = directory.allocate().await.unwrap();
        let writer = writer.write(b"four".to_vec()).await.unwrap();
        let output = writer.finish().await.unwrap();
        assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
        assert_eq!(used(&directory), 4);
        assert!(output.file().write_at(b"!", 0).is_err());
        let mut bytes = [0; 4];
        output.file().read_exact_at(&mut bytes, 0).unwrap();
        assert_eq!(&bytes, b"four");
        drop(output);
        assert_eq!(used(&directory), 0);
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn cancelled_writers_stay_charged_until_the_worker_closes_and_unlinks_them() {
        let root = tempfile::tempdir().unwrap();
        let directory = AssetDirectory::new(root.path().to_owned(), 4);
        let writer = directory
            .allocate()
            .await
            .unwrap()
            .write(b"four".to_vec())
            .await
            .unwrap();
        let jobs = directory.jobs.clone();
        let (started, running) = tokio::sync::oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        let task = tokio::spawn(async move {
            jobs.run(move || {
                started.send(()).unwrap();
                wait.recv().unwrap();
                Ok(writer)
            })
            .await
        });
        running.await.unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert_eq!(used(&directory), 4);
        assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 1);
        release.send(()).unwrap();
        directory.drain(Duration::from_secs(1)).await.unwrap();
        assert_eq!(used(&directory), 0);
        assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
    }

    #[test]
    fn disk_full_is_the_same_typed_fail_fast_budget_error() {
        assert!(matches!(
            AssetIoError::from(io::Error::from(io::ErrorKind::StorageFull)),
            AssetIoError::OverBudget
        ));
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn cancelled_readers_keep_capacity_and_terminal_drain_waits_for_actual_close() {
        let root = tempfile::tempdir().unwrap();
        let directory = AssetDirectory::new(root.path().to_owned(), 4);
        let output = directory
            .allocate()
            .await
            .unwrap()
            .write(b"four".to_vec())
            .await
            .unwrap()
            .finish()
            .await
            .unwrap();
        let reader = AssetReader::output(Arc::new(output));
        let (started, running) = tokio::sync::oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        let task = tokio::spawn(async move {
            reader
                .read(move |file| {
                    started.send(()).unwrap();
                    wait.recv().unwrap();
                    let mut bytes = [0; 4];
                    file.read_exact_at(&mut bytes, 0)?;
                    assert_eq!(&bytes, b"four");
                    Ok(())
                })
                .await
        });
        running.await.unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert_eq!(used(&directory), 4);
        assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
        assert!(matches!(
            directory.allocate().await.unwrap().write(vec![0]).await,
            Err(AssetIoError::OverBudget)
        ));
        assert!(directory.drain(Duration::from_millis(25)).await.is_err());
        release.send(()).unwrap();
        directory.drain(Duration::from_secs(1)).await.unwrap();
        assert_eq!(used(&directory), 0);
        directory
            .allocate()
            .await
            .unwrap()
            .write(vec![0; 4])
            .await
            .unwrap();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn kernel_enospc_fails_as_over_budget_and_releases_the_writer() {
        let root = tempfile::tempdir().unwrap();
        let directory = AssetDirectory::new(root.path().to_owned(), 4);
        let mut writer = directory.allocate().await.unwrap();
        let Sink::File { fd, .. } = &mut writer.sink;
        *fd = std::fs::OpenOptions::new()
            .write(true)
            .open("/dev/full")
            .unwrap();
        assert!(matches!(
            writer.write(b"four".to_vec()).await,
            Err(AssetIoError::OverBudget)
        ));
        assert_eq!(used(&directory), 0);
        assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
    }
}
