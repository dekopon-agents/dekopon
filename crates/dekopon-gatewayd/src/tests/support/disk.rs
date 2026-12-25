use crate::tests::*;

#[derive(Clone, Default)]
pub(crate) struct ScriptedDisk(Arc<Mutex<Script>>);

#[derive(Default)]
struct Script {
    owners: BTreeMap<PathBuf, u32>,
    read_only: Vec<PathBuf>,
    before_read: Option<(PathBuf, Box<dyn FnOnce() + Send>)>,
    after_read: Option<(PathBuf, Box<dyn FnOnce() + Send>)>,
    reads: Vec<PathBuf>,
}

impl std::fmt::Debug for ScriptedDisk {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("ScriptedDisk")
    }
}

impl ScriptedDisk {
    pub(crate) fn owned_by(&self, path: &Path, uid: u32) {
        self.0.lock().owners.insert(path.to_path_buf(), uid);
    }

    pub(crate) fn mounted_read_only(&self, folder: &Path) {
        let folder = fs::canonicalize(folder).unwrap();
        self.0.lock().read_only.push(folder);
    }

    pub(crate) fn before_reading(&self, file: &Path, act: impl FnOnce() + Send + 'static) {
        self.0.lock().before_read = Some((file.to_path_buf(), Box::new(act)));
    }

    pub(crate) fn after_reading(&self, path: &Path, act: impl FnOnce() + Send + 'static) {
        self.0.lock().after_read = Some((path.to_path_buf(), Box::new(act)));
    }

    pub(crate) fn take_reads(&self) -> Vec<PathBuf> {
        std::mem::take(&mut self.0.lock().reads)
    }

    pub(crate) fn owner(&self, path: &Path) -> Option<u32> {
        self.0.lock().owners.get(path).copied()
    }

    pub(crate) fn is_read_only(&self, folder: &Path) -> bool {
        let Ok(folder) = fs::canonicalize(folder) else {
            return false;
        };
        let script = self.0.lock();
        script.read_only.iter().any(|root| folder.starts_with(root))
    }

    pub(crate) fn will_read(&self, file: &Path) {
        let mut script = self.0.lock();
        if let Some((_, act)) = script.before_read.take_if(|(before, _)| before == file) {
            act();
        }
    }

    pub(crate) fn was_read(&self, path: &Path) {
        let mut script = self.0.lock();
        script.reads.push(path.to_path_buf());
        if let Some((_, act)) = script.after_read.take_if(|(after, _)| after == path) {
            act();
        }
    }
}
