use std::{
    collections::BTreeMap,
    fs,
    os::unix::fs::{MetadataExt as _, PermissionsExt as _},
    path::{Path, PathBuf},
};

use dekopon_config::{
    Projection, ProjectionError, SkillMount, SourceError, SourceReader, SourceRefusal,
};
use dekopon_core::{
    FileHygieneError, FileTier,
    fragments::{self, FragmentError, Selection},
    read_trusted_file,
};

use super::{ConfigError, HARD_MAX_CONFIG_BYTES, InProcess, SourceSnapshot};

const SOURCE_EXTENSION: &str = "yaml";

pub(crate) struct CheckedReader {
    expected_uid: u32,
    #[cfg(test)]
    disk: crate::tests::ScriptedDisk,
    mounts: BTreeMap<PathBuf, Projection>,
    files: BTreeMap<PathBuf, Vec<u8>>,
}

impl InProcess {
    pub(crate) fn reader(&self, expected_uid: u32) -> CheckedReader {
        CheckedReader {
            expected_uid,
            #[cfg(test)]
            disk: self.disk.clone(),
            mounts: BTreeMap::new(),
            files: BTreeMap::new(),
        }
    }
}

impl CheckedReader {
    pub(crate) fn settings(&mut self, path: &Path) -> Result<SourceSnapshot, ConfigError> {
        let (directory, owner) =
            fragments::gateway_source(path, self.expected_uid).map_err(|source| {
                ConfigError::Read {
                    path: path.to_path_buf(),
                    source,
                }
            })?;
        let files = if directory {
            self.yaml_files_as(path, owner)
                .map_err(|error| ConfigError::source(path, error))?
        } else {
            vec![path.to_path_buf()]
        };
        let read = files.iter().try_for_each(|file| {
            self.read_as(file, file, owner)
                .map(drop)
                .map_err(|error| ConfigError::source(file, error))
        });
        self.confirm()?;
        read?;
        Ok(self.take())
    }

    pub(crate) fn take(&mut self) -> SourceSnapshot {
        SourceSnapshot(std::mem::take(&mut self.files))
    }

    fn mounted_read_only(&self, folder: &Path) -> Result<bool, ProjectionError> {
        #[cfg(test)]
        if self.disk.is_read_only(folder) {
            return Ok(true);
        }
        Projection::mounted_read_only(folder)
    }

    fn mount(&mut self, root: &Path) -> Result<&Projection, ProjectionError> {
        if !self.mounts.contains_key(root) {
            let mount = SkillMount::Root(root)
                .resolve(self.expected_uid, |root| self.mounted_read_only(root))?;
            self.mounts.insert(root.to_path_buf(), mount);
        }
        self.mounts
            .get(root)
            .ok_or_else(|| ProjectionError::Untrusted {
                path: root.to_path_buf(),
            })
    }

    // Call after the last read: each mount is pinned before the first read through it, so links that
    // still name the pinned versions mean no read saw another one.
    pub(crate) fn confirm(&self) -> Result<(), ConfigError> {
        self.mounts
            .values()
            .try_for_each(Projection::confirm)
            .map_err(|moved| SourceRefusal::Projection(moved).into())
    }

    fn pin(&mut self, path: &Path) -> Result<(), SourceError> {
        let real = fs::canonicalize(path).map_err(SourceError::Read)?;
        if let Some(root) = Projection::root_of(&real) {
            self.mount(root)?;
        }
        Ok(())
    }

    fn locate(&mut self, file: &Path) -> Result<PathBuf, SourceError> {
        let metadata = fs::symlink_metadata(file).map_err(SourceError::Read)?;
        if metadata.file_type().is_symlink() {
            let entry = self.skill_mount(SkillMount::Entry(file))?;
            return Ok(entry.target().to_path_buf());
        }
        self.pin(file)?;
        Ok(file.to_path_buf())
    }

    fn load(&self, at: &Path, expected_uid: u32) -> Result<Vec<u8>, SourceError> {
        let metadata = fs::symlink_metadata(at).map_err(SourceError::Read)?;
        let observed = metadata.uid();
        #[cfg(test)]
        let observed = self.disk.owner(at).unwrap_or(observed);
        let read_only = observed == 0
            && expected_uid != 0
            && self.mounted_read_only(at.parent().unwrap_or(at))?;
        let bytes =
            read_gateway_regular_file_at(at, expected_uid, observed, read_only, read_trusted_file);
        #[cfg(test)]
        self.disk.was_read(at);
        Ok(bytes?)
    }

    fn yaml_files_as(
        &mut self,
        folder: &Path,
        expected_uid: u32,
    ) -> Result<Vec<PathBuf>, SourceError> {
        if !Projection::is_root(folder) {
            self.pin(folder)?;
            return Ok(fragments::scan_directory(
                folder,
                expected_uid,
                SOURCE_EXTENSION,
            )?);
        }
        let mount = self.mount(folder)?;
        let [files] = fragments::scan_entries(
            mount.target(),
            mount.owner(),
            [SOURCE_EXTENSION],
            Selection::Matching,
        )?;
        Ok(files
            .iter()
            .filter_map(|file| file.file_name())
            .map(|name| folder.join(name))
            .collect())
    }

    fn read_as(
        &mut self,
        file: &Path,
        at: &Path,
        expected_uid: u32,
    ) -> Result<Vec<u8>, SourceError> {
        if let Some(bytes) = self.files.get(file) {
            return Ok(bytes.clone());
        }
        #[cfg(test)]
        self.disk.will_read(file);
        let bytes = if at == file {
            let at = self.locate(file)?;
            self.load(&at, expected_uid)?
        } else {
            self.load(at, expected_uid)?
        };
        self.files.insert(file.to_path_buf(), bytes.clone());
        Ok(bytes)
    }
}

impl SourceReader for CheckedReader {
    fn yaml_files(&mut self, folder: &Path) -> Result<Vec<PathBuf>, SourceError> {
        self.yaml_files_as(folder, self.expected_uid)
    }

    fn read(&mut self, file: &Path, at: &Path) -> Result<Vec<u8>, SourceError> {
        self.read_as(file, at, self.expected_uid)
    }

    fn skill_folder(&mut self, folder: &Path, metadata: &fs::Metadata) -> Result<(), SourceError> {
        let owner = metadata.uid();
        #[cfg(test)]
        let owner = self.disk.owner(folder).unwrap_or(owner);
        let writable = metadata.permissions().mode() & 0o022 != 0;
        if owner == self.expected_uid && !writable
            || (owner == self.expected_uid || owner == 0) && self.mounted_read_only(folder)?
        {
            Ok(())
        } else {
            Err(FragmentError::InsecureDirectory {
                path: folder.to_path_buf(),
            }
            .into())
        }
    }

    fn skill_mount(&mut self, mount: SkillMount<'_>) -> Result<Projection, ProjectionError> {
        match mount {
            SkillMount::Root(root) => self.mount(root).cloned(),
            SkillMount::Entry(entry) => {
                self.mount(entry.parent().unwrap_or(entry))?;
                mount.resolve(self.expected_uid, |root| self.mounted_read_only(root))
            }
        }
    }
}

pub(crate) fn read_gateway_regular_file_at(
    path: &Path,
    expected_uid: u32,
    observed: u32,
    read_only: bool,
    read: impl FnOnce(&Path, u32, FileTier, usize) -> Result<Vec<u8>, FileHygieneError>,
) -> Result<Vec<u8>, FileHygieneError> {
    let owner = if observed == 0 && read_only {
        0
    } else {
        expected_uid
    };
    if owner != observed {
        return Err(FileHygieneError::WrongOwner {
            path: path.to_path_buf(),
            owner: observed,
            expected: expected_uid,
        });
    }
    read(
        path,
        owner,
        FileTier::NotWorldWritable,
        HARD_MAX_CONFIG_BYTES,
    )
}

impl ConfigError {
    fn source(path: &Path, error: SourceError) -> Self {
        match error {
            SourceError::Read(source) => Self::Read {
                path: path.to_path_buf(),
                source,
            },
            SourceError::Refused(refusal) => refusal.into(),
        }
    }
}

impl From<SourceRefusal> for ConfigError {
    fn from(refusal: SourceRefusal) -> Self {
        match refusal {
            SourceRefusal::File(FileHygieneError::NotRegular { path, .. }) => {
                Self::NotRegular { path }
            }
            SourceRefusal::File(FileHygieneError::TooLarge {
                length, maximum, ..
            }) => Self::TooLarge { length, maximum },
            SourceRefusal::File(source) => Self::InsecureFile {
                path: source.path().to_path_buf(),
                source,
            },
            SourceRefusal::Folder(refusal) => Self::Fragments(refusal),
            SourceRefusal::Projection(ProjectionError::Untrusted { path }) => {
                Self::InsecureProjection { path }
            }
            SourceRefusal::Projection(ProjectionError::Switched { .. }) => Self::ChangedDuringLoad,
            SourceRefusal::Projection(ProjectionError::Io { path, source }) => {
                Self::Read { path, source }
            }
        }
    }
}
