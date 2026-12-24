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
        let files = if fs::symlink_metadata(path).is_ok_and(|metadata| metadata.is_dir()) {
            self.yaml_files(path)
                .map_err(|error| ConfigError::source(path, error))?
        } else {
            vec![path.to_path_buf()]
        };
        for file in files {
            self.read(&file, &file)
                .map_err(|error| ConfigError::source(&file, error))?;
        }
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

    // Each mount keeps the version it was first resolved at, so an unchanged link after a read
    // means every file read from that mount so far belongs to one version.
    fn confirm(&self) -> Result<(), ProjectionError> {
        self.mounts.values().try_for_each(Projection::confirm)
    }

    fn mounted(&self, file: &Path) -> Option<PathBuf> {
        file.ancestors().skip(1).find_map(|root| {
            let mount = self.mounts.get(root)?;
            Some(mount.target().join(file.strip_prefix(root).ok()?))
        })
    }

    fn current_version(&mut self, file: &Path) -> Result<PathBuf, SourceError> {
        if self.mounted(file).is_none()
            && fs::symlink_metadata(file).is_ok_and(|metadata| metadata.file_type().is_symlink())
        {
            self.skill_mount(SkillMount::Entry(file))?;
        }
        Ok(self.mounted(file).unwrap_or_else(|| file.to_path_buf()))
    }

    fn load(&self, at: &Path) -> Result<Vec<u8>, SourceError> {
        let metadata = fs::symlink_metadata(at).map_err(SourceError::Read)?;
        let observed = metadata.uid();
        #[cfg(test)]
        let observed = self.disk.owner(at).unwrap_or(observed);
        let read_only = observed == 0
            && self.expected_uid != 0
            && self.mounted_read_only(at.parent().unwrap_or(at))?;
        let bytes = read_gateway_regular_file_at(
            at,
            self.expected_uid,
            observed,
            read_only,
            read_trusted_file,
        );
        #[cfg(test)]
        self.disk.was_read(at);
        Ok(bytes?)
    }
}

impl SourceReader for CheckedReader {
    fn yaml_files(&mut self, folder: &Path) -> Result<Vec<PathBuf>, SourceError> {
        if !Projection::is_root(folder) {
            return Ok(fragments::scan_directory(
                folder,
                self.expected_uid,
                SOURCE_EXTENSION,
            )?);
        }
        let mount = self.mount(folder)?;
        let scanned = fragments::scan_entries(
            mount.target(),
            mount.owner(),
            [SOURCE_EXTENSION],
            Selection::Matching,
        );
        self.confirm()?;
        let [files] = scanned?;
        Ok(files
            .iter()
            .filter_map(|file| file.file_name())
            .map(|name| folder.join(name))
            .collect())
    }

    fn read(&mut self, file: &Path, at: &Path) -> Result<Vec<u8>, SourceError> {
        if let Some(bytes) = self.files.get(file) {
            return Ok(bytes.clone());
        }
        let bytes = if at == file {
            self.current_version(file).and_then(|at| self.load(&at))
        } else {
            self.load(at)
        };
        self.confirm()?;
        let bytes = bytes?;
        self.files.insert(file.to_path_buf(), bytes.clone());
        Ok(bytes)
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
        let resolved = mount.resolve(self.expected_uid, |root| self.mounted_read_only(root))?;
        let root = match mount {
            SkillMount::Entry(entry) => entry.parent().unwrap_or(entry),
            SkillMount::Root(root) => root,
        };
        self.mount(root)?;
        self.confirm()?;
        Ok(resolved)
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
