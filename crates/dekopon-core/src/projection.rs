use std::{
    ffi::OsStr,
    fs::{self, Metadata},
    io,
    os::unix::fs::{MetadataExt as _, PermissionsExt as _},
    path::{Component, Path, PathBuf},
};

use thiserror::Error;

const DATA_LINK: &str = "..data";

#[derive(Clone, Debug)]
pub struct Projection {
    entry: PathBuf,
    root: PathBuf,
    generation: PathBuf,
    target: PathBuf,
    owner: u32,
    expected_uid: u32,
}

#[derive(Debug, Error)]
pub enum ProjectionError {
    #[error("{} is not a trusted read-only projection", path.display())]
    Untrusted { path: PathBuf },
    #[error("{} moved to another projection generation while it was read", path.display())]
    Switched { path: PathBuf },
    #[error("could not read projection {}", path.display())]
    Io {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
}

impl Projection {
    #[must_use]
    pub fn is_root(directory: &Path) -> bool {
        fs::symlink_metadata(directory.join(DATA_LINK))
            .is_ok_and(|metadata| metadata.file_type().is_symlink())
    }

    #[must_use]
    pub fn is_claimed(entry: &Path) -> bool {
        entry.parent().is_some_and(Self::is_root)
    }

    #[must_use]
    pub fn root_of(real: &Path) -> Option<&Path> {
        real.ancestors().skip(1).find(|root| {
            fs::read_link(root.join(DATA_LINK))
                .is_ok_and(|generation| real.starts_with(root.join(generation)))
        })
    }

    pub fn resolve(entry: &Path, expected_uid: u32) -> Result<Self, ProjectionError> {
        Self::resolve_with(entry, expected_uid, Self::mounted_read_only)
    }

    pub fn resolve_root(root: &Path, expected_uid: u32) -> Result<Self, ProjectionError> {
        Self::resolve_root_with(root, expected_uid, Self::mounted_read_only)
    }

    pub fn resolve_with(
        entry: &Path,
        expected_uid: u32,
        read_only: impl FnOnce(&Path) -> Result<bool, ProjectionError>,
    ) -> Result<Self, ProjectionError> {
        let root = entry.parent().ok_or_else(|| ProjectionError::Untrusted {
            path: entry.to_path_buf(),
        })?;
        Self::verify(entry, expected_uid, read_only(root)?)
    }

    pub fn resolve_root_with(
        root: &Path,
        expected_uid: u32,
        read_only: impl FnOnce(&Path) -> Result<bool, ProjectionError>,
    ) -> Result<Self, ProjectionError> {
        Self::verify_root(root, expected_uid, read_only(root)?)
    }

    pub fn mounted_read_only(root: &Path) -> Result<bool, ProjectionError> {
        Ok(rustix::fs::statvfs(root)
            .map_err(|source| ProjectionError::Io {
                path: root.to_path_buf(),
                source: source.into(),
            })?
            .f_flag
            .contains(rustix::fs::StatVfsMountFlags::RDONLY))
    }

    pub fn verify(
        entry: &Path,
        expected_uid: u32,
        read_only: bool,
    ) -> Result<Self, ProjectionError> {
        let untrusted = || ProjectionError::Untrusted {
            path: entry.to_path_buf(),
        };
        let root = entry.parent().ok_or_else(untrusted)?;
        let name = entry.file_name().ok_or_else(untrusted)?;
        Self::check(entry, root, Some(name), expected_uid, read_only)
    }

    pub fn verify_root(
        root: &Path,
        expected_uid: u32,
        read_only: bool,
    ) -> Result<Self, ProjectionError> {
        Self::check(root, root, None, expected_uid, read_only)
    }

    fn check(
        entry: &Path,
        root: &Path,
        name: Option<&OsStr>,
        expected_uid: u32,
        read_only: bool,
    ) -> Result<Self, ProjectionError> {
        let untrusted = || ProjectionError::Untrusted {
            path: entry.to_path_buf(),
        };
        let inspect = |path: &Path| {
            fs::symlink_metadata(path).map_err(|source| ProjectionError::Io {
                path: path.to_path_buf(),
                source,
            })
        };
        let link = |path: &Path| {
            fs::read_link(path).map_err(|source| ProjectionError::Io {
                path: path.to_path_buf(),
                source,
            })
        };
        let owned = |metadata: &Metadata| metadata.uid() == 0 || metadata.uid() == expected_uid;
        let data = root.join(DATA_LINK);
        let root_metadata = inspect(root)?;
        if !read_only || !root_metadata.is_dir() || !owned(&root_metadata) {
            return Err(untrusted());
        }
        let entry_link = name
            .map(|name| inspect(entry).map(|metadata| (name, metadata)))
            .transpose()?;
        let data_link = inspect(&data)?;
        if !data_link.file_type().is_symlink() || !owned(&data_link) {
            return Err(untrusted());
        }
        if let Some((name, entry_link)) = entry_link
            && (!entry_link.file_type().is_symlink()
                || !owned(&entry_link)
                || link(entry)? != Path::new(DATA_LINK).join(name))
        {
            return Err(untrusted());
        }
        let generation = link(&data)?;
        if !matches!(
            generation.components().collect::<Vec<_>>().as_slice(),
            [Component::Normal(name)] if *name == generation.as_os_str()
        ) {
            return Err(untrusted());
        }
        let directory = root.join(&generation);
        let target = name.map_or_else(|| directory.clone(), |name| directory.join(name));
        let projection = Self {
            entry: entry.to_path_buf(),
            root: root.to_path_buf(),
            generation,
            target,
            owner: 0,
            expected_uid,
        };
        let target = inspect(&projection.target)?;
        if !projection.admits(&inspect(&directory)?) || !projection.admits(&target) {
            return Err(untrusted());
        }
        Ok(Self {
            owner: target.uid(),
            ..projection
        })
    }

    #[must_use]
    pub fn admits(&self, metadata: &Metadata) -> bool {
        !metadata.file_type().is_symlink()
            && (metadata.uid() == 0 || metadata.uid() == self.expected_uid)
            && metadata.permissions().mode() & 0o022 == 0
    }

    #[must_use]
    pub fn target(&self) -> &Path {
        &self.target
    }

    #[must_use]
    pub fn owner(&self) -> u32 {
        self.owner
    }

    // Call after the last read: an unchanged `..data` link means every read saw one generation.
    pub fn confirm(&self) -> Result<(), ProjectionError> {
        let data = self.root.join(DATA_LINK);
        let current = fs::read_link(&data).map_err(|source| ProjectionError::Io {
            path: data.clone(),
            source,
        })?;
        if current == self.generation {
            Ok(())
        } else {
            Err(ProjectionError::Switched {
                path: self.entry.clone(),
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{fs, os::unix::fs::MetadataExt as _, os::unix::fs::symlink, path::Path};

    use super::{Projection, ProjectionError};

    fn published(data: &str) -> (tempfile::TempDir, u32) {
        let root = tempfile::tempdir().expect("temporary directory");
        let generation = root.path().join("..2026_12_08");
        fs::create_dir(&generation).expect("generation");
        fs::write(generation.join("SKILL.md"), "body").expect("key");
        symlink(data, root.path().join("..data")).expect("data link");
        symlink("..data/SKILL.md", root.path().join("SKILL.md")).expect("key link");
        let uid = fs::metadata(root.path()).expect("root").uid();
        (root, uid)
    }

    fn both(root: &Path, uid: u32) -> [Result<Projection, ProjectionError>; 2] {
        [
            Projection::verify_root(root, uid, true),
            Projection::verify(&root.join("SKILL.md"), uid, true),
        ]
    }

    #[test]
    fn a_data_link_with_a_trailing_slash_is_refused() {
        let (root, uid) = published("..2026_12_08");
        for verified in both(root.path(), uid) {
            verified.expect("a bare generation name is trusted");
        }

        let (root, uid) = published("..2026_12_08/");
        for verified in both(root.path(), uid) {
            assert!(
                matches!(verified, Err(ProjectionError::Untrusted { .. })),
                "{verified:?}"
            );
        }
    }
}
