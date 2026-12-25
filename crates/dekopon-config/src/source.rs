use std::{
    fs, io,
    path::{Path, PathBuf},
};

use dekopon_core::{FileHygieneError, fragments::FragmentError};
use thiserror::Error;

use crate::{Projection, ProjectionError};

pub trait SourceReader {
    fn yaml_files(&mut self, folder: &Path) -> Result<Vec<PathBuf>, SourceError>;
    fn read(&mut self, file: &Path, at: &Path) -> Result<Vec<u8>, SourceError>;
    fn skill_folder(&mut self, folder: &Path, metadata: &fs::Metadata) -> Result<(), SourceError>;
    fn skill_mount(&mut self, mount: SkillMount<'_>) -> Result<Projection, ProjectionError>;
}

#[derive(Clone, Copy, Debug)]
pub enum SkillMount<'a> {
    Entry(&'a Path),
    Root(&'a Path),
}

impl SkillMount<'_> {
    pub fn resolve(
        self,
        expected_uid: u32,
        read_only: impl FnOnce(&Path) -> Result<bool, ProjectionError>,
    ) -> Result<Projection, ProjectionError> {
        match self {
            Self::Entry(entry) => Projection::resolve_with(entry, expected_uid, read_only),
            Self::Root(root) => Projection::resolve_root_with(root, expected_uid, read_only),
        }
    }
}

#[derive(Debug, Error)]
pub enum SourceError {
    #[error(transparent)]
    Read(io::Error),
    #[error(transparent)]
    Refused(SourceRefusal),
}

#[derive(Debug, Error)]
pub enum SourceRefusal {
    #[error(transparent)]
    File(FileHygieneError),
    #[error(transparent)]
    Folder(FragmentError),
    #[error(transparent)]
    Projection(ProjectionError),
}

impl From<FileHygieneError> for SourceError {
    fn from(error: FileHygieneError) -> Self {
        match error {
            FileHygieneError::Io { source, .. } => Self::Read(source),
            refusal @ (FileHygieneError::NotRegular { .. }
            | FileHygieneError::InsecureMode { .. }
            | FileHygieneError::WrongOwner { .. }
            | FileHygieneError::HardLinked { .. }
            | FileHygieneError::TooLarge { .. }
            | FileHygieneError::UnsafeAncestor { .. }
            | FileHygieneError::UntrustedAncestorOwner { .. }) => {
                Self::Refused(SourceRefusal::File(refusal))
            }
        }
    }
}

impl From<FragmentError> for SourceError {
    fn from(error: FragmentError) -> Self {
        match error {
            FragmentError::Read { source, .. } => Self::Read(source),
            refusal @ (FragmentError::InsecureDirectory { .. }
            | FragmentError::Conflicts { .. }
            | FragmentError::Unrecognised { .. }
            | FragmentError::MixedApiVersions) => Self::Refused(SourceRefusal::Folder(refusal)),
        }
    }
}

impl From<ProjectionError> for SourceError {
    fn from(error: ProjectionError) -> Self {
        match error {
            ProjectionError::Io { source, .. } => Self::Read(source),
            refusal @ (ProjectionError::Untrusted { .. } | ProjectionError::Switched { .. }) => {
                Self::Refused(SourceRefusal::Projection(refusal))
            }
        }
    }
}

pub(crate) struct Unchecked;

impl SourceReader for Unchecked {
    fn yaml_files(&mut self, folder: &Path) -> Result<Vec<PathBuf>, SourceError> {
        let mut files = fs::read_dir(folder)
            .and_then(|entries| {
                entries
                    .map(|entry| entry.map(|entry| entry.path()))
                    .collect::<io::Result<Vec<_>>>()
            })
            .map_err(SourceError::Read)?;
        files.retain(|file| {
            file.extension()
                .is_some_and(|extension| extension == "yaml")
        });
        files.sort();
        Ok(files)
    }

    fn read(&mut self, _: &Path, at: &Path) -> Result<Vec<u8>, SourceError> {
        fs::read(at).map_err(SourceError::Read)
    }

    fn skill_folder(&mut self, _: &Path, _: &fs::Metadata) -> Result<(), SourceError> {
        Ok(())
    }

    fn skill_mount(&mut self, mount: SkillMount<'_>) -> Result<Projection, ProjectionError> {
        mount.resolve(
            rustix::process::geteuid().as_raw(),
            Projection::mounted_read_only,
        )
    }
}
