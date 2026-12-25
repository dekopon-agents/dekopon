use dekopon_core::{
    SecretBytes, error_chain,
    private_file::{PrivateFileError, replace_private_file},
};

use super::{
    Finding, HARD_MAX_SOURCE_RESPONSE_BYTES, MaterialError, MountedFile, Path, PathBuf, SecretDrn,
    SecretEntry, SecretMapError, SecretMapFile, SecretSource, SourceError, decode_map,
    material_findings, offload, read_map_bytes, validate_absolute,
};
use crate::config::{ConfigError, LoadMode, load_in};

#[derive(Debug, thiserror::Error)]
pub enum SecretSlotError {
    #[error("could not load the broker configuration")]
    Config(#[from] ConfigError),
    #[error("the broker configuration has no secretMapPath; add one that lists {drn}")]
    NoMap { drn: SecretDrn },
    #[error(transparent)]
    Map(#[from] SecretMapError),
    #[error("{drn} is not in {}; add its entry there first", map.display())]
    Unlisted { drn: SecretDrn, map: PathBuf },
    #[error("{drn} has no source in {}, so it takes no key", map.display())]
    NoSource { drn: SecretDrn, map: PathBuf },
    #[error("{drn} comes from {kind}; change it there")]
    Elsewhere { drn: SecretDrn, kind: &'static str },
    #[error("{drn} secureFile {}: {problem}", path.display())]
    Path {
        drn: SecretDrn,
        path: PathBuf,
        problem: &'static str,
    },
    #[error("cannot write in {}, where the key of {drn} goes", folder.display())]
    Folder {
        drn: SecretDrn,
        folder: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("checking the key's folder failed")]
    Worker(#[from] dekopon_concurrency::OffloadError),
    #[error("not saved, the broker could not use this key: {reason}")]
    Unusable { reason: String },
    #[error("could not save the key")]
    Save(#[from] PrivateFileError),
}

pub struct SecretSlot {
    entry: SecretEntry,
    path: PathBuf,
}

impl SecretSlot {
    pub async fn open(config: &Path, drn: &SecretDrn) -> Result<Self, SecretSlotError> {
        let uid = crate::current_uid();
        let (config, refusal) = load_in(config, uid, LoadMode::Check).await?;
        if let Some(refusal) = refusal {
            return Err(refusal.into());
        }
        let drn = drn.clone();
        let Some(map) = config.secret_map_path else {
            return Err(SecretSlotError::NoMap { drn });
        };
        let bytes = read_map_bytes(&map, uid, MountedFile::resolve).await?;
        let entry = decode_map::<SecretMapFile>(&map, &bytes)?
            .secrets
            .into_iter()
            .find(|entry| entry.drn == drn);
        let Some(entry) = entry else {
            return Err(SecretSlotError::Unlisted { drn, map });
        };
        let path = match &entry.source {
            None => return Err(SecretSlotError::NoSource { drn, map }),
            Some(SecretSource::SecureFile { path }) => path.clone(),
            Some(source) => {
                let kind = source.kind();
                return Err(SecretSlotError::Elsewhere { drn, kind });
            }
        };
        if let Err(problem) = validate_absolute(&path) {
            return Err(SecretSlotError::Path { drn, path, problem });
        }
        let folder = path.parent().unwrap_or(&path).to_path_buf();
        offload(move || match tempfile::tempfile_in(&folder) {
            Ok(_) => Ok(()),
            Err(source) => Err(SecretSlotError::Folder {
                drn,
                folder,
                source,
            }),
        })
        .await??;
        Ok(Self { entry, path })
    }

    #[must_use]
    pub fn drn(&self) -> &SecretDrn {
        &self.entry.drn
    }

    #[must_use]
    pub fn destinations(&self) -> &[String] {
        &self.entry.destinations
    }

    pub fn store(&self, key: &SecretBytes) -> Result<(), SecretSlotError> {
        let key = key.expose();
        let findings = if key.len() > HARD_MAX_SOURCE_RESPONSE_BYTES {
            Err(MaterialError::from(SourceError::TooLarge))
        } else {
            material_findings(&self.entry, key.trim_ascii().to_vec())
        };
        let reasons = match findings {
            Ok(findings) => findings
                .into_iter()
                .filter_map(|finding| match finding {
                    Finding::Unusable(reason) => Some(reason),
                    Finding::Warning(_) => None,
                })
                .collect::<Vec<_>>(),
            Err(error) => vec![error_chain(&error)],
        };
        if !reasons.is_empty() {
            return Err(SecretSlotError::Unusable {
                reason: reasons.join("; "),
            });
        }
        Ok(replace_private_file(&self.path, key.trim_ascii())?)
    }
}
