use dekopon_core::{
    SecretBytes, error_chain,
    private_file::{Placed, PrivateFileError},
};

use super::{
    DocumentFormat, Finding, HARD_MAX_SOURCE_RESPONSE_BYTES, LoginNotice, MaterialError, Path,
    PathBuf, SecretDrn, SecretEntry, SecretMapError, SecretMapFile, SecretSinkKind, SecretSource,
    SourceError, decode_map, load_references, material_findings, offload, validate_absolute,
};
use crate::config::{ConfigError, LoadMode, ResolvedConfig, load_in};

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
    #[error("{drn} secureFile {} is also {holder}; give the key a file of its own", path.display())]
    Taken {
        drn: SecretDrn,
        path: PathBuf,
        holder: String,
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
    // Other logins that read the same file, so they get this key too.
    sharing: Vec<SecretEntry>,
    path: PathBuf,
}

impl SecretSlot {
    pub async fn open(source: &Path, drn: &SecretDrn) -> Result<Self, SecretSlotError> {
        let uid = crate::current_uid();
        let (config, refusal) = load_in(source, uid, LoadMode::Check).await?;
        if let Some(refusal) = refusal {
            return Err(refusal.into());
        }
        let drn = drn.clone();
        let Some(map) = config.secret_map_path.clone() else {
            return Err(SecretSlotError::NoMap { drn });
        };
        let (_catalog, bytes) = load_references(&map, uid, &mut Vec::new()).await?;
        let mut others = decode_map::<SecretMapFile>(&map, &bytes)?.secrets;
        let Some(index) = others.iter().position(|entry| entry.drn == drn) else {
            return Err(SecretSlotError::Unlisted { drn, map });
        };
        let entry = others.swap_remove(index);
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
        let source = source.to_path_buf();
        offload(move || {
            check_folder(&drn, &path, &source)?;
            let sharing = sharing(&drn, &path, &config, &map, others)?;
            Ok(Self {
                entry,
                sharing,
                path,
            })
        })
        .await?
    }

    fn entries(&self) -> impl Iterator<Item = &SecretEntry> {
        std::iter::once(&self.entry).chain(&self.sharing)
    }

    #[must_use]
    pub fn wanted(&self) -> &'static str {
        match self.entry.projection.format {
            DocumentFormat::Raw | DocumentFormat::Utf8 => "Key",
            DocumentFormat::Json => "Whole JSON document",
            DocumentFormat::Yaml => "Whole YAML document",
        }
    }

    #[must_use]
    pub fn logins(&self) -> String {
        let drns: Vec<_> = self.entries().map(|entry| entry.drn.to_string()).collect();
        drns.join(" and ")
    }

    #[must_use]
    pub fn recipients(&self) -> String {
        let mut recipients = Vec::new();
        for entry in self.entries() {
            let runner = entry
                .bindings
                .iter()
                .any(|binding| binding.sink == SecretSinkKind::VmEgressProfile)
                .then_some("the VM runner");
            for recipient in entry.destinations.iter().map(String::as_str).chain(runner) {
                if !recipients.contains(&recipient) {
                    recipients.push(recipient);
                }
            }
        }
        recipients.join(", ")
    }

    pub fn store(&self, key: &SecretBytes) -> Result<(Placed, LoginNotice), SecretSlotError> {
        let key = key.expose();
        let mut reasons = Vec::new();
        for entry in self.entries() {
            let findings = if key.len() > HARD_MAX_SOURCE_RESPONSE_BYTES {
                Err(MaterialError::from(SourceError::TooLarge))
            } else {
                material_findings(entry, key.trim_ascii().to_vec())
            };
            match findings {
                Ok(findings) => {
                    reasons.extend(findings.into_iter().filter_map(|finding| match finding {
                        Finding::Unusable(reason) => Some(format!("{}: {reason}", entry.drn)),
                        Finding::Warning(_) => None,
                    }))
                }
                Err(error) => reasons.push(format!("{}: {}", entry.drn, error_chain(&error))),
            }
        }
        if !reasons.is_empty() {
            return Err(SecretSlotError::Unusable {
                reason: reasons.join("; "),
            });
        }
        self.entry
            .projection
            .save_key(&self.path, key.trim_ascii())
            .map_err(SecretSlotError::Save)
    }
}

fn check_folder(drn: &SecretDrn, path: &Path, config: &Path) -> Result<(), SecretSlotError> {
    let folder = path.parent().unwrap_or(path);
    let refused = |source| SecretSlotError::Folder {
        drn: drn.clone(),
        folder: folder.to_path_buf(),
        source,
    };
    tempfile::tempfile_in(folder).map_err(refused)?;
    if config.is_dir()
        && folder.canonicalize().map_err(refused)? == config.canonicalize().map_err(refused)?
    {
        return Err(SecretSlotError::Path {
            drn: drn.clone(),
            path: path.to_path_buf(),
            problem: "the broker refuses a key file in its configuration folder; give it a path outside",
        });
    }
    Ok(())
}

fn sharing(
    drn: &SecretDrn,
    path: &Path,
    config: &ResolvedConfig,
    map: &Path,
    others: Vec<SecretEntry>,
) -> Result<Vec<SecretEntry>, SecretSlotError> {
    let target = resolve_folder(path);
    let is_target = |path: &Path| resolve_folder(path) == target;
    let linked = path.canonicalize().ok();
    let taken = |holder: String| SecretSlotError::Taken {
        drn: drn.clone(),
        path: path.to_path_buf(),
        holder,
    };
    let files = [
        (config.source.as_path(), "the broker configuration"),
        (map, "the secret map"),
        (config.socket_path.as_path(), "the broker's socket"),
    ]
    .into_iter()
    .chain(
        config
            .policies_path
            .iter()
            .map(|path| (path.as_path(), "the policy file")),
    )
    .chain(
        config
            .providers
            .iter()
            .map(|path| (path.as_path(), "a provider")),
    );
    for (file, holder) in files {
        // The configuration resolves links in some of its paths, so a key's own path can be one.
        if is_target(file) || linked.as_deref() == Some(file) {
            return Err(taken(holder.to_owned()));
        }
    }
    let mut sharing = Vec::new();
    for other in others {
        let Some(source) = &other.source else {
            continue;
        };
        let used = [source.material_file(), source.bootstrap_path()];
        if !used.iter().flatten().any(|path| is_target(path)) {
            continue;
        }
        if !matches!(source, SecretSource::SecureFile { .. }) {
            return Err(taken(format!("a file of {}", other.drn)));
        }
        sharing.push(other);
    }
    Ok(sharing)
}

// The last component stays as written, because saving replaces a link there and doesn't follow it.
fn resolve_folder(path: &Path) -> PathBuf {
    match (path.parent().map(Path::canonicalize), path.file_name()) {
        (Some(Ok(folder)), Some(name)) => folder.join(name),
        _ => path.to_path_buf(),
    }
}
