use std::{
    collections::{BTreeMap, BTreeSet},
    fmt, io,
    os::unix::fs::{MetadataExt as _, PermissionsExt as _},
    path::{Path, PathBuf},
};

use serde_yaml::{Mapping, Value};
use thiserror::Error;

pub const GATEWAY: MergeRules = MergeRules {
    merged_by_name: &["models", "routes"],
    concatenated: &["transports"],
};

#[derive(Clone, Copy, Debug, serde::Deserialize, Eq, PartialEq)]
pub enum GatewayApiVersion {
    #[serde(rename = "dekopon.dev/gatewayd/v1alpha1")]
    V1Alpha1,
}

#[derive(Debug, Error)]
#[error("mount must be true or false")]
pub struct InvalidModelMount;

pub fn model_mount(settings: &mut Value) -> Result<bool, InvalidModelMount> {
    match settings
        .as_mapping_mut()
        .and_then(|fields| fields.remove("mount"))
    {
        None => Ok(true),
        Some(Value::Bool(mount)) => Ok(mount),
        Some(_) => Err(InvalidModelMount),
    }
}

pub fn gateway_source(path: &Path, daemon_uid: u32) -> io::Result<(bool, u32)> {
    let source = std::fs::symlink_metadata(path)?;
    let owner = if source.uid() == 0 && !source.is_symlink() {
        0
    } else {
        daemon_uid
    };
    Ok((source.is_dir(), owner))
}

pub struct MergeRules {
    pub merged_by_name: &'static [&'static str],
    pub concatenated: &'static [&'static str],
}

#[derive(Debug, Eq, PartialEq)]
pub struct FragmentConflict {
    pub key: String,
    pub files: Vec<PathBuf>,
}

impl fmt::Display for FragmentConflict {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let files = self
            .files
            .iter()
            .map(|file| file.display().to_string())
            .collect::<Vec<_>>()
            .join(", ");
        write!(formatter, "{} is set in {files}", self.key)
    }
}

#[derive(Debug, Error)]
pub enum FragmentError {
    #[error("configuration directory {path} has the wrong owner or is group or world writable")]
    InsecureDirectory { path: PathBuf },
    #[error("could not read configuration directory {path}")]
    Read {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("configuration fragments conflict: {}", render(.conflicts))]
    Conflicts { conflicts: Vec<FragmentConflict> },
    #[error("configuration directory {directory} holds unrecognised entries: {}", render_entries(.entries))]
    Unrecognised {
        directory: PathBuf,
        entries: Vec<PathBuf>,
    },
    #[error("configuration fragments disagree on apiVersion")]
    MixedApiVersions,
}

fn render_entries(entries: &[PathBuf]) -> String {
    entries
        .iter()
        .map(|entry| entry.display().to_string())
        .collect::<Vec<_>>()
        .join(", ")
}

fn render(conflicts: &[FragmentConflict]) -> String {
    conflicts
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("; ")
}

pub fn scan_directory(
    directory: &Path,
    expected_uid: u32,
    extension: &str,
) -> Result<Vec<PathBuf>, FragmentError> {
    let [paths] = scan_entries(directory, expected_uid, [extension], Selection::Matching)?;
    Ok(paths)
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub enum Selection {
    Strict,
    Matching,
    VisibleMatching,
}

pub fn scan_entries<const N: usize>(
    directory: &Path,
    expected_uid: u32,
    extensions: [&str; N],
    selection: Selection,
) -> Result<[Vec<PathBuf>; N], FragmentError> {
    let read = |source| FragmentError::Read {
        path: directory.to_path_buf(),
        source,
    };
    let metadata = std::fs::symlink_metadata(directory).map_err(read)?;
    if metadata.uid() != expected_uid || metadata.permissions().mode() & 0o022 != 0 {
        return Err(FragmentError::InsecureDirectory {
            path: directory.to_path_buf(),
        });
    }
    let mut groups = extensions.map(|_| Vec::new());
    let mut unrecognised = Vec::new();
    for entry in std::fs::read_dir(directory).map_err(read)? {
        let entry = entry.map_err(read)?;
        if selection == Selection::VisibleMatching
            && entry.file_name().as_encoded_bytes().starts_with(b".")
        {
            continue;
        }
        let path = entry.path();
        let slot = path.extension().and_then(|candidate| {
            extensions
                .iter()
                .position(|extension| candidate == *extension)
        });
        match slot {
            Some(slot) => groups[slot].push(path),
            None => match selection {
                Selection::Strict => unrecognised.push(path),
                Selection::Matching | Selection::VisibleMatching => {}
            },
        }
    }
    if !unrecognised.is_empty() {
        unrecognised.sort();
        return Err(FragmentError::Unrecognised {
            directory: directory.to_path_buf(),
            entries: unrecognised,
        });
    }
    for paths in &mut groups {
        paths.sort();
    }
    Ok(groups)
}

pub fn merge(
    fragments: Vec<(PathBuf, Mapping)>,
    rules: &MergeRules,
) -> Result<Mapping, FragmentError> {
    let (merged, refusal) = merge_reporting(fragments, rules);
    refusal.map_or(Ok(merged), Err)
}

pub fn merge_reporting(
    fragments: Vec<(PathBuf, Mapping)>,
    rules: &MergeRules,
) -> (Mapping, Option<FragmentError>) {
    let mut merged = Mapping::new();
    let mut owners = BTreeMap::<String, Vec<PathBuf>>::new();
    let mut versions = BTreeSet::new();
    for (path, fragment) in fragments {
        for (key, value) in fragment {
            let name = key.as_str().unwrap_or_default().to_owned();
            if name == "apiVersion" {
                versions.insert(serde_yaml::to_string(&value).unwrap_or_default());
                merged.insert(key, value);
                continue;
            }
            let by_name = rules.merged_by_name.contains(&name.as_str());
            let collection = by_name || rules.concatenated.contains(&name.as_str());
            match (merged.get_mut(&key), value) {
                (Some(Value::Sequence(into)), Value::Sequence(from)) if collection => {
                    into.extend(from);
                }
                (Some(Value::Mapping(into)), Value::Mapping(from)) if by_name => {
                    for (entry, entry_value) in from {
                        let owner = format!("{name}.{}", entry.as_str().unwrap_or_default());
                        owners.entry(owner).or_default().push(path.clone());
                        into.insert(entry, entry_value);
                    }
                }
                (None, value) => {
                    if let (true, Value::Mapping(entries)) = (by_name, &value) {
                        for entry in entries.keys() {
                            let owner = format!("{name}.{}", entry.as_str().unwrap_or_default());
                            owners.entry(owner).or_default().push(path.clone());
                        }
                    }
                    owners.entry(name).or_default().push(path.clone());
                    merged.insert(key, value);
                }
                (Some(_), _) => {
                    owners.entry(name).or_default().push(path.clone());
                }
            }
        }
    }
    let conflicts = owners
        .into_iter()
        .filter(|(_, files)| files.len() > 1)
        .map(|(key, files)| FragmentConflict { key, files })
        .collect::<Vec<_>>();
    let refusal = if conflicts.is_empty() {
        (versions.len() > 1).then_some(FragmentError::MixedApiVersions)
    } else {
        Some(FragmentError::Conflicts { conflicts })
    };
    (merged, refusal)
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::{FragmentError, MergeRules, merge};

    const RULES: MergeRules = MergeRules {
        merged_by_name: &["principals"],
        concatenated: &["identities"],
    };

    fn fragment(name: &str, yaml: &str) -> (PathBuf, serde_yaml::Mapping) {
        (
            PathBuf::from(name),
            serde_yaml::from_str(yaml).expect("fragment parses"),
        )
    }

    #[test]
    fn collections_union_and_every_collision_is_reported_together() {
        let merged = merge(
            vec![
                fragment(
                    "a.yaml",
                    "principals: { isaac: {} }\nidentities: [1]\nsocketPath: /a",
                ),
                fragment("b.yaml", "principals: { simon: {} }\nidentities: [2]"),
            ],
            &RULES,
        )
        .expect("disjoint fragments merge");
        assert_eq!(
            merged["principals"]
                .as_mapping()
                .map(serde_yaml::Mapping::len),
            Some(2)
        );
        assert_eq!(merged["identities"].as_sequence().map(Vec::len), Some(2));

        let Err(FragmentError::Conflicts { conflicts }) = merge(
            vec![
                fragment("a.yaml", "principals: { isaac: {} }\nsocketPath: /a"),
                fragment("b.yaml", "principals: { isaac: {} }\nsocketPath: /b"),
                fragment("c.yaml", "identities: [1]"),
                fragment("d.yaml", "identities: {}"),
            ],
            &RULES,
        ) else {
            panic!("colliding fragments must not merge");
        };
        let keys = conflicts
            .iter()
            .map(|conflict| conflict.key.as_str())
            .collect::<Vec<_>>();
        assert_eq!(keys, ["identities", "principals.isaac", "socketPath"]);
    }

    #[test]
    fn the_result_does_not_depend_on_file_order() {
        let forward = merge(
            vec![
                fragment("a.yaml", "principals: { isaac: {} }"),
                fragment("b.yaml", "principals: { simon: {} }"),
            ],
            &RULES,
        )
        .expect("merges");
        let backward = merge(
            vec![
                fragment("b.yaml", "principals: { simon: {} }"),
                fragment("a.yaml", "principals: { isaac: {} }"),
            ],
            &RULES,
        )
        .expect("merges");
        let names = |merged: &serde_yaml::Mapping| {
            let mut names = merged["principals"]
                .as_mapping()
                .expect("map")
                .keys()
                .filter_map(|key| key.as_str().map(str::to_owned))
                .collect::<Vec<_>>();
            names.sort();
            names
        };
        assert_eq!(names(&forward), names(&backward));
    }
}
