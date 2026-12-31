use std::{
    collections::BTreeMap,
    fs, io,
    path::{Path, PathBuf},
};

use dekopon_core::{
    MAX_SKILL_FILE_BYTES, MAX_SKILL_RESOURCE_BYTES, MAX_SKILL_RESOURCE_DEPTH, MAX_SKILL_RESOURCES,
    MAX_SKILL_TOTAL_BYTES, SKILL_FILE_NAME, SkillId, SkillIdError,
};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::{
    Projection, ProjectionError, SkillMount, SourceError, SourceReader, SourceRefusal,
    source::Unchecked,
};

pub const MAX_SKILL_DESCRIPTION_BYTES: usize = 1024;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum SkillOpening {
    OnDemand,
    Open,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Skill {
    name: SkillId,
    #[serde(skip)]
    pub(super) opening: SkillOpening,
    description: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    license: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    compatibility: Option<String>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    metadata: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    allowed_tools: Option<String>,
    body: String,
    resources: Vec<SkillResource>,
    source: PathBuf,
    #[serde(skip)]
    file: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SkillResource {
    pub path: String,
    pub text: String,
}

impl Skill {
    #[must_use]
    pub fn is_open(&self) -> bool {
        match self.opening {
            SkillOpening::Open => true,
            SkillOpening::OnDemand => false,
        }
    }

    #[must_use]
    pub fn name(&self) -> &SkillId {
        &self.name
    }

    #[must_use]
    pub fn description(&self) -> &str {
        &self.description
    }

    #[must_use]
    pub fn body(&self) -> &str {
        &self.body
    }

    #[must_use]
    pub fn license(&self) -> Option<&str> {
        self.license.as_deref()
    }

    #[must_use]
    pub fn compatibility(&self) -> Option<&str> {
        self.compatibility.as_deref()
    }

    #[must_use]
    pub fn metadata(&self) -> &BTreeMap<String, String> {
        &self.metadata
    }

    #[must_use]
    pub fn allowed_tools(&self) -> Option<&str> {
        self.allowed_tools.as_deref()
    }

    #[must_use]
    pub fn resources(&self) -> &[SkillResource] {
        &self.resources
    }

    #[must_use]
    pub fn resource(&self, path: &str) -> Option<&SkillResource> {
        self.resources
            .binary_search_by(|resource| resource.path.as_str().cmp(path))
            .ok()
            .map(|index| &self.resources[index])
    }

    #[must_use]
    pub fn source(&self) -> &Path {
        &self.source
    }

    #[must_use]
    pub fn file(&self) -> &str {
        &self.file
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
struct FrontMatter {
    name: String,
    description: String,
    #[serde(default)]
    license: Option<String>,
    #[serde(default)]
    compatibility: Option<String>,
    #[serde(default)]
    metadata: BTreeMap<String, serde_yaml::Value>,
    #[serde(default)]
    allowed_tools: Option<String>,
}

pub fn load_skill(directory: impl AsRef<Path>) -> Result<Skill, SkillError> {
    load_skill_from(directory.as_ref(), &mut Unchecked)
}

#[derive(Clone, Copy)]
enum Tree<'a> {
    Plain,
    Projected(&'a Projection),
}

impl Tree<'_> {
    fn admit(self, path: &Path, metadata: &fs::Metadata) -> Result<(), SkillError> {
        match self {
            Self::Plain => Ok(()),
            Self::Projected(projection) if projection.admits(metadata) => Ok(()),
            Self::Projected(_) => Err(SkillError::InsecureProjection {
                path: path.to_path_buf(),
            }),
        }
    }

    fn admit_folder(
        self,
        path: &Path,
        metadata: &fs::Metadata,
        reader: &mut impl SourceReader,
    ) -> Result<(), SkillError> {
        match self {
            Self::Plain => reader
                .skill_folder(path, metadata)
                .map_err(|error| SkillError::source(path, error)),
            Self::Projected(_) => self.admit(path, metadata),
        }
    }
}

#[derive(Clone, Copy)]
struct Folder<'a> {
    declared: &'a Path,
    root: &'a Path,
    tree: Tree<'a>,
}

impl Folder<'_> {
    fn relative<'p>(&self, path: &'p Path) -> Result<&'p Path, SkillError> {
        path.strip_prefix(self.root)
            .map_err(|source| SkillError::OutsideRoot {
                path: path.to_path_buf(),
                source,
            })
    }
}

pub(super) fn load_skill_from(
    directory: &Path,
    reader: &mut impl SourceReader,
) -> Result<Skill, SkillError> {
    // A trailing separator makes symlink_metadata follow a projected entry past every check.
    let directory = directory.components().as_path();
    let metadata = fs::symlink_metadata(directory).map_err(|source| SkillError::Read {
        path: directory.to_path_buf(),
        source,
    })?;
    let mount = if metadata.file_type().is_symlink() {
        if !Projection::is_claimed(directory) {
            return Err(SkillError::Symlink {
                path: directory.to_path_buf(),
            });
        }
        SkillMount::Entry(directory)
    } else if metadata.is_dir() && Projection::is_root(directory) {
        SkillMount::Root(directory)
    } else {
        return load_tree(
            Folder {
                declared: directory,
                root: directory,
                tree: Tree::Plain,
            },
            reader,
        );
    };
    let refusal = |error| match error {
        ProjectionError::Untrusted { .. } => SkillError::InsecureProjection {
            path: directory.to_path_buf(),
        },
        ProjectionError::Switched { .. } => SkillError::ChangedDuringLoad {
            path: directory.to_path_buf(),
        },
        ProjectionError::Io { path, source } => SkillError::Read { path, source },
    };
    let projection = reader.skill_mount(mount).map_err(refusal)?;
    let skill = load_tree(
        Folder {
            declared: directory,
            root: projection.target(),
            tree: Tree::Projected(&projection),
        },
        reader,
    );
    projection.confirm().map_err(refusal)?;
    skill
}

fn load_tree(folder: Folder<'_>, reader: &mut impl SourceReader) -> Result<Skill, SkillError> {
    let Folder {
        declared,
        root: directory,
        tree,
    } = folder;
    let metadata = fs::symlink_metadata(directory).map_err(|source| SkillError::Read {
        path: directory.to_path_buf(),
        source,
    })?;
    if !metadata.is_dir() {
        return Err(SkillError::NotADirectory {
            path: directory.to_path_buf(),
        });
    }
    tree.admit_folder(directory, &metadata, reader)?;
    let directory_name = declared
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| SkillError::NotADirectory {
            path: declared.to_path_buf(),
        })?;

    let skill_file = directory.join(SKILL_FILE_NAME);
    let text = read_bounded_text(folder, &skill_file, MAX_SKILL_FILE_BYTES, reader)?;
    let (front_matter, body) = split_front_matter(&text, &skill_file)?;
    let front_matter = serde_yaml::from_str::<FrontMatter>(front_matter).map_err(|source| {
        SkillError::FrontMatter {
            path: skill_file.clone(),
            source,
        }
    })?;
    let name = front_matter
        .name
        .parse::<SkillId>()
        .map_err(|source| SkillError::InvalidName {
            path: skill_file.clone(),
            source,
        })?;
    if name.as_str() != directory_name {
        return Err(SkillError::NameMismatch {
            path: skill_file,
            name: name.to_string(),
            directory: directory_name.to_owned(),
        });
    }
    let description = front_matter.description.trim().to_owned();
    if description.is_empty() {
        return Err(SkillError::EmptyDescription { path: skill_file });
    }
    if description.len() > MAX_SKILL_DESCRIPTION_BYTES {
        return Err(SkillError::DescriptionTooLong {
            path: skill_file,
            length: description.len(),
            maximum: MAX_SKILL_DESCRIPTION_BYTES,
        });
    }
    let mut metadata = BTreeMap::new();
    for (key, value) in front_matter.metadata {
        let rendered = match value {
            serde_yaml::Value::String(text) => text,
            serde_yaml::Value::Bool(flag) => flag.to_string(),
            serde_yaml::Value::Number(number) => number.to_string(),
            serde_yaml::Value::Null => String::new(),
            serde_yaml::Value::Sequence(_) | serde_yaml::Value::Mapping(_) => {
                return Err(SkillError::MetadataValue {
                    path: skill_file,
                    key,
                });
            }
            serde_yaml::Value::Tagged(_) => {
                return Err(SkillError::MetadataValue {
                    path: skill_file,
                    key,
                });
            }
        };
        metadata.insert(key, rendered);
    }

    let mut resources = Vec::new();
    let mut total_bytes = 0_usize;
    collect_resources(
        folder,
        directory,
        0,
        &mut resources,
        &mut total_bytes,
        reader,
    )?;
    resources.sort_by(|left, right| left.path.cmp(&right.path));

    Ok(Skill {
        name,
        opening: SkillOpening::OnDemand,
        description,
        license: front_matter
            .license
            .filter(|value| !value.trim().is_empty()),
        compatibility: front_matter
            .compatibility
            .filter(|value| !value.trim().is_empty()),
        metadata,
        allowed_tools: front_matter
            .allowed_tools
            .filter(|value| !value.trim().is_empty()),
        body: body.trim().to_owned(),
        resources,
        source: declared.to_path_buf(),
        file: text,
    })
}

fn split_front_matter<'a>(text: &'a str, path: &Path) -> Result<(&'a str, &'a str), SkillError> {
    let mut lines = text.split_inclusive('\n');
    let Some(first) = lines.next() else {
        return Err(SkillError::MissingFrontMatter {
            path: path.to_path_buf(),
        });
    };
    if first.trim_end_matches(['\r', '\n']) != "---" {
        return Err(SkillError::MissingFrontMatter {
            path: path.to_path_buf(),
        });
    }
    let mut offset = first.len();
    for line in lines {
        if line.trim_end_matches(['\r', '\n']) == "---" {
            let front_matter = &text[first.len()..offset];
            let body = &text[offset + line.len()..];
            return Ok((front_matter, body));
        }
        offset += line.len();
    }
    Err(SkillError::UnterminatedFrontMatter {
        path: path.to_path_buf(),
    })
}

fn collect_resources(
    folder: Folder<'_>,
    directory: &Path,
    depth: usize,
    resources: &mut Vec<SkillResource>,
    total_bytes: &mut usize,
    reader: &mut impl SourceReader,
) -> Result<(), SkillError> {
    let Folder { root, tree, .. } = folder;
    let mut entries = fs::read_dir(directory)
        .map_err(|source| SkillError::Read {
            path: directory.to_path_buf(),
            source,
        })?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|source| SkillError::Read {
            path: directory.to_path_buf(),
            source,
        })?;
    entries.sort_by_key(fs::DirEntry::file_name);
    for entry in entries {
        let path = entry.path();
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            return Err(SkillError::NameNotUtf8 { path });
        };
        if name.starts_with('.') {
            continue;
        }
        let metadata = entry.metadata().map_err(|source| SkillError::Read {
            path: path.clone(),
            source,
        })?;
        if metadata.file_type().is_symlink() {
            return Err(SkillError::Symlink { path });
        }
        if metadata.is_dir() {
            tree.admit_folder(&path, &metadata, reader)?;
            if depth + 1 > MAX_SKILL_RESOURCE_DEPTH {
                return Err(SkillError::TooDeep {
                    path,
                    maximum: MAX_SKILL_RESOURCE_DEPTH,
                });
            }
            collect_resources(folder, &path, depth + 1, resources, total_bytes, reader)?;
            continue;
        }
        if !metadata.is_file() {
            return Err(SkillError::NotRegular { path });
        }
        if depth == 0 && name == SKILL_FILE_NAME {
            continue;
        }
        if resources.len() == MAX_SKILL_RESOURCES {
            return Err(SkillError::TooManyResources {
                path: root.to_path_buf(),
                maximum: MAX_SKILL_RESOURCES,
            });
        }
        let text = read_bounded_text(folder, &path, MAX_SKILL_RESOURCE_BYTES, reader)?;
        *total_bytes = total_bytes.saturating_add(text.len());
        if *total_bytes > MAX_SKILL_TOTAL_BYTES {
            return Err(SkillError::ResourcesTooLarge {
                path: root.to_path_buf(),
                maximum: MAX_SKILL_TOTAL_BYTES,
            });
        }
        let relative = folder
            .relative(&path)?
            .components()
            .map(|component| component.as_os_str().to_string_lossy().into_owned())
            .collect::<Vec<_>>()
            .join("/");
        resources.push(SkillResource {
            path: relative,
            text,
        });
    }
    Ok(())
}

fn read_bounded_text(
    folder: Folder<'_>,
    path: &Path,
    maximum: usize,
    reader: &mut impl SourceReader,
) -> Result<String, SkillError> {
    let metadata = fs::symlink_metadata(path).map_err(|source| SkillError::Read {
        path: path.to_path_buf(),
        source,
    })?;
    if metadata.file_type().is_symlink() {
        return Err(SkillError::Symlink {
            path: path.to_path_buf(),
        });
    }
    folder.tree.admit(path, &metadata)?;
    if !metadata.is_file() {
        return Err(SkillError::NotRegular {
            path: path.to_path_buf(),
        });
    }
    let length = usize::try_from(metadata.len()).unwrap_or(usize::MAX);
    if length > maximum {
        return Err(SkillError::TooLarge {
            path: path.to_path_buf(),
            length,
            maximum,
        });
    }
    let bytes = reader
        .read(&folder.declared.join(folder.relative(path)?), path)
        .map_err(|error| SkillError::source(path, error))?;
    // The metadata length is only a hint a concurrent writer can outrun, so the length actually
    // read is what's enforced.
    if bytes.len() > maximum {
        return Err(SkillError::TooLarge {
            path: path.to_path_buf(),
            length: bytes.len(),
            maximum,
        });
    }
    String::from_utf8(bytes).map_err(|source| SkillError::NotUtf8 {
        path: path.to_path_buf(),
        source,
    })
}

#[derive(Debug, Error)]
pub enum SkillError {
    #[error("skill path is not a directory: {path}")]
    NotADirectory { path: PathBuf },
    #[error("could not read skill file {path}")]
    Read {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("refused a skill source: {0}")]
    Refused(#[source] SourceRefusal),
    #[error("skill file {path} is {length} bytes; the maximum is {maximum}")]
    TooLarge {
        path: PathBuf,
        length: usize,
        maximum: usize,
    },
    #[error("skill file {path} is not UTF-8 text")]
    NotUtf8 {
        path: PathBuf,
        #[source]
        source: std::string::FromUtf8Error,
    },
    #[error("skill file name {path} is not UTF-8")]
    NameNotUtf8 { path: PathBuf },
    #[error("skill file {path} is outside the skill directory it was read from")]
    OutsideRoot {
        path: PathBuf,
        #[source]
        source: std::path::StripPrefixError,
    },
    #[error("skill path {path} is a symbolic link, which a skill directory may not contain")]
    Symlink { path: PathBuf },
    #[error("skill path {path} is not a trusted read-only projection")]
    InsecureProjection { path: PathBuf },
    #[error("skill projection {path} switched generations while it was read")]
    ChangedDuringLoad { path: PathBuf },
    #[error("skill path {path} is neither a regular file nor a directory")]
    NotRegular { path: PathBuf },
    #[error("skill directory {path} is nested deeper than {maximum} levels")]
    TooDeep { path: PathBuf, maximum: usize },
    #[error("skill {path} has more than {maximum} supporting files")]
    TooManyResources { path: PathBuf, maximum: usize },
    #[error("skill {path} has more than {maximum} bytes of supporting files")]
    ResourcesTooLarge { path: PathBuf, maximum: usize },
    #[error("{path} must begin with YAML front matter between `---` lines")]
    MissingFrontMatter { path: PathBuf },
    #[error("{path} opens YAML front matter with `---` but never closes it")]
    UnterminatedFrontMatter { path: PathBuf },
    #[error("{path}: invalid skill front matter: {source}")]
    FrontMatter {
        path: PathBuf,
        #[source]
        source: serde_yaml::Error,
    },
    #[error("{path}: invalid skill name: {source}")]
    InvalidName {
        path: PathBuf,
        #[source]
        source: SkillIdError,
    },
    #[error("{path}: skill name {name:?} must equal its directory name {directory:?}")]
    NameMismatch {
        path: PathBuf,
        name: String,
        directory: String,
    },
    #[error("{path}: skill description must not be empty")]
    EmptyDescription { path: PathBuf },
    #[error("{path}: skill description is {length} bytes; the maximum is {maximum}")]
    DescriptionTooLong {
        path: PathBuf,
        length: usize,
        maximum: usize,
    },
    #[error("{path}: skill metadata {key:?} must be a scalar value")]
    MetadataValue { path: PathBuf, key: String },
}

impl SkillError {
    fn source(path: &Path, error: SourceError) -> Self {
        match error {
            SourceError::Read(source) => Self::Read {
                path: path.to_path_buf(),
                source,
            },
            SourceError::Refused(refusal) => Self::Refused(refusal),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{fs, path::Path};

    use std::os::unix::fs::{PermissionsExt as _, symlink};

    use super::{
        MAX_SKILL_DESCRIPTION_BYTES, MAX_SKILL_FILE_BYTES, MAX_SKILL_RESOURCES, SKILL_FILE_NAME,
        SkillError, load_skill, load_skill_from,
    };
    use crate::{
        Projection, ProjectionError, SkillMount, SourceError, SourceReader, source::Unchecked,
    };

    struct Mounted<F>(F);

    impl<F: FnMut(SkillMount<'_>) -> Result<Projection, ProjectionError>> SourceReader for Mounted<F> {
        fn yaml_files(&mut self, folder: &Path) -> Result<Vec<std::path::PathBuf>, SourceError> {
            Unchecked.yaml_files(folder)
        }

        fn read(&mut self, file: &Path, at: &Path) -> Result<Vec<u8>, SourceError> {
            Unchecked.read(file, at)
        }

        fn skill_folder(
            &mut self,
            folder: &Path,
            metadata: &fs::Metadata,
        ) -> Result<(), SourceError> {
            Unchecked.skill_folder(folder, metadata)
        }

        fn skill_mount(&mut self, mount: SkillMount<'_>) -> Result<Projection, ProjectionError> {
            (self.0)(mount)
        }
    }

    fn load_skill_with(
        directory: &Path,
        trust: impl FnMut(SkillMount<'_>) -> Result<Projection, ProjectionError>,
    ) -> Result<super::Skill, SkillError> {
        load_skill_from(directory, &mut Mounted(trust))
    }

    fn uid() -> u32 {
        rustix::process::geteuid().as_raw()
    }

    const SKILL: &str = "---\nname: pull-request-review\ndescription: Use when reviewing a pull request; covers what to read and how to comment.\nlicense: MIT\nmetadata:\n  author: dekopon\n  version: 2\n---\n\n# Pull request review\n\nRead the diff before commenting.\n";

    fn write_skill(root: &Path, name: &str, contents: &str) -> std::path::PathBuf {
        let directory = root.join(name);
        fs::create_dir_all(&directory).expect("skill directory");
        fs::write(directory.join(SKILL_FILE_NAME), contents).expect("skill file");
        directory
    }

    #[test]
    fn loads_front_matter_body_and_sorted_resources() {
        let root = tempfile::tempdir().expect("temporary directory");
        let directory = write_skill(root.path(), "pull-request-review", SKILL);
        fs::create_dir_all(directory.join("references")).expect("references directory");
        fs::write(
            directory.join("references/checklist.md"),
            "- read the tests\n",
        )
        .expect("resource");
        fs::write(directory.join("README.md"), "about\n").expect("resource");
        fs::write(directory.join(".hidden"), "ignored\n").expect("hidden file");

        let skill = load_skill(&directory).expect("valid skill loads");

        assert_eq!(skill.name().as_str(), "pull-request-review");
        assert_eq!(
            skill.description(),
            "Use when reviewing a pull request; covers what to read and how to comment."
        );
        assert_eq!(skill.license(), Some("MIT"));
        assert_eq!(skill.metadata()["author"], "dekopon");
        assert_eq!(skill.metadata()["version"], "2");
        assert!(skill.body().starts_with("# Pull request review"));
        assert_eq!(
            skill
                .resources()
                .iter()
                .map(|resource| resource.path.as_str())
                .collect::<Vec<_>>(),
            ["README.md", "references/checklist.md"]
        );
        assert_eq!(
            skill
                .resource("references/checklist.md")
                .map(|resource| resource.text.as_str()),
            Some("- read the tests\n")
        );
        assert!(
            skill.resource("SKILL.md").is_none(),
            "the skill file is not a resource"
        );
        assert!(skill.resource(".hidden").is_none());
        assert_eq!(skill.source(), directory);
    }

    const PROJECTED: &str =
        "---\nname: pull-request-review\ndescription: Use when reviewing a pull request.\n---\n";

    fn generation(root: &Path, name: &str, body: &str, resources: &[(&str, &str)]) {
        write_generation(
            &root.join(name).join("pull-request-review"),
            body,
            resources,
        );
    }

    fn write_generation(directory: &Path, body: &str, resources: &[(&str, &str)]) {
        fs::create_dir_all(directory).expect("generation directory");
        fs::write(
            directory.join(SKILL_FILE_NAME),
            format!("{PROJECTED}{body}\n"),
        )
        .expect("projected skill file");
        for (path, text) in resources {
            let path = directory.join(path);
            fs::create_dir_all(path.parent().expect("resource parent")).expect("resource parent");
            fs::write(path, text).expect("projected resource");
        }
    }

    fn publish(root: &Path, name: &str) {
        symlink(name, root.join("..data_tmp")).expect("next data link");
        fs::rename(root.join("..data_tmp"), root.join("..data")).expect("atomic data swap");
    }

    fn atomic_writer_mount() -> (tempfile::TempDir, std::path::PathBuf) {
        let root = tempfile::tempdir().expect("temporary directory");
        generation(
            root.path(),
            "..2026_10_16_20_00_00.1",
            "first",
            &[("references/checklist.md", "- read the tests\n")],
        );
        publish(root.path(), "..2026_10_16_20_00_00.1");
        let entry = root.path().join("pull-request-review");
        symlink("..data/pull-request-review", &entry).expect("entry link");
        (root, entry)
    }

    fn configmap_root() -> (tempfile::TempDir, std::path::PathBuf) {
        let mount = tempfile::tempdir().expect("temporary directory");
        let root = mount.path().join("pull-request-review");
        write_generation(
            &root.join("..2026_10_16_20_00_00.1"),
            "first",
            &[
                ("checklist.md", "- read the tests\n"),
                ("references/review.md", "- name the line\n"),
            ],
        );
        publish(&root, "..2026_10_16_20_00_00.1");
        for key in [SKILL_FILE_NAME, "checklist.md", "references"] {
            symlink(format!("..data/{key}"), root.join(key)).expect("key link");
        }
        (mount, root)
    }

    fn verify(
        mount: SkillMount<'_>,
        uid: u32,
        read_only: bool,
    ) -> Result<Projection, ProjectionError> {
        mount.resolve(uid, |_| Ok(read_only))
    }

    #[test]
    fn a_whole_configmap_root_loads_through_its_data_generation() {
        let (_mount, root) = configmap_root();

        let skill = load_projected(&root, uid(), true)
            .expect("a read-only ConfigMap root owned by this uid loads");

        assert_eq!(skill.name().as_str(), "pull-request-review");
        assert_eq!(skill.body(), "first");
        assert_eq!(
            skill
                .resources()
                .iter()
                .map(|resource| (resource.path.as_str(), resource.text.as_str()))
                .collect::<Vec<_>>(),
            [
                ("checklist.md", "- read the tests\n"),
                ("references/review.md", "- name the line\n"),
            ]
        );
        assert_eq!(skill.source(), root);
    }

    #[test]
    fn a_whole_configmap_root_on_a_writable_mount_owned_by_another_uid_or_escaping_is_refused() {
        let (_mount, root) = configmap_root();
        let uid = uid();
        for (owner, read_only) in [(uid, false), (uid.wrapping_add(1), true)] {
            assert!(matches!(
                load_projected(&root, owner, read_only),
                Err(SkillError::InsecureProjection { path }) if path == root
            ));
        }
        assert!(matches!(
            load_skill(&root),
            Err(SkillError::InsecureProjection { path }) if path == root
        ));

        let generation = root.join("..2026_10_16_20_00_00.1");
        fs::set_permissions(&generation, fs::Permissions::from_mode(0o777))
            .expect("writable generation");
        assert!(matches!(
            load_projected(&root, uid, true),
            Err(SkillError::InsecureProjection { .. })
        ));
        fs::set_permissions(&generation, fs::Permissions::from_mode(0o755))
            .expect("generation mode");

        let outside = tempfile::tempdir().expect("outside directory");
        write_generation(outside.path(), "outside", &[]);
        fs::remove_file(root.join("..data")).expect("data link");
        symlink(outside.path(), root.join("..data")).expect("data escape");
        assert!(matches!(
            load_projected(&root, uid, true),
            Err(SkillError::InsecureProjection { path }) if path == root
        ));
    }

    #[test]
    fn a_whole_configmap_root_loads_its_next_generation_and_refuses_a_mid_read_switch() {
        let (_mount, root) = configmap_root();
        let uid = uid();
        write_generation(&root.join("..2026_10_16_20_05_00.2"), "second", &[]);
        publish(&root, "..2026_10_16_20_05_00.2");
        let skill = load_projected(&root, uid, true).expect("second generation loads");
        assert_eq!(skill.body(), "second");
        assert!(skill.resources().is_empty());

        write_generation(&root.join("..2026_10_16_20_10_00.3"), "third", &[]);
        let error = load_skill_with(&root, |mount| {
            let projection = verify(mount, uid, true);
            publish(&root, "..2026_10_16_20_10_00.3");
            projection
        })
        .expect_err("a generation switch during the read is not one skill");
        assert!(
            matches!(&error, SkillError::ChangedDuringLoad { path } if *path == root),
            "{error}"
        );
    }

    fn load_projected(entry: &Path, uid: u32, read_only: bool) -> Result<super::Skill, SkillError> {
        load_skill_with(entry, |mount| verify(mount, uid, read_only))
    }

    #[test]
    fn load_skill_takes_the_root_and_entry_constructors_on_a_read_only_mount() {
        let (_mount, root) = configmap_root();
        let (_root, entry) = atomic_writer_mount();
        for declared in [&root, &entry] {
            let skill = load_projected(declared, uid(), true)
                .expect("a read-only projection owned by this uid loads");
            assert_eq!(skill.body(), "first");
            assert_eq!(skill.source(), declared);
        }
    }

    #[test]
    fn an_atomic_writer_projection_loads_through_its_data_generation() {
        let (_root, entry) = atomic_writer_mount();

        let skill = load_projected(&entry, uid(), true)
            .expect("a read-only projection owned by this uid loads");

        assert_eq!(skill.name().as_str(), "pull-request-review");
        assert_eq!(skill.body(), "first");
        assert_eq!(
            skill
                .resource("references/checklist.md")
                .map(|resource| resource.text.as_str()),
            Some("- read the tests\n")
        );
        assert_eq!(skill.source(), entry);
    }

    #[test]
    fn a_live_skill_edit_loads_the_next_generation_and_a_mid_read_switch_refuses() {
        let (root, entry) = atomic_writer_mount();
        let uid = uid();
        assert_eq!(
            load_projected(&entry, uid, true).expect("first").body(),
            "first"
        );

        generation(
            root.path(),
            "..2026_10_16_20_05_00.2",
            "second",
            &[("references/new.md", "added\n")],
        );
        publish(root.path(), "..2026_10_16_20_05_00.2");
        let skill = load_projected(&entry, uid, true).expect("second generation loads");
        assert_eq!(skill.body(), "second");
        assert_eq!(
            skill
                .resources()
                .iter()
                .map(|resource| resource.path.as_str())
                .collect::<Vec<_>>(),
            ["references/new.md"]
        );

        generation(root.path(), "..2026_10_16_20_10_00.3", "third", &[]);
        let error = load_skill_with(&entry, |mount| {
            let projection = verify(mount, uid, true);
            publish(root.path(), "..2026_10_16_20_10_00.3");
            projection
        })
        .expect_err("a generation switch during the read is not one skill");
        assert!(
            matches!(&error, SkillError::ChangedDuringLoad { path } if *path == entry),
            "{error}"
        );
    }

    #[test]
    fn a_projection_link_that_leaves_the_mount_is_refused() {
        let (root, entry) = atomic_writer_mount();
        let uid = uid();
        let outside = tempfile::tempdir().expect("outside directory");
        generation(outside.path(), "skills", "outside", &[]);

        fs::remove_file(&entry).expect("entry link");
        symlink(outside.path().join("skills/pull-request-review"), &entry).expect("escape");
        assert!(matches!(
            load_projected(&entry, uid, true),
            Err(SkillError::InsecureProjection { .. })
        ));

        fs::remove_file(&entry).expect("escape link");
        symlink("..data/pull-request-review", &entry).expect("entry link");
        fs::remove_file(root.path().join("..data")).expect("data link");
        symlink(outside.path().join("skills"), root.path().join("..data")).expect("data escape");
        assert!(matches!(
            load_projected(&entry, uid, true),
            Err(SkillError::InsecureProjection { .. })
        ));

        publish(root.path(), "..2026_10_16_20_00_00.1");
        let leak = root
            .path()
            .join("..2026_10_16_20_00_00.1/pull-request-review/references/leak.md");
        symlink(
            outside.path().join("skills/pull-request-review/SKILL.md"),
            &leak,
        )
        .expect("nested link");
        assert!(matches!(
            load_projected(&entry, uid, true),
            Err(SkillError::Symlink { path }) if path.ends_with("references/leak.md")
        ));
    }

    #[test]
    fn a_writable_projection_is_refused() {
        let (root, entry) = atomic_writer_mount();
        let uid = uid();
        assert!(matches!(
            load_projected(&entry, uid, false),
            Err(SkillError::InsecureProjection { .. })
        ));

        let resource = root
            .path()
            .join("..2026_10_16_20_00_00.1/pull-request-review/references/checklist.md");
        fs::set_permissions(&resource, fs::Permissions::from_mode(0o666)).expect("writable file");
        assert!(matches!(
            load_projected(&entry, uid, true),
            Err(SkillError::InsecureProjection { path }) if path == resource
        ));
        fs::set_permissions(&resource, fs::Permissions::from_mode(0o444)).expect("read-only file");

        let generation = root.path().join("..2026_10_16_20_00_00.1");
        fs::set_permissions(&generation, fs::Permissions::from_mode(0o777))
            .expect("writable generation");
        assert!(matches!(
            load_projected(&entry, uid, true),
            Err(SkillError::InsecureProjection { .. })
        ));
    }

    #[test]
    fn load_skill_refuses_an_atomic_writer_layout_on_a_writable_mount() {
        let (_root, entry) = atomic_writer_mount();
        assert!(matches!(
            load_skill(&entry),
            Err(SkillError::InsecureProjection { path }) if path == entry
        ));
    }

    #[test]
    fn a_trailing_separator_takes_the_projection_path() {
        let (_root, entry) = atomic_writer_mount();
        for suffix in ["/", "/."] {
            let mut spelled = entry.clone().into_os_string();
            spelled.push(suffix);
            let spelled = std::path::PathBuf::from(spelled);

            assert!(matches!(
                load_skill(&spelled),
                Err(SkillError::InsecureProjection { path }) if path == entry
            ));
            let skill = load_projected(&spelled, uid(), true).expect("read-only projection loads");
            assert_eq!(skill.source(), entry);
        }
    }

    #[test]
    fn a_projection_owned_by_another_uid_is_refused() {
        let (_root, entry) = atomic_writer_mount();
        let foreign = uid().wrapping_add(1);
        assert!(matches!(
            load_projected(&entry, foreign, true),
            Err(SkillError::InsecureProjection { .. })
        ));
    }

    #[test]
    fn a_symlinked_skill_directory_outside_a_projection_is_refused() {
        let root = tempfile::tempdir().expect("temporary directory");
        let real = write_skill(root.path(), "real", SKILL);
        let linked = root.path().join("pull-request-review");
        symlink(&real, &linked).expect("directory link");
        assert!(matches!(
            load_skill(&linked),
            Err(SkillError::Symlink { path }) if path == linked
        ));
    }

    #[test]
    fn the_name_must_match_the_directory() {
        let root = tempfile::tempdir().expect("temporary directory");
        let directory = write_skill(root.path(), "renamed", SKILL);

        let error = load_skill(&directory).expect_err("a mismatched name is refused");
        assert!(
            matches!(&error, SkillError::NameMismatch { name, directory, .. }
                if name == "pull-request-review" && directory == "renamed"),
            "{error}"
        );
    }

    #[test]
    fn front_matter_is_strict_and_bounded() {
        let root = tempfile::tempdir().expect("temporary directory");

        let unknown = write_skill(
            root.path(),
            "unknown-key",
            "---\nname: unknown-key\ndescription: x\nauthor: me\n---\nbody\n",
        );
        assert!(matches!(
            load_skill(&unknown),
            Err(SkillError::FrontMatter { .. })
        ));

        let missing = write_skill(root.path(), "no-front-matter", "# just markdown\n");
        assert!(matches!(
            load_skill(&missing),
            Err(SkillError::MissingFrontMatter { .. })
        ));

        let open = write_skill(root.path(), "open", "---\nname: open\ndescription: x\n");
        assert!(matches!(
            load_skill(&open),
            Err(SkillError::UnterminatedFrontMatter { .. })
        ));

        let blank = write_skill(
            root.path(),
            "blank",
            "---\nname: blank\ndescription: '  '\n---\n",
        );
        assert!(matches!(
            load_skill(&blank),
            Err(SkillError::EmptyDescription { .. })
        ));

        let long = format!(
            "---\nname: long\ndescription: {}\n---\n",
            "d".repeat(MAX_SKILL_DESCRIPTION_BYTES + 1)
        );
        let long = write_skill(root.path(), "long", &long);
        assert!(matches!(
            load_skill(&long),
            Err(SkillError::DescriptionTooLong { .. })
        ));

        let bad_name = write_skill(
            root.path(),
            "Bad_Name",
            "---\nname: Bad_Name\ndescription: x\n---\n",
        );
        assert!(matches!(
            load_skill(&bad_name),
            Err(SkillError::InvalidName { .. })
        ));

        let nested = write_skill(
            root.path(),
            "nested",
            "---\nname: nested\ndescription: x\nmetadata:\n  tags: [a, b]\n---\n",
        );
        assert!(matches!(
            load_skill(&nested),
            Err(SkillError::MetadataValue { key, .. }) if key == "tags"
        ));
    }

    #[test]
    fn oversized_and_non_text_files_are_refused_before_they_reach_a_prompt() {
        let root = tempfile::tempdir().expect("temporary directory");
        let huge = format!(
            "---\nname: huge\ndescription: x\n---\n{}",
            "x".repeat(MAX_SKILL_FILE_BYTES)
        );
        let huge = write_skill(root.path(), "huge", &huge);
        assert!(matches!(
            load_skill(&huge),
            Err(SkillError::TooLarge { .. })
        ));

        let binary = write_skill(
            root.path(),
            "binary",
            "---\nname: binary\ndescription: x\n---\n",
        );
        fs::write(binary.join("blob.bin"), [0xff, 0xfe, 0x00]).expect("binary resource");
        assert!(matches!(
            load_skill(&binary),
            Err(SkillError::NotUtf8 { .. })
        ));

        let many = write_skill(
            root.path(),
            "many",
            "---\nname: many\ndescription: x\n---\n",
        );
        for index in 0..=MAX_SKILL_RESOURCES {
            fs::write(many.join(format!("file-{index:03}.md")), "x").expect("resource");
        }
        assert!(matches!(
            load_skill(&many),
            Err(SkillError::TooManyResources { .. })
        ));
    }

    #[cfg(unix)]
    #[test]
    fn symbolic_links_are_refused_rather_than_followed() {
        let root = tempfile::tempdir().expect("temporary directory");
        let directory = write_skill(
            root.path(),
            "linked",
            "---\nname: linked\ndescription: x\n---\n",
        );
        let outside = root.path().join("outside.md");
        fs::write(&outside, "secret\n").expect("outside file");
        std::os::unix::fs::symlink(&outside, directory.join("escape.md")).expect("symlink");

        assert!(matches!(
            load_skill(&directory),
            Err(SkillError::Symlink { .. })
        ));
    }

    #[test]
    fn a_plain_directory_whose_skill_file_is_a_symlink_is_refused() {
        let root = tempfile::tempdir().expect("temporary directory");
        let outside = write_skill(root.path(), "outside", SKILL);
        let directory = root.path().join("pull-request-review");
        fs::create_dir(&directory).expect("skill directory");
        symlink(
            outside.join(SKILL_FILE_NAME),
            directory.join(SKILL_FILE_NAME),
        )
        .expect("symlink");

        assert!(matches!(
            load_skill(&directory),
            Err(SkillError::Symlink { path }) if path == directory.join(SKILL_FILE_NAME)
        ));
    }

    #[test]
    fn a_missing_directory_names_itself() {
        let root = tempfile::tempdir().expect("temporary directory");
        let error = load_skill(root.path().join("absent")).expect_err("absent skill is refused");
        assert!(matches!(&error, SkillError::Read { path, .. } if path.ends_with("absent")));

        let file = root.path().join("file");
        fs::write(&file, "x").expect("plain file");
        assert!(matches!(
            load_skill(&file),
            Err(SkillError::NotADirectory { .. })
        ));
    }

    #[test]
    fn crlf_front_matter_loads() {
        let root = tempfile::tempdir().expect("temporary directory");
        let directory = write_skill(
            root.path(),
            "crlf",
            "---\r\nname: crlf\r\ndescription: Windows authored\r\n---\r\nbody\r\n",
        );
        let skill = load_skill(&directory).expect("CRLF skill loads");
        assert_eq!(skill.description(), "Windows authored");
        assert_eq!(skill.body(), "body");
    }
}
