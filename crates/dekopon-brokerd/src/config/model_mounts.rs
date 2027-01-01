use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
};

use dekopon_broker::ModelMounts;
use dekopon_broker_protocol::{ChatIds, FolderPath, aws::AwsTarget};
use dekopon_core::{SecretDrn, fragments, projection::Projection, yaml};
use serde::Deserialize;
use serde_yaml::{Mapping, Value};

use super::{
    ConfigError, Disposition, FRAGMENT_EXTENSION, HARD_MAX_CONFIG_BYTES, ResolvedConfig, absolute,
    read_config_source, read_owner_only, resolve_directory_projection,
};

#[derive(Deserialize)]
struct Settings {
    #[serde(rename = "apiVersion")]
    _version: fragments::GatewayApiVersion,
    models: BTreeMap<String, Value>,
    #[serde(default)]
    routes: BTreeMap<String, Value>,
}

#[derive(Deserialize)]
struct Folder {
    id: Option<String>,
    #[serde(default)]
    models: Vec<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Bedrock {
    model: String,
    region: String,
    login: Option<SecretDrn>,
    api_key_env: Option<String>,
    #[serde(rename = "timeoutMs")]
    _timeout: Option<serde::de::IgnoredAny>,
    #[serde(rename = "description")]
    _description: Option<serde::de::IgnoredAny>,
    #[serde(rename = "classes")]
    _classes: Option<serde::de::IgnoredAny>,
    #[serde(rename = "effort")]
    _effort: Option<serde::de::IgnoredAny>,
}

#[derive(Debug)]
pub(crate) struct Inputs {
    chats: ChatIds,
    models: BTreeMap<String, (AwsTarget, BTreeSet<FolderPath>)>,
}

impl Inputs {
    pub(crate) fn build(self) -> Result<ModelMounts, ConfigError> {
        ModelMounts::new(self.chats, self.models).map_err(ConfigError::ModelPolicy)
    }
}

async fn read(path: &Path, uid: u32) -> Result<Mapping, ConfigError> {
    let path = absolute(path)?;
    let (directory, owner) =
        fragments::gateway_source(&path, uid).map_err(|source| ConfigError::Read {
            path: path.clone(),
            source,
        })?;
    let projection = (directory && Projection::is_root(&path))
        .then(|| resolve_directory_projection(&path, uid))
        .transpose()?;
    let (source, owner) = match &projection {
        Some(mount) => (mount.target(), mount.owner()),
        None => (path.as_path(), owner),
    };
    let files = if directory {
        fragments::scan_directory(source, owner, FRAGMENT_EXTENSION)?
    } else {
        vec![path.clone()]
    };
    if files.is_empty() {
        return Err(ConfigError::EmptyConfigDirectory { path });
    }
    let mut parts = Vec::new();
    let mut problems = Vec::new();
    for file in files {
        let bytes = if directory {
            read_owner_only(&file, owner, HARD_MAX_CONFIG_BYTES).await?
        } else {
            read_config_source(&file, owner, HARD_MAX_CONFIG_BYTES).await?
        };
        match yaml::from_slice(&bytes) {
            Ok(mapping) => parts.push((file, mapping)),
            Err(error) => problems.push(ConfigError::refused(&file, error, None)),
        }
    }
    if let Some(projection) = projection {
        projection.confirm()?;
    }
    let (mapping, conflict) = fragments::merge_reporting(parts, &fragments::GATEWAY);
    problems.extend(conflict.map(ConfigError::from));
    if problems.is_empty() {
        Ok(mapping)
    } else {
        Err(ConfigError::MalformedFragments { problems })
    }
}

impl ResolvedConfig {
    pub(crate) async fn load_mounts(&mut self, path: &Path, uid: u32) -> Result<(), ConfigError> {
        let invalid = |problems| ConfigError::ModelMounts {
            path: path.to_owned(),
            problems,
        };
        let mapping = read(path, uid).await?;
        let mut settings: Settings = serde_yaml::from_value(Value::Mapping(mapping))
            .map_err(|error| invalid(vec![error.to_string()]))?;
        let mut problems = Vec::new();
        let mut models = BTreeMap::new();
        for (name, value) in &mut settings.models {
            if value.get("kind").and_then(Value::as_str) != Some("bedrock") {
                continue;
            }
            let mount = match fragments::model_mount(value) {
                Ok(mount) => mount,
                Err(error) => {
                    problems.push(format!("model {name:?}: {error}"));
                    continue;
                }
            };
            if let Some(fields) = value.as_mapping_mut() {
                fields.remove("kind");
            }
            let bedrock = match serde_yaml::from_value::<Bedrock>(std::mem::take(value)) {
                Ok(settings) => settings,
                Err(error) => {
                    problems.push(format!("model {name:?}: {error}"));
                    continue;
                }
            };
            let Some(login) = bedrock.login else { continue };
            if bedrock.api_key_env.is_some() {
                problems.push(format!("model {name:?}: choose login or apiKeyEnv"));
            }
            if !dekopon_model::bedrock::valid_region(&bedrock.region)
                || bedrock.model.trim().is_empty()
            {
                problems.push(format!("model {name:?}: invalid Bedrock region or model"));
            }
            let target = dekopon_model::bedrock::target(login, &bedrock.region, &bedrock.model);
            let paths = BTreeSet::from_iter(mount.then_some(FolderPath::Root));
            models.insert(name.clone(), (target, paths));
        }
        let mut ids = BTreeMap::new();
        for (name, value) in settings.routes {
            let path = match name.parse::<FolderPath>() {
                Ok(path) => path,
                Err(error) => {
                    problems.push(format!("{name}: {error}"));
                    continue;
                }
            };
            let folder = match serde_yaml::from_value::<Folder>(value) {
                Ok(folder) => folder,
                Err(error) => {
                    problems.push(format!("{path}: {error}"));
                    continue;
                }
            };
            for model in folder.models {
                if let Some((_, paths)) = models.get_mut(&model) {
                    paths.insert(path.clone());
                } else if !settings.models.contains_key(&model) {
                    problems.push(format!("{path}: unknown model {model:?}"));
                }
            }
            if let FolderPath::Chat(..) = path {
                ids.insert(path, folder.id);
            }
        }
        let chats = match ChatIds::read(ids.iter().map(|(path, id)| (path, id.as_deref()))) {
            Ok(chats) => chats,
            Err(errors) => {
                problems.extend(errors.into_iter().map(|e| e.to_string()));
                return Err(invalid(problems));
            }
        };
        if !problems.is_empty() {
            return Err(invalid(problems));
        }
        let mounts = models
            .iter()
            .map(|(name, (target, paths))| {
                (
                    name,
                    target,
                    paths.iter().map(ToString::to_string).collect::<Vec<_>>(),
                )
            })
            .collect::<Vec<_>>();
        let places = ids
            .iter()
            .map(|(path, id)| (path.to_string(), id))
            .collect::<Vec<_>>();
        let snapshot = serde_yaml::to_value((mounts, places))
            .map_err(|error| invalid(vec![error.to_string()]))?;
        self.snapshot
            .sources
            .insert("modelMounts".into(), (Disposition::Swap, snapshot));
        self.model_mounts = Some(Inputs { chats, models });
        Ok(())
    }
}
