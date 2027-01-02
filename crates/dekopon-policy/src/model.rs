use super::{
    ACTION_TYPE, Authorizer, Context, Decision, Entities, EntityTypeName, EntityUid, MAX_POLICIES,
    MAX_POLICY_BYTES, PRINCIPAL_TYPE, PolicyBuildError, PolicySet, PrincipalId, RequestError,
    entity_type_name, entity_uid, json,
};

// A general permit in the operator's policy must never substitute for a mount.
#[derive(Debug)]
pub struct ModelPolicy {
    authorizer: Authorizer,
    principal: EntityTypeName,
    action: EntityUid,
    model: EntityTypeName,
    permits: PolicySet,
}

impl ModelPolicy {
    pub fn new<'a>(
        mounts: impl Iterator<Item = (&'a str, String)>,
    ) -> Result<Self, PolicyBuildError> {
        let action = entity_uid(&entity_type_name(ACTION_TYPE)?, "model.use");
        let model = entity_type_name("Dekopon::Model")?;
        let mut source = String::new();
        for (index, (name, folder)) in mounts.enumerate() {
            if index >= MAX_POLICIES {
                return Err(PolicyBuildError::TooManyPolicies {
                    count: index + 1,
                    maximum: MAX_POLICIES,
                });
            }
            let resource = entity_uid(&model, name);
            source.push_str(&format!(
                "permit(principal, action == {action}, resource == {resource}) when {{ context.place.contains({folder:?}) }};\n"
            ));
            if source.len() > MAX_POLICY_BYTES {
                return Err(PolicyBuildError::PolicyTooLarge {
                    length: source.len(),
                    maximum: MAX_POLICY_BYTES,
                });
            }
        }
        let permits = source
            .parse::<PolicySet>()
            .map_err(|errors| PolicyBuildError::Parse {
                messages: errors.iter().map(ToString::to_string).collect(),
                offsets: Vec::new(),
            })?;
        Ok(Self {
            authorizer: Authorizer::new(),
            principal: entity_type_name(PRINCIPAL_TYPE)?,
            action,
            model,
            permits,
        })
    }

    pub fn permits(
        &self,
        principal: &PrincipalId,
        name: &str,
        place: impl Iterator<Item = String>,
    ) -> Result<bool, RequestError> {
        let place = place.collect::<Vec<_>>();
        let context =
            Context::from_json_value(json!({"place": place}), None).map_err(|source| {
                RequestError::Context {
                    message: source.to_string(),
                }
            })?;
        let request = cedar_policy::Request::new(
            entity_uid(&self.principal, principal.as_str()),
            self.action.clone(),
            entity_uid(&self.model, name),
            context,
            None,
        )
        .map_err(|source| RequestError::Schema {
            message: source.to_string(),
        })?;
        let response = self
            .authorizer
            .is_authorized(&request, &self.permits, &Entities::empty());
        if let Some(error) = response.diagnostics().errors().next() {
            return Err(RequestError::Context {
                message: error.to_string(),
            });
        }
        Ok(response.decision() == Decision::Allow)
    }
}
