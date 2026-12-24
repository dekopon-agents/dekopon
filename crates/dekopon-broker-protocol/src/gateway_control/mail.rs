use std::{ops::Range, str::FromStr};

use dekopon_core::{AgentId, PrincipalId, Redacted};
use serde::Serialize;
use thiserror::Error;

use super::{AssertionError, ConfirmedKey, lifetime, token_id};

const MAIL_TYPE: &str = "at+jwt";
const MAIL_SCOPE: &str = "urn:ietf:params:oauth:scope:mail";
const MAIL_CLIENT: &str = "dekopon-broker";
const MAX_LABEL_BYTES: usize = 63;
const MAX_DOMAIN_BYTES: usize = 253;
const MAX_LOCAL_PART_BYTES: usize = 64;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MailDomain(String);

#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
#[error("a mail domain is a DNS name such as agents.example")]
pub struct InvalidMailDomain;

impl FromStr for MailDomain {
    type Err = InvalidMailDomain;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let domain = value.to_ascii_lowercase();
        (domain.len() <= MAX_DOMAIN_BYTES && domain.split('.').all(is_label))
            .then_some(Self(domain))
            .ok_or(InvalidMailDomain)
    }
}

fn is_label(label: &str) -> bool {
    (1..=MAX_LABEL_BYTES).contains(&label.len())
        && !label.starts_with('-')
        && !label.ends_with('-')
        && label
            .bytes()
            .all(|byte| matches!(byte, b'a'..=b'z' | b'0'..=b'9' | b'-'))
}

#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum NoMailAddress {
    #[error(
        "{principal} has no mail address here: a person's name in one has only a-z, 0-9 and -, up to {MAX_LABEL_BYTES} characters. The operator has to rename them"
    )]
    Person { principal: PrincipalId },
    #[error(
        "{agent} has no mail address here: an agent's name in one is at most {MAX_LOCAL_PART_BYTES} characters. The operator has to rename it"
    )]
    Agent { agent: AgentId },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MailSender {
    agent: AgentId,
    address: String,
}

impl MailSender {
    pub fn new(
        agent: &AgentId,
        principal: &PrincipalId,
        domain: &MailDomain,
    ) -> Result<Self, NoMailAddress> {
        if !is_label(principal.as_str()) {
            return Err(NoMailAddress::Person {
                principal: principal.clone(),
            });
        }
        if agent.as_str().len() > MAX_LOCAL_PART_BYTES {
            return Err(NoMailAddress::Agent {
                agent: agent.clone(),
            });
        }
        Ok(Self {
            agent: agent.clone(),
            address: format!("{agent}@{principal}.{}", domain.0),
        })
    }

    #[must_use]
    pub fn address(&self) -> &str {
        &self.address
    }
}

#[derive(Serialize)]
struct MailClaims<'a> {
    iss: &'a str,
    sub: String,
    aud: &'a str,
    email: &'a str,
    client_id: &'a str,
    scope: &'a str,
    iat: u64,
    exp: u64,
    jti: String,
}

impl ConfirmedKey {
    pub fn sign_mail(
        &self,
        audience: &str,
        sender: &MailSender,
        window: Range<u64>,
    ) -> Result<Redacted<String>, AssertionError> {
        let lifetime = lifetime(window)?;
        self.sign(
            MAIL_TYPE,
            &MailClaims {
                iss: &self.key.issuer,
                sub: format!("drn:agent:{}", sender.agent),
                aud: audience,
                email: &sender.address,
                client_id: MAIL_CLIENT,
                scope: MAIL_SCOPE,
                iat: lifetime.start,
                exp: lifetime.end,
                jti: token_id()?,
            },
        )
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::{InvalidMailDomain, MailDomain, MailSender, NoMailAddress};

    fn sender(agent: &str, principal: &str) -> Result<MailSender, NoMailAddress> {
        MailSender::new(
            &agent.parse().unwrap(),
            &principal.parse().unwrap(),
            &"Agents.Example".parse().unwrap(),
        )
    }

    #[test]
    fn two_agents_of_two_people_have_four_addresses() {
        let addresses = ["planner", "reviewer"]
            .iter()
            .flat_map(|agent| ["alice", "bob"].map(|person| sender(agent, person).unwrap()))
            .map(|sender| sender.address().to_owned())
            .collect::<BTreeSet<_>>();
        assert_eq!(
            addresses.iter().map(String::as_str).collect::<Vec<_>>(),
            [
                "planner@alice.agents.example",
                "planner@bob.agents.example",
                "reviewer@alice.agents.example",
                "reviewer@bob.agents.example",
            ]
        );
    }

    #[test]
    fn a_name_that_would_not_fit_an_address_is_refused_by_name() {
        let long = "a".repeat(64);
        for principal in ["alice.bob", "alice_bob", long.as_str()] {
            let refused = sender("planner", principal).unwrap_err();
            assert!(matches!(
                &refused,
                NoMailAddress::Person { principal: named } if named.as_str() == principal
            ));
            assert!(refused.to_string().starts_with(principal), "{refused}");
        }
        assert!(sender(&long, &"b".repeat(63)).is_ok());
        let over = format!("{long}a");
        let refused = sender(&over, "alice").unwrap_err();
        assert!(matches!(&refused, NoMailAddress::Agent { agent } if agent.as_str() == over));
        assert!(refused.to_string().starts_with(&over), "{refused}");
    }

    #[test]
    fn a_mail_domain_is_a_dns_name() {
        let long = format!("{}.example", "a".repeat(64));
        for domain in [
            "",
            ".",
            "agents.example.",
            ".agents.example",
            "agents..example",
            "-agents.example",
            "agents-.example",
            "agents_mail.example",
            "agents@example",
            "agents.example:8443",
            "https://agents.example",
            long.as_str(),
        ] {
            assert_eq!(domain.parse::<MailDomain>(), Err(InvalidMailDomain));
        }
    }
}
