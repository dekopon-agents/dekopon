pub(crate) use dekopon_model_auth::diagnostic::DiagnosticSecrets;

use crate::error::ProtocolFailure;

pub(crate) fn decode_failure(
    secrets: DiagnosticSecrets<'_>,
    source: serde_json::Error,
) -> ProtocolFailure {
    let shown = source.to_string();
    let sanitized = secrets.sanitize(&shown);
    if sanitized == shown {
        return ProtocolFailure::Decode(source);
    }
    // Serde error sources may quote upstream values; keeping the source would re-expose the
    // token through Debug or source() even if the outer message is redacted.
    ProtocolFailure::Decode(<serde_json::Error as serde::de::Error>::custom(sanitized))
}

#[cfg(test)]
mod tests {
    use super::*;
    use dekopon_core::Redacted;

    #[test]
    fn rebuilding_a_serde_source_does_not_reconstruct_the_other_credential() {
        let current = Redacted::new("synthetic-current".to_owned());
        let previous = Redacted::new("synthetic-previous".to_owned());
        let source = <serde_json::Error as serde::de::Error>::custom(
            "synthetic-previous synthetic-\u{0000}current",
        );
        let error = decode_failure(
            DiagnosticSecrets::new(Some(&current)).with_previous(&previous),
            source,
        );
        assert!(matches!(error, ProtocolFailure::Decode(_)));
        let shown = format!("{error} {error:?}");
        assert!(!shown.contains(current.expose()));
        assert!(!shown.contains(previous.expose()));
    }
}
