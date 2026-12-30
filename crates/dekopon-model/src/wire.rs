use dekopon_model_token_governor::ModelUsage;
use serde::Deserialize;

#[derive(Debug, Deserialize)]
pub struct ResponsesUsage {
    #[serde(default)]
    input_tokens: Option<u64>,
    #[serde(default)]
    output_tokens: Option<u64>,
    #[serde(default)]
    total_tokens: Option<u64>,
    #[serde(default)]
    input_tokens_details: Option<InputTokensDetails>,
    #[serde(default)]
    output_tokens_details: Option<OutputTokensDetails>,
}

#[derive(Debug, Deserialize)]
struct InputTokensDetails {
    #[serde(default)]
    cached_tokens: Option<u64>,
}

#[derive(Debug, Deserialize)]
struct OutputTokensDetails {
    #[serde(default)]
    reasoning_tokens: Option<u64>,
}

impl From<ResponsesUsage> for ModelUsage {
    fn from(usage: ResponsesUsage) -> Self {
        Self {
            input_tokens: usage.input_tokens,
            cache_write_tokens: None,
            cached_input_tokens: usage
                .input_tokens_details
                .and_then(|details| details.cached_tokens),
            output_tokens: usage.output_tokens,
            reasoning_output_tokens: usage
                .output_tokens_details
                .and_then(|details| details.reasoning_tokens),
            total_tokens: usage.total_tokens,
            cost: None,
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct ChatUsage<CacheWrite = serde::de::IgnoredAny> {
    #[serde(default)]
    prompt_tokens: Option<u64>,
    #[serde(default)]
    completion_tokens: Option<u64>,
    #[serde(default)]
    total_tokens: Option<u64>,
    #[serde(default)]
    prompt_tokens_details: Option<PromptTokensDetails<CacheWrite>>,
    #[serde(default)]
    completion_tokens_details: Option<CompletionTokensDetails>,
}

#[derive(Debug, Deserialize)]
struct PromptTokensDetails<CacheWrite> {
    cached_tokens: Option<u64>,
    cache_write_tokens: Option<CacheWrite>,
}

#[derive(Debug, Deserialize)]
struct CompletionTokensDetails {
    #[serde(default)]
    reasoning_tokens: Option<u64>,
}

impl<CacheWrite> From<ChatUsage<CacheWrite>> for ModelUsage {
    fn from(usage: ChatUsage<CacheWrite>) -> Self {
        Self {
            input_tokens: usage.prompt_tokens,
            cache_write_tokens: None,
            cached_input_tokens: usage
                .prompt_tokens_details
                .and_then(|details| details.cached_tokens),
            output_tokens: usage.completion_tokens,
            reasoning_output_tokens: usage
                .completion_tokens_details
                .and_then(|details| details.reasoning_tokens),
            total_tokens: usage.total_tokens,
            cost: None,
        }
    }
}

impl ChatUsage<u64> {
    #[must_use]
    pub fn into_openrouter(self) -> ModelUsage {
        let cache_write_tokens = self
            .prompt_tokens_details
            .as_ref()
            .and_then(|details| details.cache_write_tokens);
        ModelUsage {
            cache_write_tokens,
            ..self.into()
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize)]
pub struct MessagesUsage {
    #[serde(default)]
    pub(crate) input_tokens: Option<u64>,
    #[serde(default)]
    pub(crate) output_tokens: Option<u64>,
    #[serde(default)]
    pub(crate) cache_creation_input_tokens: Option<u64>,
    #[serde(default)]
    pub(crate) cache_read_input_tokens: Option<u64>,
}

impl MessagesUsage {
    pub(crate) fn initial(self) -> Self {
        Self {
            output_tokens: None,
            ..self
        }
    }

    pub(crate) fn update(&mut self, delta: Self) {
        self.input_tokens = delta.input_tokens.or(self.input_tokens);
        self.output_tokens = delta.output_tokens.or(self.output_tokens);
        self.cache_creation_input_tokens = delta
            .cache_creation_input_tokens
            .or(self.cache_creation_input_tokens);
        self.cache_read_input_tokens = delta
            .cache_read_input_tokens
            .or(self.cache_read_input_tokens);
    }
}

impl From<MessagesUsage> for ModelUsage {
    fn from(usage: MessagesUsage) -> Self {
        let input_tokens = usage.input_tokens.map(|input| {
            input
                .saturating_add(usage.cache_creation_input_tokens.unwrap_or(0))
                .saturating_add(usage.cache_read_input_tokens.unwrap_or(0))
        });
        Self {
            input_tokens,
            cached_input_tokens: usage.cache_read_input_tokens,
            cache_write_tokens: usage.cache_creation_input_tokens,
            output_tokens: usage.output_tokens,
            reasoning_output_tokens: None,
            total_tokens: input_tokens
                .zip(usage.output_tokens)
                .map(|(input, output)| input.saturating_add(output)),
            cost: None,
        }
    }
}

#[derive(Debug, thiserror::Error, Eq, PartialEq)]
pub enum PeekError {
    #[error("request body is not JSON")]
    NotJson,
    #[error("request body is not a JSON object")]
    NotObject,
    #[error("request names no model")]
    NoModel,
    #[error("request field `{0}` is not an object")]
    NotSettingsObject(Field),
    #[error("request repeats the key `{0}`")]
    Duplicate(Field),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Field {
    Model,
    Stream,
    Store,
    Models,
    Route,
    MaxTokens,
    Temperature,
    TopP,
    Reasoning,
    OutputConfig,
    Effort,
    Provider,
}

impl Field {
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Model => "model",
            Self::Stream => "stream",
            Self::Store => "store",
            Self::Models => "models",
            Self::Route => "route",
            Self::MaxTokens => "max_tokens",
            Self::Temperature => "temperature",
            Self::TopP => "top_p",
            Self::Reasoning => "reasoning",
            Self::OutputConfig => "output_config",
            Self::Effort => "effort",
            Self::Provider => "provider",
        }
    }
}

impl std::fmt::Display for Field {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.name())
    }
}

#[derive(Deserialize)]
#[serde(field_identifier, rename_all = "snake_case")]
enum TopKey {
    Model,
    Stream,
    Store,
    Models,
    Route,
    MaxTokens,
    Temperature,
    TopP,
    Reasoning,
    OutputConfig,
    Effort,
    Provider,
    #[serde(other)]
    Other,
}

#[derive(Clone, Copy)]
enum Keys {
    Routing,
    Settings,
    Messages,
    Nested,
}

impl TopKey {
    const fn field(self, keys: Keys) -> Option<Field> {
        match (self, keys) {
            (Self::Effort, Keys::Nested) => Some(Field::Effort),
            (_, Keys::Nested) => None,
            (Self::OutputConfig, Keys::Messages) => Some(Field::OutputConfig),
            (Self::Model, _) => Some(Field::Model),
            (Self::Stream, _) => Some(Field::Stream),
            (Self::Store, _) => Some(Field::Store),
            (Self::Models, _) => Some(Field::Models),
            (Self::Route, _) => Some(Field::Route),
            (Self::MaxTokens, Keys::Settings) => Some(Field::MaxTokens),
            (Self::Temperature, Keys::Settings) => Some(Field::Temperature),
            (Self::TopP, Keys::Settings) => Some(Field::TopP),
            (Self::Reasoning, Keys::Settings) => Some(Field::Reasoning),
            (Self::Provider, Keys::Settings) => Some(Field::Provider),
            (
                Self::MaxTokens | Self::Temperature | Self::TopP | Self::Reasoning | Self::Provider,
                Keys::Routing | Keys::Messages,
            )
            | (Self::OutputConfig | Self::Effort | Self::Other, _) => None,
        }
    }
}

#[derive(Debug)]
pub struct RequestPeek {
    pub model: String,
    pub stream: Option<bool>,
    pub images: usize,
    fields: Vec<(Field, std::ops::Range<usize>)>,
}

impl RequestPeek {
    pub fn of(body: &[u8]) -> Result<Self, PeekError> {
        Self::peek(body, Keys::Routing)
    }

    // Only a caller that replaces generation settings may refuse their duplicates; elsewhere a
    // repeated settings key is the guest's own business and is forwarded untouched.
    pub fn with_settings(body: &[u8]) -> Result<Self, PeekError> {
        Self::peek(body, Keys::Settings)
    }

    pub fn messages(body: &[u8]) -> Result<Self, PeekError> {
        Self::peek(body, Keys::Messages)
    }

    fn peek(body: &[u8], keys: Keys) -> Result<Self, PeekError> {
        let images = serde_json::from_slice::<Scan>(body)
            .map_err(|_invalid| PeekError::NotJson)?
            .images;
        let fields = top_level_fields(body, keys)?;
        let raw = |wanted: Field| {
            fields
                .iter()
                .find(|(field, _)| *field == wanted)
                .and_then(|(_, range)| body.get(range.clone()))
        };
        let model = raw(Field::Model)
            .and_then(|raw| serde_json::from_slice::<String>(raw).ok())
            .ok_or(PeekError::NoModel)?;
        let stream = raw(Field::Stream).and_then(|raw| serde_json::from_slice::<bool>(raw).ok());
        Ok(Self {
            model,
            stream,
            images,
            fields,
        })
    }

    #[must_use]
    pub fn has(&self, wanted: Field) -> bool {
        self.fields.iter().any(|(field, _)| *field == wanted)
    }

    pub fn rewrite(
        &self,
        body: &[u8],
        replacements: &[(Field, &str)],
        effort: Option<(Field, dekopon_core::Effort)>,
    ) -> Result<Vec<u8>, PeekError> {
        let mut edits = Vec::new();
        let mut inserted = String::new();
        let edit;
        if let Some((field, level)) = effort {
            let value = format!(r#""{}""#, level.label());
            if let Some((_, range)) = self.fields.iter().find(|(key, _)| *key == field) {
                let raw = body.get(range.clone()).ok_or(PeekError::NotJson)?;
                if raw.first() != Some(&b'{') {
                    return Err(PeekError::NotSettingsObject(field));
                }
                let nested = top_level_fields(raw, Keys::Nested)?;
                let target = if let Some((_, inner)) = nested.first() {
                    edit = value;
                    range.start + inner.start..range.start + inner.end
                } else {
                    let empty = raw.get(skip_space(raw, 1)) == Some(&b'}');
                    edit = format!(r#""effort":{value}{}"#, if empty { "" } else { "," });
                    range.start + 1..range.start + 1
                };
                edits.push((target, edit.as_str()));
            } else {
                inserted = format!(r#""{field}":{{"effort":{value}}},"#);
            }
        }
        for (wanted, raw) in replacements {
            match self.fields.iter().find(|(field, _)| field == wanted) {
                Some((_, range)) => edits.push((range.clone(), *raw)),
                None => {
                    inserted.push('"');
                    inserted.push_str(wanted.name());
                    inserted.push_str("\":");
                    inserted.push_str(raw);
                    inserted.push(',');
                }
            }
        }
        edits.sort_by_key(|(range, _)| range.start);
        let mut out = Vec::with_capacity(body.len() + inserted.len() + 64);
        let open = body
            .iter()
            .position(|byte| *byte == b'{')
            .map_or(0, |index| index + 1);
        out.extend_from_slice(body.get(..open).unwrap_or_default());
        out.extend_from_slice(inserted.as_bytes());
        let mut cursor = open;
        for (range, raw) in edits {
            out.extend_from_slice(body.get(cursor..range.start).unwrap_or_default());
            out.extend_from_slice(raw.as_bytes());
            cursor = range.end;
        }
        out.extend_from_slice(body.get(cursor..).unwrap_or_default());
        Ok(out)
    }
}

#[derive(Default)]
struct Scan {
    images: usize,
    image_type: bool,
}

#[derive(Deserialize, PartialEq)]
#[serde(field_identifier, rename_all = "lowercase")]
enum Key {
    Type,
    #[serde(other)]
    Other,
}

impl<'de> Deserialize<'de> for Scan {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(ScanVisitor)
    }
}

struct ScanVisitor;

impl<'de> serde::de::Visitor<'de> for ScanVisitor {
    type Value = Scan;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("JSON")
    }

    fn visit_bool<E>(self, _: bool) -> Result<Scan, E> {
        Ok(Scan::default())
    }

    fn visit_i64<E>(self, _: i64) -> Result<Scan, E> {
        Ok(Scan::default())
    }

    fn visit_u64<E>(self, _: u64) -> Result<Scan, E> {
        Ok(Scan::default())
    }

    fn visit_f64<E>(self, _: f64) -> Result<Scan, E> {
        Ok(Scan::default())
    }

    fn visit_unit<E>(self) -> Result<Scan, E> {
        Ok(Scan::default())
    }

    fn visit_str<E>(self, text: &str) -> Result<Scan, E> {
        Ok(Scan {
            images: 0,
            image_type: matches!(text, "image" | "image_url" | "input_image"),
        })
    }

    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut items: A) -> Result<Scan, A::Error> {
        let mut images = 0_usize;
        while let Some(item) = items.next_element::<Scan>()? {
            images = images.saturating_add(item.images);
        }
        Ok(Scan {
            images,
            image_type: false,
        })
    }

    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut entries: A) -> Result<Scan, A::Error> {
        let mut images = 0_usize;
        while let Some(key) = entries.next_key::<Key>()? {
            let value = entries.next_value::<Scan>()?;
            let own = usize::from(key == Key::Type && value.image_type);
            images = images.saturating_add(value.images).saturating_add(own);
        }
        Ok(Scan {
            images,
            image_type: false,
        })
    }
}

fn top_level_fields(
    body: &[u8],
    keys: Keys,
) -> Result<Vec<(Field, std::ops::Range<usize>)>, PeekError> {
    let mut fields = Vec::new();
    let mut at = skip_space(body, 0);
    if body.get(at) != Some(&b'{') {
        return Err(PeekError::NotObject);
    }
    at = skip_space(body, at + 1);
    while body.get(at).ok_or(PeekError::NotObject)? != &b'}' {
        let key_end = string_end(body, at).ok_or(PeekError::NotObject)?;
        let key = body
            .get(at..key_end)
            .and_then(|raw| serde_json::from_slice::<TopKey>(raw).ok())
            .ok_or(PeekError::NotObject)?;
        at = skip_space(body, key_end);
        at = skip_space(body, at + 1);
        let value_end = value_end(body, at).ok_or(PeekError::NotObject)?;
        if let Some(field) = key.field(keys) {
            if fields.iter().any(|(seen, _)| *seen == field) {
                return Err(PeekError::Duplicate(field));
            }
            fields.push((field, at..value_end));
        }
        at = skip_space(body, value_end);
        if body.get(at) == Some(&b',') {
            at = skip_space(body, at + 1);
        }
    }
    Ok(fields)
}

fn skip_space(body: &[u8], mut at: usize) -> usize {
    while body.get(at).is_some_and(u8::is_ascii_whitespace) {
        at += 1;
    }
    at
}

fn string_end(body: &[u8], start: usize) -> Option<usize> {
    let mut at = start + 1;
    loop {
        match *body.get(at)? {
            b'\\' => at += 2,
            b'"' => return Some(at + 1),
            _ => at += 1,
        }
    }
}

fn value_end(body: &[u8], start: usize) -> Option<usize> {
    match *body.get(start)? {
        b'"' => string_end(body, start),
        b'{' | b'[' => {
            let mut depth = 0_usize;
            let mut at = start;
            loop {
                match *body.get(at)? {
                    b'"' => {
                        at = string_end(body, at)?;
                        continue;
                    }
                    b'{' | b'[' => depth += 1,
                    b'}' | b']' => {
                        depth -= 1;
                        if depth == 0 {
                            return Some(at + 1);
                        }
                    }
                    _ => {}
                }
                at += 1;
            }
        }
        _ => {
            let mut at = start;
            while body.get(at).is_some_and(|byte| {
                !matches!(byte, b',' | b'}' | b']') && !byte.is_ascii_whitespace()
            }) {
                at += 1;
            }
            Some(at)
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn usage<T: serde::de::DeserializeOwned>(value: serde_json::Value) -> T {
        serde_json::from_value(value).unwrap()
    }

    #[test]
    fn responses_usage_carries_cached_input_and_reasoning() {
        let parsed: ResponsesUsage = usage(json!({
            "input_tokens": 120, "output_tokens": 30, "total_tokens": 150,
            "input_tokens_details": {"cached_tokens": 100},
            "output_tokens_details": {"reasoning_tokens": 7}
        }));
        assert_eq!(
            ModelUsage::from(parsed),
            ModelUsage {
                input_tokens: Some(120),
                cached_input_tokens: Some(100),
                cache_write_tokens: None,
                output_tokens: Some(30),
                reasoning_output_tokens: Some(7),
                total_tokens: Some(150),
                cost: None,
            }
        );
    }

    #[test]
    fn only_openrouter_reads_cache_writes_from_chat_usage() {
        let body = json!({
            "prompt_tokens": 11, "completion_tokens": 4, "total_tokens": 15,
            "prompt_tokens_details": {"cached_tokens": 3, "cache_write_tokens": 5}
        });
        let compatible = ModelUsage::from(usage::<ChatUsage>(body.clone()));
        assert_eq!(compatible.cache_write_tokens, None);
        assert_eq!(compatible.cached_input_tokens, Some(3));
        let openrouter = usage::<ChatUsage<u64>>(body).into_openrouter();
        assert_eq!(openrouter.cache_write_tokens, Some(5));
        assert_eq!(openrouter.input_tokens, Some(11));
    }

    #[test]
    fn messages_input_includes_cache_reads_and_writes() {
        let start: MessagesUsage = usage(json!({
            "input_tokens": 25, "output_tokens": 1,
            "cache_creation_input_tokens": 2_000, "cache_read_input_tokens": 30_000,
            "cache_creation": {"ephemeral_5m_input_tokens": 2_000, "ephemeral_1h_input_tokens": 0},
            "server_tool_use": {"web_search_requests": 0},
            "service_tier": "standard"
        }));
        assert_eq!(
            ModelUsage::from(start),
            ModelUsage {
                input_tokens: Some(32_025),
                cached_input_tokens: Some(30_000),
                cache_write_tokens: Some(2_000),
                output_tokens: Some(1),
                reasoning_output_tokens: None,
                total_tokens: Some(32_026),
                cost: None,
            }
        );
    }

    #[test]
    fn a_messages_delta_reports_output_alone() {
        let delta: MessagesUsage = usage(json!({"output_tokens": 503}));
        let delta = ModelUsage::from(delta);
        assert_eq!(delta.input_tokens, None);
        assert_eq!(delta.output_tokens, Some(503));
        assert_eq!(delta.total_tokens, None);
    }

    #[test]
    fn a_rewrite_changes_only_the_named_fields() {
        let body = br#"{ "model" : "astra",
  "messages":[{"role":"user","content":[{"type":"image","source":{}},{"type":"text","text":"a \"model\": b"}]}],
  "stream":true }"#;
        let peek = RequestPeek::of(body).unwrap();
        assert_eq!(peek.model, "astra");
        assert_eq!(peek.stream, Some(true));
        assert_eq!(peek.images, 1);
        let rewritten = peek
            .rewrite(
                body,
                &[(Field::Model, "\"gpt-5\""), (Field::Store, "false")],
                None,
            )
            .unwrap();
        let expected = br#"{"store":false, "model" : "gpt-5",
  "messages":[{"role":"user","content":[{"type":"image","source":{}},{"type":"text","text":"a \"model\": b"}]}],
  "stream":true }"#;
        assert_eq!(
            String::from_utf8(rewritten).unwrap(),
            String::from_utf8(expected.to_vec()).unwrap()
        );
        assert_eq!(
            peek.rewrite(body, &[(Field::Stream, "true")], None)
                .unwrap(),
            body
        );
        assert!(peek.has(Field::Stream) && !peek.has(Field::Store));
    }

    #[test]
    fn an_effort_edit_preserves_every_other_byte_of_the_object() {
        let rewrite = |body: &[u8]| {
            RequestPeek::with_settings(body)?.rewrite(
                body,
                &[],
                Some((Field::Reasoning, dekopon_core::Effort::None)),
            )
        };
        for (raw, expected) in [
            (r#"{ }"#, r#"{"effort":"none" }"#),
            (
                r#"{ "summary" : "auto" }"#,
                r#"{"effort":"none", "summary" : "auto" }"#,
            ),
            (
                r#"{"e\u0066fort":null,"x":1.00}"#,
                r#"{"e\u0066fort":"none","x":1.00}"#,
            ),
        ] {
            let body = |object| format!(r#"{{"model":"m","reasoning":{object}}}"#);
            assert_eq!(
                rewrite(body(raw).as_bytes()).unwrap(),
                body(expected).as_bytes()
            );
        }
        assert_eq!(
            rewrite(br#"{"model":"m","reasoning":{"effort":"low","effort":"max"}}"#),
            Err(PeekError::Duplicate(Field::Effort))
        );
    }

    #[test]
    fn a_duplicated_key_is_refused() {
        for (body, field) in [
            (
                &br#"{"model":"astra","store":false,"stream":true,"store":true}"#[..],
                Field::Store,
            ),
            (
                br#"{"model":"astra","stream":false,"stream":true}"#,
                Field::Stream,
            ),
            (br#"{"m\u006fdel":"astra","model":"terra"}"#, Field::Model),
        ] {
            assert_eq!(
                RequestPeek::of(body).unwrap_err(),
                PeekError::Duplicate(field)
            );
        }
        let peek = RequestPeek::of(br#"{"model":"astra","x":1,"x":2}"#).unwrap();
        assert_eq!(peek.fields.len(), 1);
    }

    #[test]
    fn only_a_settings_peek_refuses_a_repeated_settings_key() {
        let body = br#"{"model":"astra","temperature":0.1,"temperature":0.2}"#;
        assert_eq!(RequestPeek::of(body).unwrap().fields.len(), 1);
        assert_eq!(
            RequestPeek::with_settings(body).unwrap_err(),
            PeekError::Duplicate(Field::Temperature)
        );
    }

    #[test]
    fn a_body_of_a_million_keys_keeps_only_the_recorded_ones() {
        const ALPHABET: &[u8] = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
        let mut body = Vec::with_capacity(8 * 1024 * 1024);
        body.extend_from_slice(br#"{"model":"astra","#);
        let mut keys = 0_usize;
        'fill: for a in ALPHABET {
            for b in ALPHABET {
                for c in ALPHABET {
                    for d in ALPHABET {
                        if body.len() + 16 > 8 * 1024 * 1024 {
                            break 'fill;
                        }
                        body.extend_from_slice(&[b'"', *a, *b, *c, *d, b'"', b':', b'0', b',']);
                        keys += 1;
                    }
                }
            }
        }
        body.extend_from_slice(br#""route":1}"#);
        assert!(keys > 900_000, "{keys}");
        let peek = RequestPeek::of(&body).unwrap();
        assert_eq!(peek.model, "astra");
        assert!(peek.has(Field::Route) && !peek.has(Field::Models));
        assert_eq!(peek.fields.len(), 2);
        assert!(peek.fields.capacity() <= 8);
    }

    #[test]
    fn a_peek_refuses_what_it_cannot_route() {
        assert_eq!(RequestPeek::of(b"[1]").unwrap_err(), PeekError::NotObject);
        assert_eq!(
            RequestPeek::of(b"{\"x\":1}").unwrap_err(),
            PeekError::NoModel
        );
        assert_eq!(RequestPeek::of(b"{").unwrap_err(), PeekError::NotJson);
    }
}
