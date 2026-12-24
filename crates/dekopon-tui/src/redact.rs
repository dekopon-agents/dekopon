const CONTROL_REPLACEMENT: char = '\u{fffd}';

#[must_use]
pub fn sanitize(text: &str) -> String {
    text.chars()
        .map(|character| match character {
            '\t' | '\n' => character,
            '\u{200e}' | '\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}' => {
                CONTROL_REPLACEMENT
            }
            _ if character.is_control() => CONTROL_REPLACEMENT,
            _ => character,
        })
        .collect()
}

#[must_use]
pub fn sanitize_line(text: &str) -> String {
    sanitize(text).replace(['\n', '\t'], " ")
}

#[cfg(test)]
mod tests;
