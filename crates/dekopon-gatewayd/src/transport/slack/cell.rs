use serde::Serialize;
use serde_json::{Value, json};

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "Slack's own style object, key for key"
)]
struct Style {
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    bold: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    italic: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    strike: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    code: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct LinkIndex(usize);

struct Piece {
    kind: Kind,
    style: Style,
    link: Option<LinkIndex>,
}

enum Kind {
    Text(String),
    Bracket,
    LinkOpening,
    Mark(Mark),
}

struct Mark {
    symbol: char,
    run: usize,
    left: usize,
    opens: bool,
    closes: bool,
}

struct Run {
    text: String,
    style: Style,
    link: Option<LinkIndex>,
}

pub(super) fn table_cell(text: &str) -> Value {
    let mut cell = Cell::read(text);
    cell.pair_marks();
    let runs = cell.runs();
    match runs.as_slice() {
        // Slack does not say whether a cell's text may be empty.
        [] => json!({ "type": "raw_text", "text": " " }),
        [run] if run.style == Style::default() && run.link.is_none() => {
            json!({ "type": "raw_text", "text": run.text })
        }
        runs => {
            let elements: Vec<_> = runs.iter().map(|run| cell.element(run)).collect();
            json!({ "type": "rich_text", "elements": [
                { "type": "rich_text_section", "elements": elements }
            ]})
        }
    }
}

// Flat pieces instead of a tree: nesting depth comes from model text and must not become recursion.
#[derive(Default)]
struct Cell {
    pieces: Vec<Piece>,
    links: Vec<String>,
    brackets: Vec<usize>,
}

impl Cell {
    fn read(text: &str) -> Self {
        let mut cell = Self::default();
        let mut at = 0;
        while let Some(symbol) = text[at..].chars().next() {
            let rest = &text[at..];
            let before = text[..at].chars().next_back();
            let used = match symbol {
                '\\' => cell.escape(rest),
                '`' => cell.code(rest),
                '*' | '_' | '~' => Some(cell.mark(symbol, before, rest)),
                '[' => {
                    cell.brackets.push(cell.pieces.len());
                    cell.push(Kind::Bracket, Style::default(), None);
                    Some(1)
                }
                ']' => cell.close_link(rest),
                '<' => cell.angled_url(rest),
                'h' if !before.is_some_and(char::is_alphanumeric) => cell.bare_url(rest),
                _ => None,
            };
            at += used.unwrap_or_else(|| {
                cell.text(symbol);
                symbol.len_utf8()
            });
        }
        cell
    }

    fn push(&mut self, kind: Kind, style: Style, link: Option<LinkIndex>) {
        self.pieces.push(Piece { kind, style, link });
    }

    fn text(&mut self, symbol: char) {
        if let Some(Piece {
            kind: Kind::Text(text),
            style: Style { code: false, .. },
            link: None,
        }) = self.pieces.last_mut()
        {
            text.push(symbol);
        } else {
            self.push(Kind::Text(symbol.into()), Style::default(), None);
        }
    }

    fn add_link(&mut self, url: String) -> LinkIndex {
        self.links.push(url);
        LinkIndex(self.links.len() - 1)
    }

    fn escape(&mut self, rest: &str) -> Option<usize> {
        let escaped = rest[1..]
            .chars()
            .next()
            .filter(char::is_ascii_punctuation)?;
        self.text(escaped);
        Some(2)
    }

    fn code(&mut self, rest: &str) -> Option<usize> {
        let inside = rest.trim_start_matches('`');
        let ticks = rest.len() - inside.len();
        let mut from = 0;
        while let Some(found) = inside[from..].find('`') {
            let start = from + found;
            let after = inside[start..].trim_start_matches('`');
            let end = inside.len() - after.len();
            if end - start == ticks {
                let code = &inside[..start];
                let code = code
                    .strip_prefix(' ')
                    .and_then(|code| code.strip_suffix(' '))
                    .filter(|code| !code.trim().is_empty())
                    .unwrap_or(code);
                let style = Style {
                    code: true,
                    ..Style::default()
                };
                self.push(Kind::Text(code.to_owned()), style, None);
                return Some(ticks + end);
            }
            from = end;
        }
        for _ in 0..ticks {
            self.text('`');
        }
        Some(ticks)
    }

    // CommonMark's flanking rules, which keep `snake_case` and `2 * 3` as they are.
    fn mark(&mut self, symbol: char, before: Option<char>, rest: &str) -> usize {
        let after = rest.trim_start_matches(symbol);
        let run = rest.len() - after.len();
        let after = after.chars().next();
        let space = |side: Option<char>| side.is_none_or(char::is_whitespace);
        let punctuation =
            |side: Option<char>| side.is_some_and(|c| !c.is_alphanumeric() && !c.is_whitespace());
        let left = !space(after) && (!punctuation(after) || space(before) || punctuation(before));
        let right = !space(before) && (!punctuation(before) || space(after) || punctuation(after));
        let (opens, closes) = match symbol {
            '_' => (
                left && (!right || punctuation(before)),
                right && (!left || punctuation(after)),
            ),
            '~' => (left && run == 2, right && run == 2),
            _ => (left, right),
        };
        let mark = Mark {
            symbol,
            run,
            left: run,
            opens,
            closes,
        };
        self.push(Kind::Mark(mark), Style::default(), None);
        run
    }

    fn close_link(&mut self, rest: &str) -> Option<usize> {
        let opening = self.brackets.pop()?;
        let (url, used) = destination(&rest[1..])?;
        let labelled = opening + 1 < self.pieces.len();
        let shown = (!labelled).then(|| url.clone());
        let link = Some(self.add_link(url));
        if let Some(shown) = shown {
            self.push(Kind::Text(shown), Style::default(), link);
        }
        self.pieces[opening].kind = Kind::LinkOpening;
        for piece in &mut self.pieces[opening + 1..] {
            piece.link = link;
        }
        Some(1 + used)
    }

    fn angled_url(&mut self, rest: &str) -> Option<usize> {
        let inside = &rest[1..];
        let end = inside.find(|c: char| matches!(c, '<' | '>') || c.is_whitespace())?;
        let url = &inside[..end];
        let known = ["https://", "http://", "mailto:"]
            .iter()
            .any(|scheme| url.starts_with(scheme));
        if !inside[end..].starts_with('>') || !known || !is_absolute(url) {
            return None;
        }
        let link = Some(self.add_link(url.to_owned()));
        self.push(Kind::Text(url.to_owned()), Style::default(), link);
        Some(end + 2)
    }

    fn bare_url(&mut self, rest: &str) -> Option<usize> {
        if !rest.starts_with("https://") && !rest.starts_with("http://") {
            return None;
        }
        let labelling = !self.brackets.is_empty();
        let end = rest
            .find(|c: char| c == '<' || c.is_whitespace() || (labelling && c == ']'))
            .unwrap_or(rest.len());
        let mut url = &rest[..end];
        let mut unopened = url
            .matches(')')
            .count()
            .saturating_sub(url.matches('(').count());
        loop {
            url =
                url.trim_end_matches(['?', '!', '.', ',', ':', ';', '*', '_', '~', '`', '"', '\'']);
            match url.strip_suffix(')') {
                Some(shorter) if unopened > 0 => {
                    url = shorter;
                    unopened -= 1;
                }
                _ => break,
            }
        }
        if !is_absolute(url) {
            return None;
        }
        let link = Some(self.add_link(url.to_owned()));
        self.push(Kind::Text(url.to_owned()), Style::default(), link);
        Some(url.len())
    }

    fn pair_marks(&mut self) {
        for closer in 0..self.pieces.len() {
            while let Some((opener, symbol, used)) = self.opener_of(closer) {
                for piece in &mut self.pieces[opener + 1..closer] {
                    match (symbol, used) {
                        ('~', _) => piece.style.strike = true,
                        (_, 2) => piece.style.bold = true,
                        _ => piece.style.italic = true,
                    }
                    if let Kind::Mark(mark) = &mut piece.kind {
                        mark.opens = false;
                    }
                }
                for end in [opener, closer] {
                    if let Kind::Mark(mark) = &mut self.pieces[end].kind {
                        mark.left -= used;
                    }
                }
            }
        }
    }

    fn opener_of(&self, closer: usize) -> Option<(usize, char, usize)> {
        let Kind::Mark(end) = &self.pieces[closer].kind else {
            return None;
        };
        if !end.closes || end.left == 0 {
            return None;
        }
        self.pieces[..closer]
            .iter()
            .enumerate()
            .rev()
            .find_map(|(index, piece)| {
                let Kind::Mark(start) = &piece.kind else {
                    return None;
                };
                // CommonMark's rule of three: in `**a*b**` the lone star closes nothing.
                let mismatched = (start.closes || end.opens)
                    && (start.run + end.run).is_multiple_of(3)
                    && !(start.run.is_multiple_of(3) && end.run.is_multiple_of(3));
                (start.symbol == end.symbol && start.opens && start.left > 0 && !mismatched)
                    .then(|| (index, end.symbol, start.left.min(end.left).min(2)))
            })
    }

    fn runs(&self) -> Vec<Run> {
        let mut runs: Vec<Run> = Vec::new();
        for piece in &self.pieces {
            let text = match &piece.kind {
                Kind::Text(text) => text.clone(),
                Kind::Bracket => "[".to_owned(),
                Kind::LinkOpening => continue,
                Kind::Mark(mark) if mark.left == 0 => continue,
                Kind::Mark(mark) => mark.symbol.to_string().repeat(mark.left),
            };
            match runs.last_mut() {
                Some(run) if run.style == piece.style && run.link == piece.link => {
                    run.text.push_str(&text);
                }
                _ => runs.push(Run {
                    text,
                    style: piece.style,
                    link: piece.link,
                }),
            }
        }
        runs
    }

    fn element(&self, run: &Run) -> Value {
        let mut element = match run.link {
            Some(LinkIndex(link)) => {
                json!({ "type": "link", "url": self.links[link], "text": run.text })
            }
            None => json!({ "type": "text", "text": run.text }),
        };
        if run.style != Style::default() {
            element["style"] = json!(run.style);
        }
        element
    }
}

fn is_absolute(url: &str) -> bool {
    reqwest::Url::parse(url).is_ok()
}

// Reads `(url)` or `(url "title")`, and says how much of `text` it took.
fn destination(text: &str) -> Option<(String, usize)> {
    let inside = text.strip_prefix('(')?.trim_start();
    let mut url = String::new();
    let after = if let Some(angled) = inside.strip_prefix('<') {
        let (angled, after) = angled.split_once('>')?;
        url.push_str(angled);
        after
    } else {
        let mut depth = 0_usize;
        let mut characters = inside.char_indices().peekable();
        let end = loop {
            let (at, character) = characters.next()?;
            match character {
                '\\' => {
                    let escaped = characters.next_if(|(_, next)| next.is_ascii_punctuation());
                    url.push(escaped.map_or(character, |(_, next)| next));
                    continue;
                }
                '(' => depth += 1,
                ')' if depth == 0 => break at,
                ')' => depth -= 1,
                space if space.is_whitespace() => break at,
                _ => {}
            }
            url.push(character);
        };
        &inside[end..]
    };
    let mut after = after.trim_start();
    if let Some(quote) = after.chars().next().filter(|c| matches!(c, '"' | '\'')) {
        after = after[1..].split_once(quote)?.1.trim_start();
    }
    let after = after.strip_prefix(')')?;
    is_absolute(&url).then(|| (url, text.len() - after.len()))
}

#[cfg(test)]
mod tests {
    use super::table_cell;
    use serde_json::{Value, json};

    fn rich(elements: &Value) -> Value {
        json!({ "type": "rich_text", "elements": [
            { "type": "rich_text_section", "elements": elements }
        ]})
    }

    #[test]
    fn a_cell_keeps_its_marks_and_links() {
        for (cell, elements) in [
            (
                "**bold** and *it* or _it_, ~~gone~~",
                json!([
                    {"type": "text", "text": "bold", "style": {"bold": true}},
                    {"type": "text", "text": " and "},
                    {"type": "text", "text": "it", "style": {"italic": true}},
                    {"type": "text", "text": " or "},
                    {"type": "text", "text": "it", "style": {"italic": true}},
                    {"type": "text", "text": ", "},
                    {"type": "text", "text": "gone", "style": {"strike": true}},
                ]),
            ),
            (
                "***both*** __strong *inner*__",
                json!([
                    {"type": "text", "text": "both", "style": {"bold": true, "italic": true}},
                    {"type": "text", "text": " "},
                    {"type": "text", "text": "strong ", "style": {"bold": true}},
                    {"type": "text", "text": "inner", "style": {"bold": true, "italic": true}},
                ]),
            ),
            (
                "**2*3**",
                json!([{"type": "text", "text": "2*3", "style": {"bold": true}}]),
            ),
            (
                "**run `a*b**c` now**",
                json!([
                    {"type": "text", "text": "run ", "style": {"bold": true}},
                    {"type": "text", "text": "a*b**c", "style": {"bold": true, "code": true}},
                    {"type": "text", "text": " now", "style": {"bold": true}},
                ]),
            ),
            (
                "`` a`b ``",
                json!([{"type": "text", "text": "a`b", "style": {"code": true}}]),
            ),
            (
                "[the **docs**](https://example.com/a_(b) \"Docs\"), v2",
                json!([
                    {"type": "link", "url": "https://example.com/a_(b)", "text": "the "},
                    {"type": "link", "url": "https://example.com/a_(b)", "text": "docs",
                        "style": {"bold": true}},
                    {"type": "text", "text": ", v2"},
                ]),
            ),
            (
                r"**[`f()`](https://example.com/\(f\))**",
                json!([{"type": "link", "url": "https://example.com/(f)", "text": "f()",
                    "style": {"bold": true, "code": true}}]),
            ),
            (
                "(https://example.com/a_b_c). **https://example.com/x**",
                json!([
                    {"type": "text", "text": "("},
                    {"type": "link", "url": "https://example.com/a_b_c",
                        "text": "https://example.com/a_b_c"},
                    {"type": "text", "text": "). "},
                    {"type": "link", "url": "https://example.com/x",
                        "text": "https://example.com/x", "style": {"bold": true}},
                ]),
            ),
            (
                "See http://example.test/a for details.",
                json!([
                    {"type": "text", "text": "See "},
                    {"type": "link", "url": "http://example.test/a", "text": "http://example.test/a"},
                    {"type": "text", "text": " for details."},
                ]),
            ),
            (
                "[https://example.com](https://example.com/y) <mailto:a@example.com>",
                json!([
                    {"type": "link", "url": "https://example.com/y", "text": "https://example.com"},
                    {"type": "text", "text": " "},
                    {"type": "link", "url": "mailto:a@example.com",
                        "text": "mailto:a@example.com"},
                ]),
            ),
            (
                "[](https://example.com)",
                json!([{"type": "link", "url": "https://example.com", "text": "https://example.com"}]),
            ),
        ] {
            assert_eq!(table_cell(cell), rich(&elements), "{cell}");
        }
    }

    #[test]
    fn text_that_only_looks_marked_stays_as_written() {
        for (cell, text) in [
            ("snake_case_name", "snake_case_name"),
            ("2 * 3 * 4", "2 * 3 * 4"),
            ("~5 ms, ~~", "~5 ms, ~~"),
            ("**open", "**open"),
            ("`open", "`open"),
            (
                "[1] [note](not a url) [x](/relative)",
                "[1] [note](not a url) [x](/relative)",
            ),
            (r"\*starred\* C:\dir", r"*starred* C:\dir"),
            ("a <br> b https://", "a <br> b https://"),
            ("größe 😀", "größe 😀"),
            ("", " "),
        ] {
            assert_eq!(
                table_cell(cell),
                json!({ "type": "raw_text", "text": text }),
                "{cell}"
            );
        }
    }

    #[test]
    fn deeply_nested_marks_do_not_exhaust_the_stack() {
        let depth = 1_600;
        let cell = format!("{}{}", "*a ".repeat(depth), "b* ".repeat(depth));
        let shown = cell.replace('*', "");
        assert_eq!(
            table_cell(cell.trim_end()),
            rich(&json!([{"type": "text", "text": shown.trim_end(), "style": {"italic": true}}]))
        );
    }
}
