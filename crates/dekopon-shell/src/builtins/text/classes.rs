use crate::builtins::awk::Bracket;

// In GNU C.UTF-8 nonbreaking spaces are graphic and only ASCII digits belong to [:digit:].
const SPACE: &str = r"[\t-\r\pZ--\xA0\u2007\u202F]";
pub(super) const WORD: &str = r"[\p{Alphabetic}\p{Nd}_]";

const ALPHA: &str = r"[\p{Alphabetic}\p{Nd}--0-9]";

pub(super) const NAMED: &[(&str, &str)] = &[
    ("alnum", r"[\p{Alphabetic}\p{Nd}]"),
    ("alpha", ALPHA),
    ("blank", r"[\t\p{Zs}--\xA0\u2007\u202F]"),
    ("cntrl", r"[\p{Cc}\p{Zl}\p{Zp}]"),
    ("digit", "[0-9]"),
    ("graph", r"[^\p{Cc}\p{Cn}[\pZ--\xA0\u2007\u202F]]"),
    ("lower", r"[\p{Lowercase}\p{Lt}]"),
    ("print", r"[^\p{Cc}\p{Cn}\p{Zl}\p{Zp}]"),
    (
        "punct",
        r"[^\p{Cc}\p{Cn}[\pZ--\xA0\u2007\u202F]\p{Alphabetic}\p{Nd}]",
    ),
    ("space", SPACE),
    ("upper", r"[\p{Uppercase}\p{Lt}]"),
    ("xdigit", "[0-9A-Fa-f]"),
];

fn push(output: &mut String, class: &str, negated: bool) {
    if negated {
        output.push_str("[^");
    }
    output.push_str(class);
    if negated {
        output.push(']');
    }
}

pub(super) fn translate(pattern: &str, ignore_case: bool) -> String {
    let mut output = String::with_capacity(pattern.len());
    let mut chars = pattern.chars();
    let mut bracket = Bracket::Outside;
    while let Some(c) = chars.next() {
        if c == '\\'
            && let Some(escape) = chars.next()
        {
            match escape {
                'd' | 'D' => push(&mut output, "[0-9]", escape == 'D'),
                'w' | 'W' => push(&mut output, WORD, escape == 'W'),
                's' | 'S' => push(&mut output, SPACE, escape == 'S'),
                _ => {
                    output.push(c);
                    output.push(escape);
                }
            }
            bracket.character(escape, true);
            continue;
        }
        if c == '['
            && bracket != Bracket::Outside
            && let Some((name, rest)) = chars
                .as_str()
                .strip_prefix(':')
                .and_then(|s| s.split_once(":]"))
        {
            let positive = name.strip_prefix('^').unwrap_or(name);
            if let Some(class) = match positive {
                "lower" | "upper" if ignore_case => Some(ALPHA),
                "word" => Some(WORD),
                _ => NAMED
                    .iter()
                    .find_map(|&(key, class)| (positive == key).then_some(class)),
            } {
                push(&mut output, class, positive != name);
                bracket = Bracket::Inside;
                chars = rest.chars();
                continue;
            }
        }
        output.push(c);
        bracket.character(c, false);
    }
    output
}
