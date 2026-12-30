use std::{collections::VecDeque, fmt, iter::Peekable};

use crate::{
    ast::{
        ArithExpr, Assigned, Assignment, HereDocument, Index, ListItem, MatchLength, Modifier,
        Parameter, Program, ReplaceMode, Side, Stream, Word, WordPart,
    },
    parser::{self, ParseError, Refusal},
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Token {
    pub kind: TokenKind,
    pub line: usize,
    pub offset: usize,
    pub end: usize,
}

#[cfg(test)]
thread_local! {
    pub(crate) static VISITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[derive(Clone)]
struct Chars<'a> {
    source: &'a str,
    offset: usize,
}

impl Iterator for Chars<'_> {
    type Item = (usize, char);

    fn next(&mut self) -> Option<Self::Item> {
        let character = self.source.get(self.offset..)?.chars().next()?;
        #[cfg(test)]
        VISITS.set(VISITS.get() + 1);
        let index = self.offset;
        self.offset += character.len_utf8();
        Some((index, character))
    }
}

#[derive(Clone, Copy)]
enum Grammar {
    Command,
    Expression,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Position {
    Command,
    Prefix,
    Argument,
    Keyword,
    Pattern,
    Conditional,
    List,
    Declaration,
}

impl Position {
    fn assigns(self) -> bool {
        match self {
            Self::Command | Self::Prefix => true,
            Self::Argument
            | Self::Keyword
            | Self::Pattern
            | Self::Conditional
            | Self::List
            | Self::Declaration => false,
        }
    }

    pub(crate) fn after_redirect(self) -> Self {
        match self {
            Self::Command | Self::Prefix => Self::Prefix,
            Self::Argument
            | Self::Keyword
            | Self::Pattern
            | Self::Conditional
            | Self::List
            | Self::Declaration => self,
        }
    }

    pub(crate) fn reserved(self, text: &str) -> Option<TokenKind> {
        let reserved = || {
            parser::RESERVED_WORDS
                .iter()
                .find(|reserved| **reserved == text)
                .map(|reserved| TokenKind::Reserved(reserved))
        };
        match self {
            Self::Command => match text {
                "{" => Some(TokenKind::LeftBrace),
                "}" => Some(TokenKind::RightBrace),
                "!" => Some(TokenKind::Bang),
                _ => reserved(),
            },
            Self::Keyword => reserved(),
            Self::Pattern => (text == "esac").then_some(TokenKind::Reserved("esac")),
            Self::Conditional => (text == "]]").then_some(TokenKind::Reserved("]]")),
            Self::Prefix | Self::Argument | Self::List | Self::Declaration => None,
        }
    }

    fn word(self, word: Word) -> TokenKind {
        if let Some(text) = word.as_literal() {
            if let Some(kind) = self.reserved(text) {
                return kind;
            }
            if let Some(number) = dekopon_core::AssetNumber::parse(text) {
                return TokenKind::Word(Word {
                    parts: vec![WordPart::Asset(number)],
                });
            }
        }
        TokenKind::Word(word)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TokenKind {
    Word(Word),
    Reserved(&'static str),
    Bang,
    Assignment(Assignment),
    CompoundAssignment { name: String, append: bool },
    KeyedItem(ListItem),
    Arithmetic(ArithExpr),
    Pipe,
    PipeBoth,
    Semicolon,
    DoubleSemicolon,
    Newline,
    AndAnd,
    OrOr,
    Ampersand,
    LeftParen,
    RightParen,
    LeftBrace,
    RightBrace,
    Redirect { source: Stream, append: bool },
    Duplicate { source: Stream, target: Stream },
    Less,
    HereDoc(HereDocument),
    LessParen,
}

impl fmt::Display for TokenKind {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let rendered = match self {
            Self::Word(word) => return write!(formatter, "word {}", word.describe()),
            Self::Reserved(word) => return write!(formatter, "`{word}`"),
            Self::Assignment(assignment) => {
                return write!(formatter, "assignment to {}", assignment.name);
            }
            Self::Bang => "!",
            Self::CompoundAssignment { name, .. } => {
                return write!(formatter, "array assignment to {name}");
            }
            Self::KeyedItem(_) => "array element `[subscript]=value`",
            Self::Arithmetic(_) => "arithmetic command `(( ... ))`",
            Self::HereDoc(_) => "here-document",
            Self::Pipe => "|",
            Self::PipeBoth => "|&",
            Self::Semicolon => ";",
            Self::DoubleSemicolon => ";;",
            Self::Newline => "newline",
            Self::AndAnd => "&&",
            Self::OrOr => "||",
            Self::Ampersand => "&",
            Self::LeftParen => "(",
            Self::RightParen => ")",
            Self::LeftBrace => "{",
            Self::RightBrace => "}",
            Self::Redirect { source, append } => {
                return write!(
                    formatter,
                    "{}{}",
                    source.descriptor(),
                    if *append { ">>" } else { ">" }
                );
            }
            Self::Duplicate { source, target } => {
                return write!(
                    formatter,
                    "{}>&{}",
                    source.descriptor(),
                    target.descriptor()
                );
            }
            Self::Less => "<",
            Self::LessParen => "<(",
        };
        formatter.write_str(rendered)
    }
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum LexError {
    Backtick,
    AnsiCQuoted,
    LocaleQuoted,
    AnchoredReplacement {
        name: String,
        anchor: char,
    },
    UnterminatedHereDocument {
        delimiter: String,
    },
    TrailingBackslash,
    UnterminatedSingleQuoted,
    HereString,
    IndirectExpansion,
    UnterminatedHereDelimiter,
    SplitHereDelimiter,
    ExpectedHereDelimiter,
    PositionalOutOfRange {
        digits: String,
    },
    PositionalLength {
        digits: String,
    },
    PositionalModifier {
        name: String,
    },
    ArgumentModifier {
        digits: String,
    },
    BracketArithmetic,
    EmptyParameter,
    SecondIndex {
        name: String,
    },
    UnterminatedParameter,
    LengthWithTransformation {
        name: String,
        first: char,
    },
    ColonInPattern {
        name: String,
        operator: char,
    },
    UnsupportedParameter {
        name: String,
        colon: bool,
        other: char,
    },
    OperatorInParameter {
        operator: Option<TokenKind>,
        character: char,
    },
    UnterminatedIndex,
    EmptyIndex,
    UnterminatedArithmetic,
    ArithmeticClosingText,
    DuplicationTarget,
    UnknownDescriptor,
    InputDuplication,
    ReadWriteRedirect,
    BothDuplication,
    CaseFallthrough,
    UnterminatedDoubleQuoted,
    UnterminatedHereBody,
    UnterminatedSubscript,
}

impl std::fmt::Display for LexError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Backtick => formatter.write_str("backtick command substitution is not supported; use `$( ... )`, which nests and quotes cleanly"),
            Self::AnsiCQuoted => formatter.write_str("ANSI-C quoting `$'...'` is not supported; put the literal character inside single quotes instead, as in a real tab or newline between `'` and `'`"),
            Self::LocaleQuoted => formatter.write_str("locale quoting `$\"...\"` is not supported; use plain double quotes, as in `\"...\"`"),
            Self::AnchoredReplacement { name, anchor } => write!(formatter, "the anchored replacement `${{{name}/{anchor}pattern/replacement}}` is not supported; this shell keeps `${{{name}/pattern/replacement}}`, `${{{name}//pattern/replacement}}`, and `#` and `%` to strip a prefix or suffix"),
            Self::UnterminatedHereDocument { delimiter } => write!(formatter, "unterminated here-document: the script ended before a line containing exactly {:?}", delimiter),
            Self::TrailingBackslash => formatter.write_str("script ends with a trailing backslash"),
            Self::UnterminatedSingleQuoted => formatter.write_str("unterminated single-quoted string"),
            Self::IndirectExpansion => formatter.write_str("indirect expansion `${!name}` is not supported; there is no way to name a variable through another, so use the name directly. `${!name[@]}` lists the keys of a list or table"),
            Self::HereString => formatter.write_str("the here-string `<<<` is not supported; pipe the value instead, as in `echo \"$x\" | cmd`, or use a here-document `<<EOF ... EOF`"),
            Self::UnterminatedHereDelimiter => formatter.write_str("unterminated quoted here-document delimiter"),
            Self::SplitHereDelimiter => formatter.write_str("a here-document delimiter cannot be split across lines; write it on the same line as `<<`"),
            Self::ExpectedHereDelimiter => formatter.write_str("expected a here-document delimiter after `<<`, as in `cat <<EOF`"),
            Self::PositionalOutOfRange { digits } => write!(formatter, "positional parameter ${digits} is out of range"),
            Self::PositionalLength { digits } => write!(formatter, "the length of a positional parameter `${{#{digits}}}` is not supported; copy it into a name first, as in `a=${{{digits}:-}}; echo ${{#a}}`"),
            Self::PositionalModifier { name } => write!(formatter, "modifiers on special parameters such as `${{{name}...}}` are not supported; copy the value into a name first, as in `a=${{{name}}}` and then `${{a:-x}}`, or use `shift` to drop leading arguments"),
            Self::ArgumentModifier { digits } => write!(formatter, "`${{{digits}:-word}}` and `${{{digits}-word}}` are the only modifiers on an argument; for another, copy the value into a name first, as in `a=${{{digits}:-}}` and then `${{a%.txt}}`"),
            Self::BracketArithmetic => formatter.write_str("the old arithmetic form `$[ ... ]` is not supported; use `$(( ... ))`"),
            Self::EmptyParameter => formatter.write_str("empty ${} parameter reference"),
            Self::SecondIndex { name } => write!(formatter, "${{{name}[...][...]}} has two indexes, and an array has one; read a field of JSON text with `jq`, as in `echo \"${name}\" | jq -r .a.b`"),
            Self::UnterminatedParameter => formatter.write_str("unterminated ${} parameter reference"),
            Self::LengthWithTransformation { name, first } => write!(formatter, "${{#{name}{first}...}} combines a length with a transformation; ask for one or the other"),
            Self::ColonInPattern { name, operator } => write!(formatter, "`${{{name}:{operator}...}}` is not a parameter expansion; drop the colon"),
            Self::UnsupportedParameter { name, colon, other } => write!(formatter,
                        "unsupported ${{{name}{}{other}...}} parameter expansion; this shell keeps \
                         ${{NAME}}, ${{NAME[index]}}, ${{#NAME}}, `:-`, `:=`, `:?`, `:+`, `#`, `%`, \
                         and `/`",
                        if *colon { ":" } else { "" }
                    ),
            Self::OperatorInParameter { operator, character } => write!(formatter, "`{}` is not allowed inside a ${{}} parameter expansion", operator.as_ref().map_or_else(|| character.to_string(), ToString::to_string)),
            Self::UnterminatedIndex => formatter.write_str("unterminated ${NAME[index]} reference"),
            Self::EmptyIndex => formatter.write_str("empty ${NAME[index]} reference"),
            Self::UnterminatedArithmetic => formatter.write_str("unterminated `(( ... ))`"),
            Self::ArithmeticClosingText => formatter.write_str("unexpected text between the closing parentheses of `(( ... ))`"),
            Self::DuplicationTarget => formatter.write_str("a duplication must name a stream: write `>&1` or `>&2`; to write a buffer use `> name`, `2> name`, or `&> name`"),
            Self::UnknownDescriptor => formatter.write_str("only descriptors 1 (the value stream) and 2 (the diagnostic stream) exist in this shell; there is nothing else to redirect"),
            Self::ReadWriteRedirect => formatter.write_str("read-write redirection `<>` is not supported; use `< NAME` for input or `> NAME` for output"),
            Self::InputDuplication => formatter.write_str("input duplication (`<&`) is not supported: there is no input descriptor to duplicate; pipe a value or `cat` a named buffer instead"),
            Self::BothDuplication => formatter.write_str("`&>&` is not a redirection: `&>` already sends both streams to one buffer, so there is no second stream left to duplicate"),
            Self::CaseFallthrough => formatter.write_str("`;&` and `;;&` are not supported: a `case` clause here runs alone and never falls through to the next; end every clause with `;;`"),
            Self::UnterminatedDoubleQuoted => formatter.write_str("unterminated double-quoted string"),
            Self::UnterminatedHereBody => formatter.write_str("unterminated here-document"),
            Self::UnterminatedSubscript => formatter.write_str("unterminated subscript: `name[` has no matching `]`"),
        }
    }
}

struct PendingHereDoc<'a> {
    delimiter: String,
    strip_tabs: bool,
    expand: bool,
    line: usize,
    depth: parser::depth::Depth<'a>,
    body: HereDocument,
}

#[derive(Clone, Copy)]
enum Enclosure {
    Bare,
    DoubleQuoted,
    HereDocument,
}

impl Enclosure {
    fn inside_double_quotes(self) -> Self {
        match self {
            Self::Bare | Self::DoubleQuoted => Self::DoubleQuoted,
            Self::HereDocument => Self::HereDocument,
        }
    }
}

pub(crate) struct Subscript {
    pub(crate) open: usize,
    pub(crate) end: usize,
    pub(crate) word: Word,
}

#[derive(Clone, Copy, PartialEq)]
enum Before {
    Name,
    Dollar,
    Other,
}

impl Before {
    fn next(self, character: char) -> Self {
        match self {
            Self::Name | Self::Dollar if parser::is_name_character(character) => self,
            Self::Other if parser::is_name_start(character) => Self::Name,
            Self::Name | Self::Dollar | Self::Other if character == '$' => Self::Dollar,
            Self::Name | Self::Dollar | Self::Other => Self::Other,
        }
    }
}

enum PendingAssignment {
    Name {
        name: String,
        subscript: Option<Word>,
        append: bool,
    },
    Keyed {
        subscript: Word,
        append: bool,
    },
}

#[derive(Default)]
enum Refusals {
    #[default]
    Raised,
    Deferred(Option<ParseError>),
}

impl Refusals {
    fn refuse(&mut self, error: ParseError) -> Result<(), ParseError> {
        match self {
            Self::Raised => Err(error),
            Self::Deferred(first) => {
                first.get_or_insert(error);
                Ok(())
            }
        }
    }

    fn first(self) -> Option<ParseError> {
        match self {
            Self::Raised => None,
            Self::Deferred(first) => first,
        }
    }
}

#[cfg(test)]
pub fn tokenize(source: &str) -> Result<Vec<Token>, ParseError> {
    Lexer::new(source, crate::parser::depth::test_depth(), 1).run()
}

pub(crate) struct Lexer<'a> {
    source: &'a str,
    chars: Peekable<Chars<'a>>,
    line: usize,
    tokens: VecDeque<Token>,
    parts: Vec<WordPart>,
    literal: String,
    word_started: bool,
    word_line: usize,
    word_offset: usize,
    token_offset: usize,
    pending_here_docs: Vec<PendingHereDoc<'a>>,
    depth: parser::depth::Depth<'a>,
    position: Position,
    assignment: Option<PendingAssignment>,
    literal_is_name: bool,
    refusals: Refusals,
    angle: Option<usize>,
    arithmetic: bool,
}

impl<'a> Lexer<'a> {
    pub(crate) fn new(source: &'a str, depth: parser::depth::Depth<'a>, start_line: usize) -> Self {
        Self {
            source,
            chars: Chars { source, offset: 0 }.peekable(),
            line: start_line,
            tokens: VecDeque::new(),
            parts: Vec::new(),
            literal: String::new(),
            word_started: false,
            word_line: start_line,
            word_offset: 0,
            token_offset: 0,
            pending_here_docs: Vec::new(),
            depth,
            position: Position::Argument,
            assignment: None,
            literal_is_name: false,
            refusals: Refusals::Raised,
            angle: None,
            arithmetic: false,
        }
    }

    #[cfg(test)]
    fn run(mut self) -> Result<Vec<Token>, ParseError> {
        let mut tokens = Vec::new();
        while let Some(token) = self.next_token(Position::Argument)? {
            tokens.push(token);
        }
        Ok(tokens)
    }

    pub(crate) fn set_parser_depth(&mut self, depth: parser::depth::Depth<'a>) {
        self.depth = depth;
    }

    pub(crate) fn bodies_pending(&self) -> bool {
        !self.pending_here_docs.is_empty()
    }

    pub(crate) fn bodies_read(&self) -> Result<(), ParseError> {
        match self.pending_here_docs.first() {
            None => Ok(()),
            Some(pending) => Err(ParseError::lexical(
                pending.line,
                LexError::UnterminatedHereDocument {
                    delimiter: pending.delimiter.clone(),
                },
            )),
        }
    }

    fn offset(&mut self) -> usize {
        self.chars
            .peek()
            .map_or(self.source.len(), |(index, _)| *index)
    }

    pub(crate) fn next_token(&mut self, position: Position) -> Result<Option<Token>, ParseError> {
        self.position = position;
        loop {
            if let Some(token) = self.tokens.pop_front() {
                return Ok(Some(token));
            }
            let Some(&(index, character)) = self.chars.peek() else {
                break;
            };
            self.token_offset = index;
            if character == '\n' && self.word_started {
                self.finish_word();
                continue;
            }
            self.chars.next();
            match character {
                '\n' => {
                    self.push(TokenKind::Newline);
                    self.line += 1;
                    self.read_pending_here_doc_bodies()?;
                }
                ' ' | '\t' | '\r' => self.finish_word(),
                '#' if !self.word_started => self.skip_comment(),
                '\\' => self.read_escape()?,
                '\'' => self.read_single_quoted()?,
                '"' => self.read_double_quoted(Enclosure::DoubleQuoted)?,
                '$' => self.read_dollar(index, Enclosure::Bare)?,
                // Backticks are rejected by name rather than falling through as literal text, since
                // silently treating them as text would make a script look like its command had run.
                '`' => self.read_backtick()?,
                '(' if self.position == Position::Command
                    && !self.word_started
                    && self.chars.peek().is_some_and(|(_, next)| *next == '(') =>
                {
                    self.chars.next();
                    let expression = self.read_arithmetic(index + "((".len())?;
                    self.push(TokenKind::Arithmetic(expression));
                }
                '|' | '&' | ';' | '<' | '>' | '(' | ')' => {
                    self.read_operator(character, Grammar::Command)?;
                }
                other => self.read_word_character(other)?,
            }
        }
        self.token_offset = self.source.len();
        self.finish_word();
        if let Some(token) = self.tokens.pop_front() {
            return Ok(Some(token));
        }
        self.bodies_read()?;
        Ok(None)
    }

    fn push(&mut self, kind: TokenKind) {
        let line = self.line;
        let offset = self.token_offset;
        let end = self.offset();
        self.tokens.push_back(Token {
            kind,
            line,
            offset,
            end,
        });
    }

    fn push_literal(&mut self, character: char) {
        self.begin_word();
        self.literal_is_name = if self.literal.is_empty() {
            parser::is_name_start(character)
        } else {
            self.literal_is_name && parser::is_name_character(character)
        };
        self.literal.push(character);
    }

    fn begin_word(&mut self) {
        if !self.word_started {
            self.word_started = true;
            self.word_line = self.line;
            self.word_offset = self.token_offset;
        }
    }

    fn flush_literal(&mut self) {
        if !self.literal.is_empty() {
            let literal = std::mem::take(&mut self.literal);
            self.parts.push(WordPart::Literal(literal));
        }
    }

    fn push_part(&mut self, part: WordPart) {
        self.begin_word();
        self.flush_literal();
        self.parts.push(part);
    }

    fn finish_word(&mut self) {
        if !self.word_started {
            return;
        }
        self.flush_literal();
        let value = Word {
            parts: std::mem::take(&mut self.parts),
        };
        let kind = match self.assignment.take() {
            Some(PendingAssignment::Name {
                name,
                subscript,
                append,
            }) => TokenKind::Assignment(Assignment {
                name,
                value: match subscript {
                    Some(subscript) => Assigned::Element { subscript, value },
                    None => Assigned::Word(value),
                },
                append,
            }),
            Some(PendingAssignment::Keyed { subscript, append }) => {
                TokenKind::KeyedItem(ListItem::Keyed {
                    subscript,
                    value,
                    append,
                })
            }
            None => self.position.word(value),
        };
        self.end_word(kind);
    }

    fn end_word(&mut self, kind: TokenKind) {
        self.word_started = false;
        self.literal.clear();
        self.parts.clear();
        self.assignment = None;
        self.tokens.push_back(Token {
            kind,
            line: self.word_line,
            offset: self.word_offset,
            end: self.token_offset,
        });
    }

    fn read_word_character(&mut self, character: char) -> Result<(), ParseError> {
        let names = self.position.assigns()
            && self.assignment.is_none()
            && self.parts.is_empty()
            && !self.literal.is_empty()
            && self.literal_is_name;
        if character == '['
            && self.position == Position::List
            && self.assignment.is_none()
            && !self.word_started
        {
            return self.read_subscript();
        }
        if self.position == Position::Declaration
            && self.parts.is_empty()
            && !self.literal.is_empty()
            && self.literal_is_name
        {
            let append = character == '+';
            if (append && self.eat_joined("=(")) || (character == '=' && self.eat_joined("(")) {
                let name = std::mem::take(&mut self.literal);
                self.end_word(TokenKind::CompoundAssignment { name, append });
                return Ok(());
            }
        }
        if names {
            match character {
                '[' => return self.read_subscript(),
                '=' => {
                    self.read_assignment(false);
                    return Ok(());
                }
                '+' if self.eat_joined("=") => {
                    self.read_assignment(true);
                    return Ok(());
                }
                _ => {}
            }
        }
        self.push_literal(character);
        Ok(())
    }

    fn eat_joined(&mut self, expected: &str) -> bool {
        let mut ahead = self.chars.clone();
        let mut lines = 0;
        for wanted in expected.chars() {
            loop {
                match ahead.next() {
                    Some((_, '\\')) if ahead.peek().is_some_and(|(_, next)| *next == '\n') => {
                        ahead.next();
                        lines += 1;
                    }
                    Some((_, character)) if character == wanted => break,
                    Some(_) | None => return false,
                }
            }
        }
        self.chars = ahead;
        self.line += lines;
        true
    }

    fn read_assignment(&mut self, append: bool) {
        let name = std::mem::take(&mut self.literal);
        if self.eat_joined("(") {
            self.end_word(TokenKind::CompoundAssignment { name, append });
            return;
        }
        self.assignment = Some(PendingAssignment::Name {
            name,
            subscript: None,
            append,
        });
    }

    fn read_subscript(&mut self) -> Result<(), ParseError> {
        let raised = std::mem::replace(&mut self.refusals, Refusals::Deferred(None));
        let name_length = self.literal.len();
        self.push_literal('[');
        let read = self.read_bracketed(LexError::UnterminatedSubscript);
        let deferred = std::mem::replace(&mut self.refusals, raised);
        read?;
        let append = if self.eat_joined("=") {
            false
        } else if self.eat_joined("+=") {
            true
        } else {
            return deferred.first().map_or(Ok(()), Err);
        };
        if let Some(refusal) = deferred.first() {
            return Err(refusal);
        }
        if self.eat_joined("(") {
            return Err(ParseError::refused(self.word_line, Refusal::ListToElement));
        }
        let (name, subscript) = self.take_bracketed(name_length);
        self.assignment = Some(if name.is_empty() {
            PendingAssignment::Keyed { subscript, append }
        } else {
            PendingAssignment::Name {
                name,
                subscript: Some(subscript),
                append,
            }
        });
        Ok(())
    }

    fn take_bracketed(&mut self, name_length: usize) -> (String, Word) {
        self.flush_literal();
        let mut parts = std::mem::take(&mut self.parts);
        let mut name = String::new();
        if let Some(WordPart::Literal(text)) = parts.first_mut() {
            name = text.drain(..name_length).collect();
            text.remove(0);
        }
        if let Some(WordPart::Literal(text)) = parts.last_mut() {
            text.pop();
        }
        parts.retain(|part| !matches!(part, WordPart::Literal(text) if text.is_empty()));
        (name, Word { parts })
    }

    // The text after a name's `[`, up to and with its `]`.
    fn read_item_subscript(&mut self) -> Result<Word, ParseError> {
        let line = self.line;
        self.in_parameter_lexer(line, |lexer| {
            lexer.arithmetic = true;
            lexer.push_literal('[');
            lexer.read_bracketed(LexError::UnterminatedSubscript)?;
            Ok(lexer.take_bracketed(0).1)
        })
    }

    pub(crate) fn read_key(&mut self) -> Result<Option<Word>, ParseError> {
        let word = self.read_item_subscript()?;
        Ok(self.chars.peek().is_none().then_some(word))
    }

    fn refused<T>(&mut self, error: ParseError, placeholder: T) -> Result<T, ParseError> {
        self.refusals.refuse(error)?;
        Ok(placeholder)
    }

    fn refused_rest<T>(
        &mut self,
        error: ParseError,
        line: usize,
        enclosure: Enclosure,
        placeholder: T,
    ) -> Result<T, ParseError> {
        self.refusals.refuse(error)?;
        self.read_modifier_word(line, &['}'], enclosure)?;
        Ok(placeholder)
    }

    fn resume(&mut self, offset: usize, line: usize) {
        self.chars = Chars {
            source: self.source,
            offset,
        }
        .peekable();
        self.line = line;
    }

    fn read_bracketed(&mut self, unterminated: LexError) -> Result<(), ParseError> {
        let opened = self.line;
        let mut depth = 0_usize;
        loop {
            let Some((index, character)) = self.chars.next() else {
                return Err(ParseError::lexical(opened, unterminated));
            };
            match character {
                ']' if depth == 0 => {
                    self.push_literal(']');
                    break;
                }
                '\\' => self.read_escape()?,
                '\'' => self.read_single_quoted()?,
                '"' => self.read_double_quoted(Enclosure::DoubleQuoted)?,
                '$' => self.read_dollar(index, Enclosure::Bare)?,
                '`' => self.read_backtick()?,
                '<' | '>' if self.opens_process_substitution(index) => {
                    self.read_process_substitution()?;
                }
                other => {
                    match other {
                        '[' => depth += 1,
                        ']' => depth -= 1,
                        '\n' => self.line += 1,
                        _ => {}
                    }
                    self.push_literal(other);
                }
            }
        }
        Ok(())
    }

    fn opens_process_substitution(&mut self, index: usize) -> bool {
        if self.arithmetic {
            return false;
        }
        let paired = self.angle.take().is_some_and(|end| {
            self.source.as_bytes()[end..index]
                .chunks(2)
                .all(|pair| pair == b"\\\n")
        });
        if paired {
            return false;
        }
        if self.eat_joined("(") {
            return true;
        }
        self.angle = Some(index + 1);
        false
    }

    fn read_process_substitution(&mut self) -> Result<(), ParseError> {
        self.refusals
            .refuse(ParseError::refused(self.line, Refusal::ProcessSubstitution))?;
        self.read_substitution()?;
        Ok(())
    }

    fn read_backtick(&mut self) -> Result<(), ParseError> {
        let opened = self.line;
        self.refusals
            .refuse(ParseError::lexical(opened, LexError::Backtick))?;
        loop {
            match self.chars.next() {
                Some((_, '`')) => return Ok(()),
                Some((_, '\\')) => self.skip_escaped(),
                Some((_, '\n')) => self.line += 1,
                Some(_) => {}
                None => return Err(ParseError::lexical(opened, LexError::Backtick)),
            }
        }
    }

    fn skip_comment(&mut self) {
        while let Some((_, character)) = self.chars.peek() {
            if *character == '\n' {
                return;
            }
            self.chars.next();
        }
    }

    fn read_escape(&mut self) -> Result<(), ParseError> {
        match self.chars.next() {
            Some((_, '\n')) => {
                self.line += 1;
                Ok(())
            }
            Some((_, character)) => {
                // An escaped character is recorded as a single-quoted part, not merged into literal
                // text, so a case pattern can tell an escaped asterisk from the bare wildcard
                // default, which would otherwise capture everything.
                self.push_part(WordPart::SingleQuoted(character.to_string()));
                Ok(())
            }
            None => Err(ParseError::lexical(self.line, LexError::TrailingBackslash)),
        }
    }

    fn read_single_quoted(&mut self) -> Result<(), ParseError> {
        let opened = self.line;
        let mut text = String::new();
        loop {
            match self.chars.next() {
                Some((_, '\'')) => break,
                Some((_, character)) => {
                    if character == '\n' {
                        self.line += 1;
                    }
                    text.push(character);
                }
                None => {
                    return Err(ParseError::lexical(
                        opened,
                        LexError::UnterminatedSingleQuoted,
                    ));
                }
            }
        }
        self.push_part(WordPart::SingleQuoted(text));
        Ok(())
    }

    fn read_double_quoted(&mut self, enclosure: Enclosure) -> Result<(), ParseError> {
        let parts =
            self.read_interpolated(Some('"'), LexError::UnterminatedDoubleQuoted, enclosure)?;
        self.push_part(WordPart::DoubleQuoted(parts));
        Ok(())
    }

    fn read_interpolated(
        &mut self,
        terminator: Option<char>,
        unterminated: LexError,
        enclosure: Enclosure,
    ) -> Result<Vec<WordPart>, ParseError> {
        let opened = self.line;
        let arithmetic = std::mem::take(&mut self.arithmetic);
        let escapable: &[char] = if terminator == Some('"') {
            &['"', '\\', '$', '`']
        } else {
            &['\\', '$', '`']
        };
        let mut parts = Vec::new();
        let mut literal = String::new();
        loop {
            let Some((index, character)) = self.chars.next() else {
                if terminator.is_none() {
                    break;
                }
                return Err(ParseError::lexical(opened, unterminated.clone()));
            };
            if Some(character) == terminator {
                break;
            }
            match character {
                '\\' => match self.chars.next() {
                    Some((_, escaped)) if escapable.contains(&escaped) => literal.push(escaped),
                    Some((_, '\n')) => self.line += 1,
                    Some((_, other)) => {
                        literal.push('\\');
                        literal.push(other);
                    }
                    None => {
                        if terminator.is_none() {
                            literal.push('\\');
                            break;
                        }
                        return Err(ParseError::lexical(opened, unterminated.clone()));
                    }
                },
                '$' => {
                    let part = self.read_dollar_part(index, enclosure)?;
                    match part {
                        Some(part) => {
                            if !literal.is_empty() {
                                parts.push(WordPart::Literal(std::mem::take(&mut literal)));
                            }
                            parts.push(part);
                        }
                        None => literal.push('$'),
                    }
                }
                '`' => self.read_backtick()?,
                other => {
                    if other == '\n' {
                        self.line += 1;
                    }
                    literal.push(other);
                }
            }
        }
        if !literal.is_empty() {
            parts.push(WordPart::Literal(literal));
        }
        self.arithmetic = arithmetic;
        Ok(parts)
    }

    fn read_here_doc_header(&mut self) -> Result<(), ParseError> {
        if self.chars.peek().map(|(_, character)| *character) == Some('<') {
            return Err(ParseError::lexical(self.line, LexError::HereString));
        }
        let strip_tabs = self.chars.peek().map(|(_, character)| *character) == Some('-');
        if strip_tabs {
            self.chars.next();
        }
        while matches!(
            self.chars.peek().map(|(_, character)| *character),
            Some(' ' | '\t')
        ) {
            self.chars.next();
        }

        let (delimiter, expand) = self.read_here_doc_delimiter()?;
        let body = HereDocument::default();
        self.pending_here_docs.push(PendingHereDoc {
            delimiter,
            strip_tabs,
            expand,
            line: self.line,
            depth: self.depth,
            body: body.clone(),
        });
        self.push(TokenKind::HereDoc(body));
        Ok(())
    }

    fn read_here_doc_delimiter(&mut self) -> Result<(String, bool), ParseError> {
        let line = self.line;
        let mut delimiter = String::new();
        let mut quoted = false;
        while let Some((_, character)) = self.chars.peek().copied() {
            match character {
                '\'' | '"' => {
                    self.chars.next();
                    quoted = true;
                    loop {
                        match self.chars.next() {
                            Some((_, closing)) if closing == character => break,
                            Some((_, '\n')) | None => {
                                return Err(ParseError::lexical(
                                    line,
                                    LexError::UnterminatedHereDelimiter,
                                ));
                            }
                            Some((_, other)) => delimiter.push(other),
                        }
                    }
                }
                '\\' => {
                    self.chars.next();
                    quoted = true;
                    match self.chars.next() {
                        // Folding a line continuation's newline into the here-document delimiter
                        // would create a terminator no body line could match, swallowing the rest
                        // of the script and skewing later line numbers.
                        Some((_, '\n')) => {
                            return Err(ParseError::lexical(line, LexError::SplitHereDelimiter));
                        }
                        Some((_, escaped)) => delimiter.push(escaped),
                        None => {
                            return Err(ParseError::lexical(line, LexError::TrailingBackslash));
                        }
                    }
                }
                other if other.is_ascii_alphanumeric() || matches!(other, '_' | '.' | '-') => {
                    delimiter.push(other);
                    self.chars.next();
                }
                _ => break,
            }
        }
        if delimiter.is_empty() {
            return Err(ParseError::lexical(line, LexError::ExpectedHereDelimiter));
        }
        Ok((delimiter, !quoted))
    }

    fn read_pending_here_doc_bodies(&mut self) -> Result<(), ParseError> {
        let pending = std::mem::take(&mut self.pending_here_docs);
        for specification in pending {
            let body_line = self.line;
            let body = self.read_here_doc_body(&specification)?;
            let parts = if specification.expand {
                Self::interpolate_here_doc_body(&body, body_line, specification.depth)?
            } else if body.is_empty() {
                Vec::new()
            } else {
                vec![WordPart::Literal(body)]
            };
            specification.body.fill(Word { parts });
        }
        Ok(())
    }

    fn read_here_doc_body(
        &mut self,
        specification: &PendingHereDoc<'_>,
    ) -> Result<String, ParseError> {
        let mut body = String::new();
        loop {
            let mut line = String::new();
            let mut terminated = false;
            let mut escaped = false;
            for (_, character) in self.chars.by_ref() {
                if character == '\n' {
                    self.line += 1;
                    if escaped {
                        line.pop();
                        escaped = false;
                        continue;
                    }
                    terminated = true;
                    break;
                }
                escaped = specification.expand && character == '\\' && !escaped;
                line.push(character);
            }

            // The <<- form strips leading tabs only, never spaces, from both body lines and the
            // terminator, letting a here-document be indented with its surrounding block.
            let content = if specification.strip_tabs {
                line.trim_start_matches('\t')
            } else {
                line.as_str()
            };
            if content == specification.delimiter {
                return Ok(body);
            }
            if !terminated {
                return Err(ParseError::lexical(
                    specification.line,
                    LexError::UnterminatedHereDocument {
                        delimiter: specification.delimiter.clone(),
                    },
                ));
            }
            body.push_str(content);
            body.push('\n');
        }
    }

    fn interpolate_here_doc_body(
        body: &str,
        line: usize,
        depth: parser::depth::Depth<'a>,
    ) -> Result<Vec<WordPart>, ParseError> {
        let mut lexer = Lexer::new(body, depth, line);
        lexer.read_interpolated(
            None,
            LexError::UnterminatedHereBody,
            Enclosure::HereDocument,
        )
    }

    fn read_dollar(&mut self, index: usize, enclosure: Enclosure) -> Result<(), ParseError> {
        match self.read_dollar_part(index, enclosure)? {
            Some(part) => self.push_part(part),
            None => self.push_literal('$'),
        }
        Ok(())
    }

    fn read_dollar_part(
        &mut self,
        dollar_index: usize,
        enclosure: Enclosure,
    ) -> Result<Option<WordPart>, ParseError> {
        let Some((_, next)) = self.chars.peek().copied() else {
            return Ok(None);
        };
        match next {
            '\'' => match enclosure {
                Enclosure::Bare => {
                    self.refusals
                        .refuse(ParseError::lexical(self.line, LexError::AnsiCQuoted))?;
                    self.chars.next();
                    self.skip_ansi_c_quoted()?;
                    Ok(Some(WordPart::Literal(String::new())))
                }
                Enclosure::DoubleQuoted | Enclosure::HereDocument => Ok(None),
            },
            '"' => match enclosure {
                Enclosure::Bare => {
                    self.refused(ParseError::lexical(self.line, LexError::LocaleQuoted), None)
                }
                Enclosure::DoubleQuoted | Enclosure::HereDocument => Ok(None),
            },
            '[' => {
                let line = self.line;
                self.refusals
                    .refuse(ParseError::lexical(line, LexError::BracketArithmetic))?;
                self.chars.next();
                self.in_parameter_lexer(line, |lexer| {
                    lexer.arithmetic = true;
                    lexer.read_bracketed(LexError::BracketArithmetic)
                })?;
                Ok(Some(WordPart::Literal(String::new())))
            }
            '(' => {
                self.chars.next();
                if self.chars.peek().map(|(_, character)| *character) == Some('(') {
                    self.chars.next();
                    let expression = self.read_arithmetic(dollar_index + "$((".len())?;
                    return Ok(Some(WordPart::Arithmetic(expression)));
                }
                Ok(Some(WordPart::CommandSubstitution(
                    self.read_substitution()?,
                )))
            }
            '{' => {
                self.chars.next();
                self.read_braced_parameter(enclosure).map(Some)
            }
            '?' => {
                self.chars.next();
                Ok(Some(WordPart::Parameter(Parameter::LastStatus)))
            }
            '!' => {
                self.chars.next();
                Ok(Some(WordPart::Parameter(Parameter::LastJob)))
            }
            '@' => {
                self.chars.next();
                Ok(Some(WordPart::Parameter(Parameter::AllPositional)))
            }
            '*' => {
                self.chars.next();
                Ok(Some(WordPart::Parameter(Parameter::AllPositionalJoined)))
            }
            '#' => {
                self.chars.next();
                Ok(Some(WordPart::Parameter(Parameter::PositionalCount)))
            }
            digit if digit.is_ascii_digit() => {
                self.chars.next();
                let position = usize::from(
                    digit
                        .to_digit(10)
                        .and_then(|value| u8::try_from(value).ok())
                        .unwrap_or_default(),
                );
                Ok(Some(WordPart::Parameter(Parameter::Positional(position))))
            }
            first if first.is_ascii_alphabetic() || first == '_' => {
                let name = self.read_name();
                Ok(Some(WordPart::Parameter(Parameter::Named {
                    name,
                    index: None,
                    modifier: Modifier::None,
                    length: false,
                })))
            }
            _ => Ok(None),
        }
    }

    fn read_substitution(&mut self) -> Result<Program, ParseError> {
        let start = self.offset();
        let substitution =
            parser::parse_substitution(&self.source[start..], self.depth, self.line)?;
        self.resume(start + substitution.end, substitution.line);
        Ok(substitution.program)
    }

    fn skip_ansi_c_quoted(&mut self) -> Result<(), ParseError> {
        let opened = self.line;
        loop {
            match self.chars.next() {
                Some((_, '\'')) => return Ok(()),
                Some((_, '\\')) => self.skip_escaped(),
                Some((_, '\n')) => self.line += 1,
                Some(_) => {}
                None => {
                    return Err(ParseError::lexical(
                        opened,
                        LexError::UnterminatedSingleQuoted,
                    ));
                }
            }
        }
    }

    fn skip_escaped(&mut self) {
        if let Some((_, '\n')) = self.chars.next() {
            self.line += 1;
        }
    }

    fn read_name(&mut self) -> String {
        let mut name = String::new();
        while let Some((_, character)) = self.chars.peek().copied() {
            if character.is_ascii_alphanumeric() || character == '_' {
                name.push(character);
                self.chars.next();
            } else {
                break;
            }
        }
        name
    }

    fn read_braced_parameter(&mut self, enclosure: Enclosure) -> Result<WordPart, ParseError> {
        let line = self.line;
        match self.chars.peek().map(|(_, character)| *character) {
            Some('?') => {
                self.chars.next();
                self.expect_positional_close(line, "?", enclosure)?;
                return Ok(WordPart::Parameter(Parameter::LastStatus));
            }
            Some('@') => {
                self.chars.next();
                self.expect_positional_close(line, "@", enclosure)?;
                return Ok(WordPart::Parameter(Parameter::AllPositional));
            }
            Some('*') => {
                self.chars.next();
                self.expect_positional_close(line, "*", enclosure)?;
                return Ok(WordPart::Parameter(Parameter::AllPositionalJoined));
            }
            Some('!') => {
                if let Some(keys) = self.read_keys() {
                    return Ok(WordPart::Parameter(keys));
                }
                return self.refused_rest(
                    ParseError::lexical(line, LexError::IndirectExpansion),
                    line,
                    enclosure,
                    WordPart::Literal(String::new()),
                );
            }
            Some('#') => {
                self.chars.next();
                if self.chars.peek().map(|(_, character)| *character) == Some('}') {
                    self.chars.next();
                    return Ok(WordPart::Parameter(Parameter::PositionalCount));
                }
                if self
                    .chars
                    .peek()
                    .is_some_and(|(_, character)| character.is_ascii_digit())
                {
                    let digits = self.read_digits();
                    return self.refused_rest(
                        ParseError::lexical(line, LexError::PositionalLength { digits }),
                        line,
                        enclosure,
                        WordPart::Literal(String::new()),
                    );
                }
                return self.read_named_parameter(line, true, enclosure);
            }
            Some(digit) if digit.is_ascii_digit() => {
                let digits = self.read_digits();
                let default = self.read_argument_default(line, &digits, enclosure)?;
                #[allow(
                    clippy::map_err_ignore,
                    reason = "the loop above accepted only ASCII digits, so overflow is the one \
                              reachable ParseIntError and the message already says out of range"
                )]
                let position = digits.parse::<usize>().map_err(|_| {
                    ParseError::lexical(line, LexError::PositionalOutOfRange { digits })
                });
                return match position {
                    Ok(position) => Ok(WordPart::Parameter(match default {
                        Some((colon, word)) => Parameter::PositionalDefault {
                            position,
                            colon,
                            word,
                        },
                        None => Parameter::Positional(position),
                    })),
                    Err(error) => self.refused(error, WordPart::Literal(String::new())),
                };
            }
            _ => {}
        }

        self.read_named_parameter(line, false, enclosure)
    }

    fn read_keys(&mut self) -> Option<Parameter> {
        let (offset, _) = *self.chars.peek()?;
        let rest = self.source.get(offset..)?.strip_prefix('!')?;
        let end = rest.find(|character| !parser::is_name_character(character))?;
        let (name, rest) = rest.split_at(end);
        let (index, close) = [(Index::Keys, "[@]}"), (Index::KeysJoined, "[*]}")]
            .into_iter()
            .find(|(_, close)| rest.starts_with(close))?;
        if !parser::is_valid_name(name) {
            return None;
        }
        self.resume(
            offset + '!'.len_utf8() + name.len() + close.len(),
            self.line,
        );
        Some(Parameter::Named {
            name: name.to_owned(),
            index: Some(index),
            modifier: Modifier::None,
            length: false,
        })
    }

    fn read_digits(&mut self) -> String {
        let mut digits = String::new();
        while let Some((_, character)) = self.chars.peek().copied() {
            if character.is_ascii_digit() {
                digits.push(character);
                self.chars.next();
            } else {
                break;
            }
        }
        digits
    }

    fn read_argument_default(
        &mut self,
        line: usize,
        digits: &str,
        enclosure: Enclosure,
    ) -> Result<Option<(bool, Word)>, ParseError> {
        let colon = self.eat_joined(":-");
        if colon || self.eat_joined("-") {
            let (word, _) = self.read_modifier_word(line, &['}'], enclosure)?;
            return Ok(Some((colon, word)));
        }
        let refusal = LexError::ArgumentModifier {
            digits: digits.to_owned(),
        };
        self.expect_parameter_close(line, refusal, enclosure)?;
        Ok(None)
    }

    fn expect_positional_close(
        &mut self,
        line: usize,
        name: &str,
        enclosure: Enclosure,
    ) -> Result<(), ParseError> {
        let refusal = LexError::PositionalModifier {
            name: name.to_owned(),
        };
        self.expect_parameter_close(line, refusal, enclosure)
    }

    fn expect_parameter_close(
        &mut self,
        line: usize,
        refusal: LexError,
        enclosure: Enclosure,
    ) -> Result<(), ParseError> {
        match self.chars.peek().map(|(_, character)| *character) {
            Some('}') => {
                self.chars.next();
                Ok(())
            }
            Some(_) => self.refused_rest(ParseError::lexical(line, refusal), line, enclosure, ()),
            None => Err(ParseError::lexical(line, LexError::UnterminatedParameter)),
        }
    }

    fn read_named_parameter(
        &mut self,
        line: usize,
        length: bool,
        enclosure: Enclosure,
    ) -> Result<WordPart, ParseError> {
        let name = self.read_name();
        if name.is_empty() {
            return self.refused_rest(
                ParseError::lexical(line, LexError::EmptyParameter),
                line,
                enclosure,
                WordPart::Literal(String::new()),
            );
        }

        let mut index = None;
        while self.chars.peek().map(|(_, character)| *character) == Some('[') {
            if index.is_some() {
                self.refusals.refuse(ParseError::lexical(
                    line,
                    LexError::SecondIndex { name: name.clone() },
                ))?;
            }
            self.chars.next();
            index = Some(self.read_index(line)?);
        }

        let modifier = self.read_modifier(line, &name, length, enclosure)?;
        Ok(WordPart::Parameter(Parameter::Named {
            name,
            index,
            modifier,
            length,
        }))
    }

    fn read_modifier(
        &mut self,
        line: usize,
        name: &str,
        length: bool,
        enclosure: Enclosure,
    ) -> Result<Modifier, ParseError> {
        let first = match self.chars.peek().map(|(_, character)| *character) {
            Some('}') => {
                self.chars.next();
                return Ok(Modifier::None);
            }
            Some(character) => character,
            None => return Err(ParseError::lexical(line, LexError::UnterminatedParameter)),
        };
        if length {
            return self.refused_rest(
                ParseError::lexical(
                    line,
                    LexError::LengthWithTransformation {
                        name: name.to_owned(),
                        first,
                    },
                ),
                line,
                enclosure,
                Modifier::None,
            );
        }
        let colon = first == ':';
        if colon {
            self.chars.next();
        }
        let Some(operator) = self.chars.peek().map(|(_, character)| *character) else {
            return Err(ParseError::lexical(line, LexError::UnterminatedParameter));
        };

        // bash removes quotes from a `?` message and from patterns even inside double quotes.
        let modifier = match operator {
            '-' => {
                self.chars.next();
                Modifier::Default {
                    colon,
                    word: self.read_modifier_word(line, &['}'], enclosure)?.0,
                }
            }
            '=' => {
                self.chars.next();
                Modifier::Assign {
                    colon,
                    word: self.read_modifier_word(line, &['}'], enclosure)?.0,
                }
            }
            '?' => {
                self.chars.next();
                let word = self.read_modifier_word(line, &['}'], Enclosure::Bare)?.0;
                Modifier::Require {
                    colon,
                    word: (!word.parts.is_empty()).then_some(word),
                }
            }
            '+' => {
                self.chars.next();
                Modifier::Alternate {
                    colon,
                    word: self.read_modifier_word(line, &['}'], enclosure)?.0,
                }
            }
            '#' | '%' | '/' if colon => {
                return self.refused_rest(
                    ParseError::lexical(
                        line,
                        LexError::ColonInPattern {
                            name: name.to_owned(),
                            operator,
                        },
                    ),
                    line,
                    enclosure,
                    Modifier::None,
                );
            }
            '#' | '%' => {
                self.chars.next();
                let length = if self.chars.peek().map(|(_, character)| *character) == Some(operator)
                {
                    self.chars.next();
                    MatchLength::Longest
                } else {
                    MatchLength::Shortest
                };
                let pattern = self.read_modifier_word(line, &['}'], Enclosure::Bare)?.0;
                match parser::shell_pattern(pattern, line) {
                    Ok(pattern) => Modifier::Strip {
                        side: if operator == '#' {
                            Side::Prefix
                        } else {
                            Side::Suffix
                        },
                        length,
                        pattern,
                    },
                    Err(error) => return self.refused(error, Modifier::None),
                }
            }
            '/' => {
                self.chars.next();
                let mode = if self.chars.peek().map(|(_, character)| *character) == Some('/') {
                    self.chars.next();
                    ReplaceMode::All
                } else if let Some((_, anchor @ ('#' | '%'))) = self.chars.peek().copied() {
                    return self.refused_rest(
                        ParseError::lexical(
                            line,
                            LexError::AnchoredReplacement {
                                name: name.to_owned(),
                                anchor,
                            },
                        ),
                        line,
                        enclosure,
                        Modifier::None,
                    );
                } else {
                    ReplaceMode::First
                };
                let (pattern, terminator) =
                    self.read_modifier_word(line, &['/', '}'], Enclosure::Bare)?;
                let replacement = if terminator == '/' {
                    self.read_modifier_word(line, &['}'], Enclosure::Bare)?.0
                } else {
                    Word { parts: Vec::new() }
                };
                match parser::shell_pattern(pattern, line) {
                    Ok(pattern) => Modifier::Replace {
                        mode,
                        pattern,
                        replacement,
                    },
                    Err(error) => return self.refused(error, Modifier::None),
                }
            }
            other => {
                return self.refused_rest(
                    ParseError::lexical(
                        line,
                        LexError::UnsupportedParameter {
                            name: name.to_owned(),
                            colon,
                            other,
                        },
                    ),
                    line,
                    enclosure,
                    Modifier::None,
                );
            }
        };
        Ok(modifier)
    }

    fn read_modifier_word(
        &mut self,
        line: usize,
        terminators: &[char],
        enclosure: Enclosure,
    ) -> Result<(Word, char), ParseError> {
        if self.chars.next_if(|(_, ch)| *ch == '}').is_some() {
            return Ok((Word::default(), '}'));
        }
        self.in_parameter_lexer(line, |lexer| {
            // In `${x////-}` Bash takes the first slash after `//` as pattern text.
            if terminators.contains(&'/') && lexer.chars.next_if(|(_, ch)| *ch == '/').is_some() {
                lexer.push_literal('/');
            }
            lexer.read_parameter_word(line, terminators, enclosure)
        })
    }

    fn in_parameter_lexer<T>(
        &mut self,
        line: usize,
        read: impl FnOnce(&mut Lexer<'a>) -> Result<T, ParseError>,
    ) -> Result<T, ParseError> {
        let mut lexer = Lexer::new(self.source, self.depth.parameter(line)?, self.line);
        lexer.arithmetic = self.arithmetic;
        lexer.chars = self.chars.clone();
        lexer.refusals = std::mem::take(&mut self.refusals);
        let result = read(&mut lexer);
        self.chars = lexer.chars;
        self.line = lexer.line;
        self.refusals = lexer.refusals;
        result
    }

    fn read_parameter_word(
        &mut self,
        line: usize,
        terminators: &[char],
        enclosure: Enclosure,
    ) -> Result<(Word, char), ParseError> {
        let mut braces = 0_usize;
        loop {
            let Some((index, character)) = self.chars.next() else {
                return Err(ParseError::lexical(line, LexError::UnterminatedParameter));
            };
            if braces == 0 && terminators.contains(&character) {
                self.flush_literal();
                return Ok((
                    Word {
                        parts: std::mem::take(&mut self.parts),
                    },
                    character,
                ));
            }
            match character {
                '\'' => match enclosure {
                    Enclosure::Bare => self.read_single_quoted()?,
                    Enclosure::DoubleQuoted | Enclosure::HereDocument => {
                        self.read_double_quoted_parameter_quote(enclosure)?;
                    }
                },
                '"' => self.read_double_quoted(enclosure.inside_double_quotes())?,
                '\\' => match enclosure {
                    Enclosure::Bare => self.read_escape()?,
                    Enclosure::DoubleQuoted | Enclosure::HereDocument => {
                        self.read_double_quoted_parameter_escape()?;
                    }
                },
                '$' => {
                    match enclosure {
                        Enclosure::DoubleQuoted => match self.chars.peek().map(|(_, next)| *next) {
                            Some('\'') => self
                                .refusals
                                .refuse(ParseError::lexical(self.line, LexError::AnsiCQuoted))?,
                            Some('"') => self
                                .refusals
                                .refuse(ParseError::lexical(self.line, LexError::LocaleQuoted))?,
                            _ => {}
                        },
                        Enclosure::Bare | Enclosure::HereDocument => {}
                    }
                    self.read_dollar(index, enclosure)?;
                }
                '`' => self.read_backtick()?,
                '<' | '>' if self.opens_process_substitution(index) => {
                    self.read_process_substitution()?;
                }
                '|' | '&' | ';' | '<' | '>' | '(' | ')' => self.refuse_operator(line, character)?,
                other => {
                    match other {
                        '{' => braces += 1,
                        '}' => braces = braces.saturating_sub(1),
                        '\n' => self.line += 1,
                        _ => {}
                    }
                    self.push_literal(other);
                }
            }
        }
    }

    fn refuse_operator(&mut self, line: usize, character: char) -> Result<(), ParseError> {
        let refusal = match self.read_operator(character, Grammar::Expression) {
            Ok(()) => ParseError::lexical(
                line,
                LexError::OperatorInParameter {
                    operator: self.tokens.back().map(|token| token.kind.clone()),
                    character,
                },
            ),
            Err(error) => error,
        };
        self.refusals.refuse(refusal)
    }

    // bash keeps these quotes as text and expands between them, yet a `}` between them does not
    // close the expansion.
    fn read_double_quoted_parameter_quote(
        &mut self,
        enclosure: Enclosure,
    ) -> Result<(), ParseError> {
        let opened = self.line;
        self.push_literal('\'');
        loop {
            let Some((index, character)) = self.chars.next() else {
                return Err(ParseError::lexical(
                    opened,
                    LexError::UnterminatedSingleQuoted,
                ));
            };
            match character {
                '\'' => {
                    self.push_literal('\'');
                    return Ok(());
                }
                '\\' if self.chars.peek().map(|(_, next)| *next) == Some('\'') => {
                    self.push_literal('\\');
                }
                '\\' => self.read_double_quoted_parameter_escape()?,
                '"' => self.read_double_quoted(enclosure.inside_double_quotes())?,
                '$' => self.read_dollar(index, enclosure)?,
                '`' => self.read_backtick()?,
                other => {
                    if other == '\n' {
                        self.line += 1;
                    }
                    self.push_literal(other);
                }
            }
        }
    }

    fn read_double_quoted_parameter_escape(&mut self) -> Result<(), ParseError> {
        match self.chars.next() {
            Some((_, '\n')) => self.line += 1,
            Some((_, escaped @ ('"' | '\\' | '$' | '`' | '}'))) => self.push_literal(escaped),
            Some((_, other)) => {
                self.push_literal('\\');
                self.push_literal(other);
            }
            None => {
                return Err(ParseError::lexical(self.line, LexError::TrailingBackslash));
            }
        }
        Ok(())
    }

    fn read_index(&mut self, line: usize) -> Result<Index, ParseError> {
        self.in_parameter_lexer(line, |lexer| lexer.read_index_words(line))
    }

    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "reshaped by the unit that next rewrites this"
    )]
    fn read_index_words(&mut self, line: usize) -> Result<Index, ParseError> {
        let start = self.offset();
        let mut brackets = 0_usize;
        let end = loop {
            let Some((index, character)) = self.chars.next() else {
                return Err(ParseError::lexical(line, LexError::UnterminatedIndex));
            };
            match character {
                ']' if brackets == 0 => break index,
                '\n' => {
                    self.push_literal(character);
                    self.line += 1;
                }
                '\\' => self.read_escape()?,
                '\'' => self.read_single_quoted()?,
                '"' => self.read_double_quoted(Enclosure::DoubleQuoted)?,
                '$' => self.read_dollar(index, Enclosure::Bare)?,
                '`' => self.read_backtick()?,
                '<' | '>' if self.opens_process_substitution(index) => {
                    self.read_process_substitution()?;
                }
                '|' | '&' | ';' | '<' | '>' | '(' | ')' => self.refuse_operator(line, character)?,
                other => {
                    match other {
                        '[' => brackets += 1,
                        ']' => brackets -= 1,
                        _ => {}
                    }
                    self.push_literal(other);
                }
            }
        };
        self.finish_word();
        match &self.source[start..end] {
            "@" => return Ok(Index::All),
            "*" => return Ok(Index::AllJoined),
            _ => {}
        }
        let word = std::mem::take(&mut self.tokens)
            .into_iter()
            .find_map(|token| match token.kind {
                TokenKind::Word(word) => Some(word),
                _ => None,
            });
        match word {
            Some(word) if !self.source[start..end].trim().is_empty() => Ok(Index::At(word)),
            Some(_) | None => {
                self.refused(ParseError::lexical(line, LexError::EmptyIndex), Index::All)
            }
        }
    }

    fn read_arithmetic(&mut self, start: usize) -> Result<ArithExpr, ParseError> {
        let line = self.line;
        let (body, subscripts) = self.read_balanced(start)?;
        match parser::parse_arithmetic(body, line, self.depth, subscripts) {
            Ok(expression) => Ok(expression),
            Err(error) => self.refused(error, ArithExpr::integer(0)),
        }
    }

    // Each subscript is read once, here: reading it again from the body would double the work at
    // every level of nesting.
    fn read_balanced(&mut self, start: usize) -> Result<(&'a str, Vec<Subscript>), ParseError> {
        let opened = self.line;
        let mut depth = 2_usize;
        let mut body_end = None;
        let mut subscripts = Vec::new();
        let mut before = Before::Other;
        loop {
            let Some((index, character)) = self.chars.next() else {
                return Err(ParseError::lexical(
                    opened,
                    LexError::UnterminatedArithmetic,
                ));
            };
            let named = before == Before::Name;
            before = before.next(character);
            match character {
                '[' if named => {
                    let word = self.read_item_subscript()?;
                    subscripts.push(Subscript {
                        open: index - start,
                        end: self.offset() - start,
                        word,
                    });
                }
                '\n' => self.line += 1,
                '\\' => self.skip_escaped(),
                '\'' => {
                    for (_, quoted) in self.chars.by_ref() {
                        if quoted == '\n' {
                            self.line += 1;
                        }
                        if quoted == '\'' {
                            break;
                        }
                    }
                }
                '"' => {
                    let line = self.line;
                    self.in_parameter_lexer(line, |lexer| {
                        lexer.read_interpolated(
                            Some('"'),
                            LexError::UnterminatedDoubleQuoted,
                            Enclosure::DoubleQuoted,
                        )
                    })?;
                }
                '`' => self.read_backtick()?,
                '$' if self.chars.peek().is_some_and(|(_, next)| *next == '\'') => {
                    self.chars.next();
                    self.skip_ansi_c_quoted()?;
                }
                '$' if self.substitution_follows() => {
                    self.chars.next();
                    self.read_substitution()?;
                }
                '(' => depth += 1,
                ')' => {
                    depth -= 1;
                    if depth == 1 && body_end.is_none() {
                        body_end = Some(index);
                    }
                    if depth == 0 {
                        let end = body_end.unwrap_or(index);
                        if index != end + ')'.len_utf8() {
                            self.refusals.refuse(ParseError::lexical(
                                opened,
                                LexError::ArithmeticClosingText,
                            ))?;
                        }
                        return Ok((&self.source[start..end], subscripts));
                    }
                }
                _ => {}
            }
        }
    }

    fn substitution_follows(&self) -> bool {
        let mut ahead = self.chars.clone();
        ahead.next().is_some_and(|(_, next)| next == '(')
            && ahead.peek().is_some_and(|(_, after)| *after != '(')
    }

    fn read_duplication(&mut self, source: Stream) -> Result<(), ParseError> {
        let target = match self.chars.peek().map(|(_, character)| *character) {
            Some('1') => Stream::Stdout,
            Some('2') => Stream::Stderr,
            _ => return Err(ParseError::lexical(self.line, LexError::DuplicationTarget)),
        };
        self.chars.next();
        if self
            .chars
            .peek()
            .is_some_and(|(_, character)| character.is_ascii_digit())
        {
            return Err(ParseError::lexical(self.line, LexError::UnknownDescriptor));
        }
        self.push(TokenKind::Duplicate { source, target });
        Ok(())
    }

    fn read_operator(&mut self, character: char, grammar: Grammar) -> Result<(), ParseError> {
        // A leading descriptor digit, as in 2>, belongs to the redirection operator, not to argv;
        // treating it as an ordinary word would redirect the command's own output where the script
        // never asked.
        let mut source = Stream::Stdout;
        let descriptor = match grammar {
            Grammar::Command => {
                matches!(character, '<' | '>')
                    && self.word_started
                    && self.assignment.is_none()
                    && self.parts.is_empty()
                    && !self.literal.is_empty()
                    && self.literal.chars().all(|digit| {
                        #[cfg(test)]
                        VISITS.set(VISITS.get() + 1);
                        digit.is_ascii_digit()
                    })
            }
            Grammar::Expression => false,
        };
        if descriptor {
            let digits = std::mem::take(&mut self.literal);
            self.word_started = false;
            source = match (character, digits.as_str()) {
                ('>', "1") => Stream::Stdout,
                ('>', "2") => Stream::Stderr,
                ('>', _) => {
                    return Err(ParseError::lexical(self.line, LexError::UnknownDescriptor));
                }
                _ => return Err(ParseError::lexical(self.line, LexError::InputDuplication)),
            };
        }
        self.finish_word();
        let next = self.chars.peek().map(|(_, character)| *character);
        if matches!((character, next), ('<', Some('&'))) {
            return Err(ParseError::lexical(self.line, LexError::InputDuplication));
        }
        if character == '>' && next == Some('&') {
            self.chars.next();
            return self.read_duplication(source);
        }
        let kind = match (character, next) {
            ('|', Some('|')) => {
                self.chars.next();
                TokenKind::OrOr
            }
            ('|', Some('&')) => {
                self.chars.next();
                TokenKind::PipeBoth
            }
            ('|', _) => TokenKind::Pipe,
            ('&', Some('&')) => {
                self.chars.next();
                TokenKind::AndAnd
            }
            ('&', Some('>')) => match grammar {
                Grammar::Command => {
                    self.chars.next();
                    if self.chars.peek().map(|(_, character)| *character) == Some('&') {
                        return Err(ParseError::lexical(self.line, LexError::BothDuplication));
                    }
                    let append = self.chars.peek().map(|(_, character)| *character) == Some('>');
                    if append {
                        self.chars.next();
                    }
                    TokenKind::Redirect {
                        source: Stream::Both,
                        append,
                    }
                }
                Grammar::Expression => TokenKind::Ampersand,
            },
            ('&', _) => TokenKind::Ampersand,
            (';', Some(';')) => {
                self.chars.next();
                if self.chars.peek().map(|(_, character)| *character) == Some('&') {
                    return Err(ParseError::lexical(self.line, LexError::CaseFallthrough));
                }
                TokenKind::DoubleSemicolon
            }
            (';', Some('&')) => {
                return Err(ParseError::lexical(self.line, LexError::CaseFallthrough));
            }
            (';', _) => TokenKind::Semicolon,
            ('>', Some('>')) => match grammar {
                Grammar::Command => {
                    self.chars.next();
                    TokenKind::Redirect {
                        source,
                        append: true,
                    }
                }
                Grammar::Expression => TokenKind::Redirect {
                    source,
                    append: false,
                },
            },
            ('>', _) => TokenKind::Redirect {
                source,
                append: false,
            },
            ('<', Some('>')) if matches!(grammar, Grammar::Command) => {
                return Err(ParseError::lexical(self.line, LexError::ReadWriteRedirect));
            }
            ('<', Some('<')) => match grammar {
                Grammar::Command => {
                    self.chars.next();
                    return self.read_here_doc_header();
                }
                Grammar::Expression => TokenKind::Less,
            },
            ('<', Some('(')) => {
                self.chars.next();
                TokenKind::LessParen
            }
            ('<', _) => TokenKind::Less,
            ('(', _) => TokenKind::LeftParen,
            (')', _) => TokenKind::RightParen,
            _ => unreachable!("read_operator is only called for operator characters"),
        };
        self.push(kind);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{
        Assigned, Assignment, Index, LexError, ListItem, Modifier, Parameter, ParseError, Position,
        Stream, TokenKind, Word, WordPart, tokenize,
    };

    fn kinds(source: &str) -> Vec<TokenKind> {
        tokenize(source)
            .expect("tokenizes")
            .into_iter()
            .map(|token| token.kind)
            .collect()
    }

    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "reshaped by the unit that next rewrites this"
    )]
    fn single_word(source: &str) -> Vec<WordPart> {
        match kinds(source).into_iter().next().expect("one token") {
            TokenKind::Word(word) => word.parts,
            other => panic!("expected a word, found {other}"),
        }
    }

    #[test]
    fn an_unquoted_whole_word_is_an_asset_part() {
        assert_eq!(
            single_word("chat-asset:3"),
            [WordPart::Asset(
                dekopon_core::AssetNumber::parse("chat-asset:3").unwrap()
            )]
        );
    }

    #[test]
    fn a_quoted_reference_is_literal_text() {
        assert_eq!(
            single_word("'chat-asset:3'"),
            [WordPart::SingleQuoted("chat-asset:3".to_owned())]
        );
        assert_eq!(
            single_word("\"chat-asset:3\""),
            [WordPart::DoubleQuoted(vec![WordPart::Literal(
                "chat-asset:3".to_owned()
            )])]
        );
    }

    #[test]
    fn an_escaped_reference_is_literal_text() {
        assert_eq!(
            single_word(r"chat\-asset:3"),
            [
                WordPart::Literal("chat".to_owned()),
                WordPart::SingleQuoted("-".to_owned()),
                WordPart::Literal("asset:3".to_owned())
            ]
        );
    }

    #[test]
    fn a_non_canonical_number_is_literal_text() {
        for text in [
            "chat-asset:03",
            "chat-asset:0",
            "chat-asset:18446744073709551616",
            "chat-asset:",
        ] {
            assert_eq!(single_word(text), [WordPart::Literal(text.to_owned())]);
        }
    }

    #[test]
    fn a_reference_inside_a_larger_word_is_literal_text() {
        for text in [
            "chat-asset:3x",
            "xchat-asset:3",
            "--image=chat-asset:3",
            "x=chat-asset:3",
        ] {
            assert_eq!(single_word(text), [WordPart::Literal(text.to_owned())]);
        }
        assert!(matches!(
            single_word("chat-asset:$n").as_slice(),
            [WordPart::Literal(_), WordPart::Parameter(_)]
        ));
    }

    #[test]
    fn a_reference_in_a_substitution_lexes_inside_it() {
        use crate::ast::{Command, Statement};
        let parts = single_word("$(echo chat-asset:3)");
        let [WordPart::CommandSubstitution(program)] = parts.as_slice() else {
            panic!("substitution");
        };
        let Statement::List(list) = &program.statements[0] else {
            panic!("list");
        };
        let Command::Simple(command) = &list.first.commands[0] else {
            panic!("simple command");
        };
        assert!(matches!(
            command.words[1].parts.as_slice(),
            [WordPart::Asset(_)]
        ));
    }

    fn here_doc_body(source: &str) -> Word {
        let TokenKind::HereDoc(body) = &kinds(source)[1] else {
            panic!("expected a here-document token: {source}");
        };
        body.body().expect("the body is read").clone()
    }

    #[test]
    fn a_here_document_body_is_literal_text() {
        assert_eq!(
            here_doc_body("cat <<EOF\nchat-asset:3\nEOF\n").parts,
            [WordPart::Literal("chat-asset:3\n".to_owned())]
        );
    }

    #[test]
    fn the_word_after_a_here_document_header_arrives_before_the_body_is_read() {
        let source = "cat <<E x\nbody\nE\n";
        let mut lexer = super::Lexer::new(source, crate::parser::depth::test_depth(), 1);
        let mut next = || {
            lexer
                .next_token(super::Position::Argument)
                .expect("lexes")
                .expect("a token")
                .kind
        };
        assert!(matches!(next(), TokenKind::Word(_)));
        assert!(matches!(next(), TokenKind::HereDoc(_)));
        assert_eq!(
            next(),
            TokenKind::Word(Word {
                parts: vec![WordPart::Literal("x".to_owned())]
            })
        );
        assert!(lexer.offset() <= source.find('\n').expect("a newline"));
    }

    #[test]
    fn parameter_word_newlines_preserve_following_diagnostic_lines() {
        let error = tokenize("echo \"${x:-a\nb}\"\n${y:^^}").expect_err("unsupported modifier");
        assert_eq!(
            error,
            ParseError::lexical(
                3,
                LexError::UnsupportedParameter {
                    name: "y".to_owned(),
                    colon: true,
                    other: '^'
                }
            )
        );
        assert_eq!(error.line(), 3);
    }

    #[test]
    fn splits_words_and_operators() {
        assert_eq!(
            kinds("echo hi | grep h && true"),
            vec![
                TokenKind::Word(super::Word {
                    parts: vec![WordPart::Literal("echo".to_owned())]
                }),
                TokenKind::Word(super::Word {
                    parts: vec![WordPart::Literal("hi".to_owned())]
                }),
                TokenKind::Pipe,
                TokenKind::Word(super::Word {
                    parts: vec![WordPart::Literal("grep".to_owned())]
                }),
                TokenKind::Word(super::Word {
                    parts: vec![WordPart::Literal("h".to_owned())]
                }),
                TokenKind::AndAnd,
                TokenKind::Word(super::Word {
                    parts: vec![WordPart::Literal("true".to_owned())]
                }),
            ]
        );
    }

    #[test]
    fn comments_run_to_end_of_line() {
        assert_eq!(
            kinds("echo a # trailing\necho b"),
            vec![
                TokenKind::Word(super::Word {
                    parts: vec![WordPart::Literal("echo".to_owned())]
                }),
                TokenKind::Word(super::Word {
                    parts: vec![WordPart::Literal("a".to_owned())]
                }),
                TokenKind::Newline,
                TokenKind::Word(super::Word {
                    parts: vec![WordPart::Literal("echo".to_owned())]
                }),
                TokenKind::Word(super::Word {
                    parts: vec![WordPart::Literal("b".to_owned())]
                }),
            ]
        );
    }

    #[test]
    fn a_hash_inside_a_word_is_literal() {
        assert_eq!(
            single_word("a#b"),
            vec![WordPart::Literal("a#b".to_owned())]
        );
    }

    #[test]
    fn single_quotes_are_fully_literal() {
        assert_eq!(
            single_word(r#"'$VAR $(cmd) \n'"#),
            vec![WordPart::SingleQuoted(r"$VAR $(cmd) \n".to_owned())]
        );
    }

    #[test]
    fn double_quotes_interpolate_parameters_and_substitutions() {
        assert_eq!(
            single_word(r#""a ${NAME} $(echo b)""#),
            vec![WordPart::DoubleQuoted(vec![
                WordPart::Literal("a ".to_owned()),
                WordPart::Parameter(Parameter::Named {
                    name: "NAME".to_owned(),
                    index: None,
                    modifier: Modifier::None,
                    length: false,
                }),
                WordPart::Literal(" ".to_owned()),
                WordPart::CommandSubstitution(crate::parser::parse("echo b").expect("program")),
            ])]
        );
    }

    #[test]
    fn nested_command_substitution_keeps_its_full_body() {
        assert_eq!(
            single_word("$(echo $(echo inner) ')' )"),
            vec![WordPart::CommandSubstitution(
                crate::parser::parse("echo $(echo inner) ')' ").expect("program")
            )]
        );
    }

    #[test]
    fn arithmetic_expansion_is_distinguished_from_command_substitution() {
        assert_eq!(
            single_word("$(( 1 + (2 * 3) ))"),
            vec![WordPart::Arithmetic(
                crate::ast::ArithExpr::binary(
                    crate::ast::ArithBinaryOp::Add,
                    crate::ast::ArithExpr::integer(1),
                    crate::ast::ArithExpr::binary(
                        crate::ast::ArithBinaryOp::Multiply,
                        crate::ast::ArithExpr::integer(2),
                        crate::ast::ArithExpr::integer(3),
                    )
                    .expect("bounded product"),
                )
                .expect("bounded sum")
            )]
        );
    }

    #[test]
    fn indexed_parameters_capture_their_index_word() {
        let parts = single_word("${obj[key]}");
        let WordPart::Parameter(Parameter::Named { name, index, .. }) = &parts[0] else {
            panic!("expected an indexed parameter, found {parts:?}");
        };
        assert_eq!(name, "obj");
        assert_eq!(
            *index,
            Some(Index::At(Word {
                parts: vec![WordPart::Literal("key".to_owned())]
            }))
        );

        let parts = single_word("${list[@]}");
        let WordPart::Parameter(Parameter::Named { index, .. }) = &parts[0] else {
            panic!("expected an indexed parameter, found {parts:?}");
        };
        assert_eq!(*index, Some(Index::All));
    }

    #[test]
    fn every_dropped_parameter_expansion_is_rejected_by_name() {
        for (source, expected) in [
            (
                "echo ${arr[@][0]}",
                LexError::SecondIndex {
                    name: "arr".to_owned(),
                },
            ),
            (
                "echo ${obj[a][b]}",
                LexError::SecondIndex {
                    name: "obj".to_owned(),
                },
            ),
            (
                "echo ${#items:-x}",
                LexError::LengthWithTransformation {
                    name: "items".to_owned(),
                    first: ':',
                },
            ),
            (
                "echo ${name:#a}",
                LexError::ColonInPattern {
                    name: "name".to_owned(),
                    operator: '#',
                },
            ),
            (
                "echo ${name^^}",
                LexError::UnsupportedParameter {
                    name: "name".to_owned(),
                    colon: false,
                    other: '^',
                },
            ),
            (
                "echo ${name@Q}",
                LexError::UnsupportedParameter {
                    name: "name".to_owned(),
                    colon: false,
                    other: '@',
                },
            ),
            (
                "echo ${x/#ab/X}",
                LexError::AnchoredReplacement {
                    name: "x".to_owned(),
                    anchor: '#',
                },
            ),
            (
                "echo ${x/%ab/X}",
                LexError::AnchoredReplacement {
                    name: "x".to_owned(),
                    anchor: '%',
                },
            ),
            ("echo ${}", LexError::EmptyParameter),
            ("echo ${!x}", LexError::IndirectExpansion),
            ("echo ${name", LexError::UnterminatedParameter),
            (
                "echo ${name:-a|b}",
                LexError::OperatorInParameter {
                    operator: Some(TokenKind::Pipe),
                    character: '|',
                },
            ),
            (
                "echo ${name:-a;b}",
                LexError::OperatorInParameter {
                    operator: Some(TokenKind::Semicolon),
                    character: ';',
                },
            ),
            (
                "echo ${name:-a&b}",
                LexError::OperatorInParameter {
                    operator: Some(TokenKind::Ampersand),
                    character: '&',
                },
            ),
            (
                "echo ${name:-a<b}",
                LexError::OperatorInParameter {
                    operator: Some(TokenKind::Less),
                    character: '<',
                },
            ),
            (
                "echo ${name:-a>b}",
                LexError::OperatorInParameter {
                    operator: Some(TokenKind::Redirect {
                        source: Stream::Stdout,
                        append: false,
                    }),
                    character: '>',
                },
            ),
            (
                "echo ${name:-a(b}",
                LexError::OperatorInParameter {
                    operator: Some(TokenKind::LeftParen),
                    character: '(',
                },
            ),
            (
                "echo ${name:-a)b}",
                LexError::OperatorInParameter {
                    operator: Some(TokenKind::RightParen),
                    character: ')',
                },
            ),
            (
                "echo ${name:-a<<b}",
                LexError::OperatorInParameter {
                    operator: Some(TokenKind::Less),
                    character: '<',
                },
            ),
            (
                "echo ${name[1<<2]}",
                LexError::OperatorInParameter {
                    operator: Some(TokenKind::Less),
                    character: '<',
                },
            ),
            (
                "echo ${name[x|]}",
                LexError::OperatorInParameter {
                    operator: Some(TokenKind::Pipe),
                    character: '|',
                },
            ),
        ] {
            let error = tokenize(source)
                .map(|tokens| format!("{tokens:?}"))
                .expect_err(source);
            assert_eq!(error, ParseError::lexical(1, expected), "{source}");
        }
    }

    #[test]
    fn positional_modifiers_and_bracket_arithmetic_are_rejected_by_name() {
        for (source, expected) in [
            (
                "echo ${#1}",
                LexError::PositionalLength {
                    digits: "1".to_owned(),
                },
            ),
            (
                "echo ${#12}",
                LexError::PositionalLength {
                    digits: "12".to_owned(),
                },
            ),
            (
                "echo ${1:+x}",
                LexError::ArgumentModifier {
                    digits: "1".to_owned(),
                },
            ),
            (
                "echo ${1#x}",
                LexError::ArgumentModifier {
                    digits: "1".to_owned(),
                },
            ),
            ("echo ${1:-x", LexError::UnterminatedParameter),
            (
                "echo ${@:2}",
                LexError::PositionalModifier {
                    name: "@".to_owned(),
                },
            ),
            (
                "echo ${*:1}",
                LexError::PositionalModifier {
                    name: "*".to_owned(),
                },
            ),
            (
                "echo ${?:-0}",
                LexError::PositionalModifier {
                    name: "?".to_owned(),
                },
            ),
            ("echo ${1", LexError::UnterminatedParameter),
            ("echo $[1+2]", LexError::BracketArithmetic),
            ("echo \"$[1+2]\"", LexError::BracketArithmetic),
        ] {
            let error = tokenize(source)
                .map(|tokens| format!("{tokens:?}"))
                .expect_err(source);
            assert_eq!(error, ParseError::lexical(1, expected), "{source}");
        }
        assert_eq!(
            tokenize("cat <<EOF\n$[1+2]\nEOF\n"),
            Err(ParseError::lexical(2, LexError::BracketArithmetic))
        );
    }

    #[test]
    fn dollar_quotes_are_refused_in_a_bare_word_and_stay_literal_where_bash_keeps_them() {
        for (source, expected) in [
            (r"printf '%s' $'a\tb'", LexError::AnsiCQuoted),
            (r"IFS=$'\n'", LexError::AnsiCQuoted),
            (r#"echo $"hello""#, LexError::LocaleQuoted),
            (r#"echo "${x:-$'a'}""#, LexError::AnsiCQuoted),
            (r#"echo "${x:+$'\n'}""#, LexError::AnsiCQuoted),
            (r#"echo "${x:=$"hi"}""#, LexError::LocaleQuoted),
        ] {
            let error = tokenize(source).expect_err(source);
            assert_eq!(error, ParseError::lexical(1, expected), "{source}");
        }
        assert_eq!(
            single_word(r#""$'a\tb'""#),
            vec![WordPart::DoubleQuoted(vec![WordPart::Literal(
                r"$'a\tb'".to_owned()
            )])]
        );
        let body = here_doc_body("cat <<EOF\n$'a\\tb' $\"hello\"\nEOF\n");
        assert_eq!(
            body.parts,
            vec![WordPart::Literal("$'a\\tb' $\"hello\"\n".to_owned())]
        );
        let body = here_doc_body("cat <<EOF\n${z:-$'a'}\nEOF\n");
        let [
            WordPart::Parameter(Parameter::Named { modifier, .. }),
            WordPart::Literal(_),
        ] = body.parts.as_slice()
        else {
            panic!("expected one parameter, found {:?}", body.parts);
        };
        assert_eq!(
            *modifier,
            Modifier::Default {
                colon: true,
                word: Word {
                    parts: vec![WordPart::Literal("$'a'".to_owned())],
                },
            }
        );
        for (body, literal) in [
            (r#"${x:-"${y:-$'a'}"}"#, r#"Literal("$'a'")"#),
            (r#"${x:-'"${y:-$'a'}"'}"#, r#"Literal("$'a'")"#),
            (r#"${x:-"${y:-$"hi"}"}"#, r#"Literal("$")"#),
        ] {
            let source = format!("cat <<EOF\n{body}\nEOF\n");
            let parsed = here_doc_body(&source);
            assert!(
                format!("{parsed:?}").contains(literal),
                "{source}: {parsed:?}"
            );
        }
        for (source, expected) in [
            (r#"echo "${x:-"${y:-$'a'}"}""#, LexError::AnsiCQuoted),
            (r#"echo "${x:-'"${y:-$"hi"}"'}""#, LexError::LocaleQuoted),
        ] {
            let error = tokenize(source).expect_err(source);
            assert_eq!(error, ParseError::lexical(1, expected), "{source}");
        }
        let global = single_word("${x//#ab/X}");
        let [WordPart::Parameter(Parameter::Named { modifier, .. })] = global.as_slice() else {
            panic!("expected one parameter");
        };
        assert_eq!(
            *modifier,
            Modifier::Replace {
                mode: super::ReplaceMode::All,
                pattern: Word {
                    parts: vec![WordPart::Literal("#ab".to_owned())],
                },
                replacement: Word {
                    parts: vec![WordPart::Literal("X".to_owned())],
                },
            }
        );
    }

    #[test]
    fn positional_parameters_cover_at_hash_and_star() {
        assert_eq!(
            single_word("$@"),
            vec![WordPart::Parameter(Parameter::AllPositional)]
        );
        assert_eq!(
            single_word("$*"),
            vec![WordPart::Parameter(Parameter::AllPositionalJoined)]
        );
        assert_eq!(
            single_word("${*}"),
            vec![WordPart::Parameter(Parameter::AllPositionalJoined)]
        );
        assert_eq!(
            single_word("$#"),
            vec![WordPart::Parameter(Parameter::PositionalCount)]
        );
    }

    #[test]
    fn backtick_substitution_is_rejected_by_name() {
        for source in ["echo `echo hi`", r#"echo "`echo hi`""#, "x=`date`"] {
            let error = tokenize(source).expect_err("backticks are dropped");
            assert_eq!(error, ParseError::lexical(1, LexError::Backtick));
        }
        assert_eq!(
            single_word(r"\`"),
            vec![WordPart::SingleQuoted("`".to_owned())]
        );
        assert_eq!(
            single_word("'`echo hi`'"),
            vec![WordPart::SingleQuoted("`echo hi`".to_owned())]
        );
    }

    #[test]
    fn file_descriptor_redirection_is_tokenized_per_stream() {
        assert!(kinds("echo hi 2>buf").contains(&TokenKind::Redirect {
            source: Stream::Stderr,
            append: false
        }));
        assert!(kinds("cmd 2>>buf").contains(&TokenKind::Redirect {
            source: Stream::Stderr,
            append: true
        }));
        assert!(kinds("cmd 1> buf").contains(&TokenKind::Redirect {
            source: Stream::Stdout,
            append: false
        }));
        assert!(kinds("cmd &> buf").contains(&TokenKind::Redirect {
            source: Stream::Both,
            append: false
        }));
        assert!(kinds("cmd &>> buf").contains(&TokenKind::Redirect {
            source: Stream::Both,
            append: true
        }));
        assert!(kinds("echo hi 2>&1").contains(&TokenKind::Duplicate {
            source: Stream::Stderr,
            target: Stream::Stdout
        }));
        assert!(kinds("echo hi >&2").contains(&TokenKind::Duplicate {
            source: Stream::Stdout,
            target: Stream::Stderr
        }));

        let separated = kinds("echo 2 > buf");
        assert!(separated.contains(&TokenKind::Redirect {
            source: Stream::Stdout,
            append: false
        }));
        assert!(separated.iter().any(|kind| matches!(
            kind,
            TokenKind::Word(word) if word.parts == vec![WordPart::Literal("2".to_owned())]
        )));

        assert!(!kinds("echo hi 2> buf").iter().any(|kind| matches!(
            kind,
            TokenKind::Word(word) if word.parts == vec![WordPart::Literal("2".to_owned())]
        )));
    }

    #[test]
    fn descriptors_this_shell_does_not_have_are_rejected_by_name() {
        for (source, expected) in [
            ("cmd 3> buf", LexError::UnknownDescriptor),
            ("cmd 2>&3", LexError::DuplicationTarget),
            ("cmd >&12", LexError::UnknownDescriptor),
            ("cmd 0< buf", LexError::InputDuplication),
            ("cmd <& 1", LexError::InputDuplication),
            ("cmd <> buf", LexError::ReadWriteRedirect),
            ("cmd &>& buf", LexError::BothDuplication),
            ("cmd >& buf", LexError::DuplicationTarget),
        ] {
            let error = tokenize(source).expect_err("rejected");
            assert_eq!(error, ParseError::lexical(1, expected), "{source}");
        }
    }

    #[test]
    fn case_clause_terminators_are_tokenized_and_fall_through_is_not() {
        assert!(kinds("a;;").contains(&TokenKind::DoubleSemicolon));
        for source in ["a;;&", "a;&"] {
            let error = tokenize(source).expect_err("fall-through is dropped");
            assert_eq!(error, ParseError::lexical(1, LexError::CaseFallthrough));
        }
    }

    #[test]
    fn a_here_document_collects_the_lines_after_its_operator() {
        let body = here_doc_body("cat <<EOF\nhello\nthere\nEOF\n");
        assert_eq!(
            body.parts,
            vec![WordPart::Literal("hello\nthere\n".to_owned())]
        );
    }

    #[test]
    fn an_unquoted_here_document_interpolates_and_a_quoted_one_does_not() {
        let expanded = here_doc_body("cat <<EOF\nid=$id\nEOF\n");
        assert_eq!(
            expanded.parts,
            vec![
                WordPart::Literal("id=".to_owned()),
                WordPart::Parameter(Parameter::Named {
                    name: "id".to_owned(),
                    index: None,
                    modifier: Modifier::None,
                    length: false,
                }),
                WordPart::Literal("\n".to_owned()),
            ]
        );

        for source in [
            "cat <<'EOF'\nid=$id\nEOF\n",
            "cat <<\"EOF\"\nid=$id\nEOF\n",
            "cat <<\\EOF\nid=$id\nEOF\n",
        ] {
            let literal = here_doc_body(source);
            assert_eq!(
                literal.parts,
                vec![WordPart::Literal("id=$id\n".to_owned())],
                "{source}"
            );
        }
    }

    #[test]
    fn a_here_document_body_keeps_backslashes_that_json_depends_on() {
        let body = here_doc_body("cat <<EOF\n{\"a\": \"\\\"x\\\"\"}\nEOF\n");
        assert_eq!(
            body.parts,
            vec![WordPart::Literal("{\"a\": \"\\\"x\\\"\"}\n".to_owned())]
        );
    }

    #[test]
    fn a_dash_here_document_strips_leading_tabs_from_body_and_terminator() {
        let body = here_doc_body("cat <<-EOF\n\t\tindented\n\tEOF\n");
        assert_eq!(body.parts, vec![WordPart::Literal("indented\n".to_owned())]);

        assert!(tokenize("cat <<-EOF\nbody\n    EOF\n").is_err());
    }

    #[test]
    fn the_rest_of_the_operator_line_is_ordinary_shell() {
        let tokens = kinds("cat <<EOF | jq .\n{\"a\":1}\nEOF\n");
        assert!(matches!(tokens[1], TokenKind::HereDoc(_)));
        assert!(tokens.contains(&TokenKind::Pipe));
    }

    #[test]
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "reshaped by the unit that next rewrites this"
    )]
    fn several_here_documents_on_one_line_read_their_bodies_in_order() {
        let tokens = kinds("f <<A <<B\nfirst\nA\nsecond\nB\n");
        let bodies = tokens
            .iter()
            .filter_map(|token| match token {
                TokenKind::HereDoc(body) => body.body().map(|word| word.parts.clone()),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(
            bodies,
            vec![
                vec![WordPart::Literal("first\n".to_owned())],
                vec![WordPart::Literal("second\n".to_owned())],
            ]
        );
    }

    #[test]
    fn a_diagnostic_inside_a_here_document_body_has_an_absolute_line() {
        let error = tokenize("echo one\ncat <<EOF\nbad `sub`\nEOF\n").expect_err("backticks");
        assert_eq!(error.line(), 3, "{error}");
    }

    #[test]
    fn a_here_document_delimiter_cannot_be_split_across_lines() {
        let error = tokenize("cat <<\\\nEOF\nbody\nEOF\n").expect_err("a split delimiter");
        assert_eq!(error, ParseError::lexical(1, LexError::SplitHereDelimiter));
    }

    #[test]
    fn malformed_here_documents_are_rejected_by_name() {
        for (source, expected) in [
            (
                "cat <<EOF\nbody\n",
                LexError::UnterminatedHereDocument {
                    delimiter: "EOF".to_owned(),
                },
            ),
            (
                "cat <<EOF",
                LexError::UnterminatedHereDocument {
                    delimiter: "EOF".to_owned(),
                },
            ),
            ("cat <<\n", LexError::ExpectedHereDelimiter),
            ("cat <<<\"$x\"", LexError::HereString),
        ] {
            let error = tokenize(source).expect_err(source);
            assert_eq!(error, ParseError::lexical(1, expected), "{source}");
        }
    }

    fn kind_at(source: &str, position: Position) -> TokenKind {
        super::Lexer::new(source, crate::parser::depth::test_depth(), 1)
            .next_token(position)
            .expect("lexes")
            .expect("a token")
            .kind
    }

    #[test]
    fn braces_bang_and_reserved_words_are_read_only_in_command_position() {
        for (source, command) in [
            ("{", TokenKind::LeftBrace),
            ("}", TokenKind::RightBrace),
            ("!", TokenKind::Bang),
            ("if", TokenKind::Reserved("if")),
        ] {
            assert_eq!(kind_at(source, Position::Command), command, "{source}");
            for position in [Position::Prefix, Position::Argument, Position::Pattern] {
                assert_eq!(
                    kind_at(source, position),
                    TokenKind::Word(Word {
                        parts: vec![WordPart::Literal(source.to_owned())]
                    }),
                    "{source} at {position:?}"
                );
            }
        }
        assert_eq!(
            kind_at("esac", Position::Pattern),
            TokenKind::Reserved("esac")
        );
        assert_eq!(
            kind_at("]]", Position::Conditional),
            TokenKind::Reserved("]]")
        );
        assert_eq!(kind_at("in", Position::Keyword), TokenKind::Reserved("in"));
        assert_eq!(
            kind_at("{a,b}", Position::Command),
            TokenKind::Word(Word {
                parts: vec![WordPart::Literal("{a,b}".to_owned())]
            })
        );
    }

    #[test]
    fn assignment_words_are_read_only_where_a_command_may_assign() {
        let literal = |text: &str| Word {
            parts: vec![WordPart::Literal(text.to_owned())],
        };
        let assignment = TokenKind::Assignment(Assignment {
            name: "out".to_owned(),
            value: Assigned::Word(literal("x")),
            append: true,
        });
        let element = TokenKind::Assignment(Assignment {
            name: "a".to_owned(),
            value: Assigned::Element {
                subscript: literal("1 + 1"),
                value: literal("x"),
            },
            append: false,
        });
        for position in [Position::Command, Position::Prefix] {
            assert_eq!(kind_at("out+=x", position), assignment);
            assert_eq!(kind_at("a[1 + 1]=x", position), element);
            assert_eq!(
                kind_at("a+=(x)", position),
                TokenKind::CompoundAssignment {
                    name: "a".to_owned(),
                    append: true
                }
            );
        }
        for position in [Position::Argument, Position::Pattern, Position::Conditional] {
            assert_eq!(
                kind_at("out+=x", position),
                TokenKind::Word(literal("out+=x"))
            );
        }
        assert_eq!(
            kind_at("[$i]+=v", Position::List),
            TokenKind::KeyedItem(ListItem::Keyed {
                subscript: Word {
                    parts: vec![WordPart::Parameter(Parameter::Named {
                        name: "i".to_owned(),
                        index: None,
                        modifier: Modifier::None,
                        length: false,
                    })],
                },
                value: literal("v"),
                append: true,
            })
        );
        assert_eq!(
            kind_at("x[0]=v", Position::List),
            TokenKind::Word(literal("x[0]=v"))
        );
    }

    #[test]
    fn globbing_characters_are_ordinary_literals() {
        assert_eq!(single_word("*"), vec![WordPart::Literal("*".to_owned())]);
        assert_eq!(
            single_word("a?[b]~"),
            vec![WordPart::Literal("a?[b]~".to_owned())]
        );
    }

    #[test]
    fn redirection_and_backgrounding_operators_are_tokenized_not_dropped() {
        assert!(kinds("echo hi > buf").contains(&TokenKind::Redirect {
            source: Stream::Stdout,
            append: false
        }));
        assert!(kinds("echo hi >> buf").contains(&TokenKind::Redirect {
            source: Stream::Stdout,
            append: true
        }));
        assert!(kinds("sleep 1 &").contains(&TokenKind::Ampersand));
        assert!(kinds("cat < f").contains(&TokenKind::Less));
        assert!(kinds("diff <(a) b").contains(&TokenKind::LessParen));
    }

    #[test]
    fn unterminated_quotes_are_reported_with_a_line() {
        let error = tokenize("echo 'open").expect_err("unterminated quote");
        assert_eq!(error.line(), 1);
        assert_eq!(
            error,
            ParseError::lexical(1, LexError::UnterminatedSingleQuoted)
        );
    }
}
