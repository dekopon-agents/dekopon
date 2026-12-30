use std::{cell::RefCell, sync::Arc};

pub(crate) mod depth;
mod nested;

use depth::Depth;
use nested::Construct;
mod refusal;
mod unexpanded;
use refusal::{Found, TooDeep};
pub(crate) use refusal::{ParseError, Refusal};

use crate::{
    ast::{
        AndOr, AndOrList, ArithBinaryOp, ArithExpr, ArithUnaryOp, Assigned, Assignment, Background,
        CaseClause, CaseStatement, Command, Conditional, ForLoop, FunctionDefinition, IfStatement,
        InputRedirect, ListItem, Pipeline, Place, Program, Redirect, RedirectTarget, Redirects,
        SimpleCommand, Statement, Stream, WhileLoop, Word, WordPart, Yields,
    },
    lexer::{Lexer, Position, Subscript, Token, TokenKind},
};

const MAX_NESTING_DEPTH: u32 = 64;

const MAX_ARITHMETIC_TOKENS: usize = 4_096;

pub(crate) const RESERVED_WORDS: &[&str] = &[
    "if", "then", "elif", "else", "fi", "for", "in", "do", "done", "while", "case", "esac",
    "until", "select", "function", "[[", "]]",
];

fn refused_keyword(word: &str) -> Option<Refusal> {
    match word {
        "select" => Some(Refusal::Select),
        "function" => Some(Refusal::FunctionKeyword),
        _ => None,
    }
}

pub(crate) fn is_keyword(word: &str) -> bool {
    Position::Command.reserved(word).is_some() && refused_keyword(word).is_none()
}

#[cfg(test)]
thread_local! {
    static SUBSTITUTION_PARSES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

// Two parses of one text number their jobs and functions alike, so a script can name one to its
// job's process.
#[derive(Debug, Default)]
pub(crate) struct Definitions {
    jobs: Vec<Arc<Statement>>,
    functions: Vec<Arc<Program>>,
}

fn number<T>(all: &[Arc<T>], wanted: &Arc<T>) -> Option<usize> {
    all.iter().position(|one| Arc::ptr_eq(one, wanted))
}

impl Definitions {
    pub(crate) fn job_number(&self, wanted: &Arc<Statement>) -> Option<usize> {
        number(&self.jobs, wanted)
    }

    pub(crate) fn job(&self, number: usize) -> Option<Arc<Statement>> {
        self.jobs.get(number).cloned()
    }

    pub(crate) fn function_number(&self, wanted: &Arc<Program>) -> Option<usize> {
        number(&self.functions, wanted)
    }

    pub(crate) fn function(&self, number: usize) -> Option<Arc<Program>> {
        self.functions.get(number).cloned()
    }
}

#[derive(Debug, Default)]
pub(crate) struct Script {
    pub(crate) text: Arc<str>,
    pub(crate) program: Program,
    pub(crate) definitions: Definitions,
}

impl Script {
    pub(crate) fn parse(text: &str) -> Result<Self, ParseError> {
        #[cfg(test)]
        {
            SUBSTITUTION_PARSES.set(0);
            crate::lexer::VISITS.set(0);
        }
        let definitions = RefCell::default();
        let program = parse_nested(text, Depth::top(&definitions), 1)?;
        Ok(Self {
            text: text.into(),
            program,
            definitions: definitions.into_inner(),
        })
    }
}

#[cfg(test)]
pub fn parse(source: &str) -> Result<Program, ParseError> {
    Script::parse(source).map(|script| script.program)
}

fn parse_nested(source: &str, depth: Depth<'_>, start_line: usize) -> Result<Program, ParseError> {
    let mut parser = Parser::new(source, depth, start_line);
    let result = parser
        .parse_program(&[])
        .and_then(|program| match parser.peek() {
            None => Ok(program),
            Some(token) => Err(ParseError::refused(
                token.line,
                Refusal::UnexpectedToken {
                    kind: token.kind.clone(),
                },
            )),
        });
    parser.settle(result)
}

pub(crate) struct Substitution {
    pub(crate) program: Program,
    pub(crate) end: usize,
    pub(crate) line: usize,
}

pub(crate) fn parse_substitution(
    source: &str,
    depth: Depth<'_>,
    line: usize,
) -> Result<Substitution, ParseError> {
    #[cfg(test)]
    SUBSTITUTION_PARSES.set(SUBSTITUTION_PARSES.get() + 1);
    let depth = depth.substitution(line)?;
    let mut parser = Parser::new(source, depth, line);
    parser.substitution = true;
    let result = parser.parse_program(&[]).and_then(|program| {
        parser
            .close_substitution(line)
            .map(|(end, line)| Substitution { program, end, line })
    });
    parser.settle(result)
}

fn check_duplication_order(redirects: &[Redirect], line: usize) -> Result<(), ParseError> {
    for (index, redirect) in redirects.iter().enumerate() {
        let RedirectTarget::Stream(copied @ Stream::Stderr) = redirect.target else {
            continue;
        };
        let reassigned = redirects[index + 1..].iter().any(|later| {
            matches!(later.target, RedirectTarget::Buffer { .. })
                && (later.source == copied || later.source == Stream::Both)
        });
        if reassigned {
            return Err(ParseError::refused(
                line,
                Refusal::DuplicationOrder {
                    source: redirect.source,
                    copied,
                },
            ));
        }
    }
    Ok(())
}

fn too_deep(line: usize, construct: Construct) -> ParseError {
    ParseError::TooDeep {
        line,
        refusal: TooDeep::Grammar { construct },
    }
}

struct Parser<'a> {
    source: &'a str,
    start_line: usize,
    tokens: Vec<Token>,
    position: usize,
    depth: Depth<'a>,
    lexer: Lexer<'a>,
    lex_error: Option<ParseError>,
    duplicate_here_doc: Option<ParseError>,
    substitution: bool,
    lex_position: Position,
}

impl<'a> Parser<'a> {
    fn new(source: &'a str, depth: Depth<'a>, start_line: usize) -> Self {
        Self {
            source,
            start_line,
            tokens: Vec::new(),
            position: 0,
            depth,
            lexer: Lexer::new(source, depth, start_line),
            lex_error: None,
            duplicate_here_doc: None,
            substitution: false,
            lex_position: Position::Command,
        }
    }

    fn token_at(&mut self, position: usize) -> Option<&Token> {
        while self.tokens.len() <= position && self.lex_error.is_none() {
            self.lexer.set_parser_depth(self.depth);
            match self.lexer.next_token(self.lex_position) {
                Ok(Some(token)) => self.tokens.push(token),
                Ok(None) => break,
                Err(error) => self.lex_error = Some(error),
            }
            if self.lex_error.is_none() && !self.lexer.bodies_pending() {
                self.lex_error = self.duplicate_here_doc.take();
            }
        }
        self.tokens.get(position)
    }

    fn peek(&mut self) -> Option<&Token> {
        self.token_at(self.position)
    }

    fn close_substitution(&mut self, line: usize) -> Result<(usize, usize), ParseError> {
        let Some(token) = self.peek() else {
            return Err(ParseError::refused(line, Refusal::UnterminatedSubstitution));
        };
        match &token.kind {
            TokenKind::RightParen => {
                let end = (token.offset + 1, token.line);
                self.lex_error = self.lexer.bodies_read().err();
                Ok(end)
            }
            kind @ (TokenKind::Word(_)
            | TokenKind::Reserved(_)
            | TokenKind::Bang
            | TokenKind::Assignment(_)
            | TokenKind::CompoundAssignment { .. }
            | TokenKind::KeyedItem(_)
            | TokenKind::Arithmetic(_)
            | TokenKind::Pipe
            | TokenKind::PipeBoth
            | TokenKind::Semicolon
            | TokenKind::DoubleSemicolon
            | TokenKind::Newline
            | TokenKind::AndAnd
            | TokenKind::OrOr
            | TokenKind::Ampersand
            | TokenKind::LeftParen
            | TokenKind::LeftBrace
            | TokenKind::RightBrace
            | TokenKind::Redirect { .. }
            | TokenKind::Duplicate { .. }
            | TokenKind::Less
            | TokenKind::HereDoc(_)
            | TokenKind::LessParen) => Err(ParseError::refused(
                token.line,
                Refusal::UnexpectedToken { kind: kind.clone() },
            )),
        }
    }

    fn settle<T>(&mut self, result: Result<T, ParseError>) -> Result<T, ParseError> {
        match self.lex_error.take() {
            Some(error) => Err(error),
            None => result.map_err(|refusal| self.duplicate_here_doc.take().unwrap_or(refusal)),
        }
    }

    fn peek_kind(&mut self) -> Option<&TokenKind> {
        self.peek().map(|token| &token.kind)
    }

    fn line(&mut self) -> usize {
        match self.peek() {
            Some(token) => token.line,
            None => self
                .tokens
                .last()
                .map_or(self.start_line, |token| token.line),
        }
    }

    fn as_written(&mut self) -> String {
        let source = self.source;
        self.peek()
            .and_then(|token| source.get(token.offset..token.end))
            .unwrap_or_default()
            .to_owned()
    }

    fn refuse_braces(&mut self, word: &Word) -> Result<(), ParseError> {
        if !unexpanded::has_brace_expansion(word) {
            return Ok(());
        }
        let refusal = Refusal::BraceExpansion {
            word: self.as_written(),
        };
        Err(ParseError::refused(self.line(), refusal))
    }

    fn refuse_expansions(&mut self, word: &Word) -> Result<(), ParseError> {
        self.refuse_braces(word)?;
        if !unexpanded::is_file_pattern(word) {
            return Ok(());
        }
        let refusal = Refusal::FilePattern {
            word: self.as_written(),
        };
        Err(ParseError::refused(self.line(), refusal))
    }

    fn skip_newlines(&mut self) {
        while matches!(self.peek_kind(), Some(TokenKind::Newline)) {
            self.position += 1;
        }
    }

    fn skip_separators(&mut self) {
        while matches!(
            self.peek_kind(),
            Some(TokenKind::Newline | TokenKind::Semicolon)
        ) {
            self.position += 1;
        }
    }

    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "reshaped by the unit that next rewrites this"
    )]
    fn peek_reserved(&mut self) -> Option<&'static str> {
        match self.peek_kind()? {
            TokenKind::Reserved(word) => Some(*word),
            _ => None,
        }
    }

    fn eat_reserved(&mut self, expected: &str) -> bool {
        if self.peek_reserved() == Some(expected) {
            self.position += 1;
            self.lex_position = Position::Command;
            return true;
        }
        false
    }

    fn expect_reserved(
        &mut self,
        expected: &'static str,
        context: Construct,
    ) -> Result<(), ParseError> {
        if self.eat_reserved(expected) {
            return Ok(());
        }
        let line = self.line();
        Err(ParseError::refused(
            line,
            Refusal::ExpectedReserved { expected, context },
        ))
    }

    fn parse_program(&mut self, terminators: &[&str]) -> Result<Program, ParseError> {
        self.parse_program_body(terminators)
    }

    fn parse_program_body(&mut self, terminators: &[&str]) -> Result<Program, ParseError> {
        let mut statements = Vec::new();
        loop {
            self.lex_position = Position::Command;
            self.skip_separators();
            if self.substitution && matches!(self.peek_kind(), Some(TokenKind::RightParen)) {
                break;
            }
            match self.peek_kind() {
                None | Some(TokenKind::RightBrace | TokenKind::DoubleSemicolon) => break,
                Some(_) => {}
            }
            if self
                .peek_reserved()
                .is_some_and(|reserved| terminators.contains(&reserved))
            {
                break;
            }
            let start = self.peek().map_or(0, |token| token.offset);
            let statement = self.parse_statement()?;
            if matches!(self.peek_kind(), Some(TokenKind::Ampersand)) {
                statements.push(self.background(statement, start)?);
                continue;
            }
            statements.push(statement);
            if self.substitution && matches!(self.peek_kind(), Some(TokenKind::RightParen)) {
                break;
            }
            let line = self.line();
            match self.peek_kind() {
                None
                | Some(
                    TokenKind::Newline
                    | TokenKind::Semicolon
                    | TokenKind::RightBrace
                    | TokenKind::DoubleSemicolon
                    | TokenKind::Reserved(_),
                ) => {}
                Some(other) => {
                    let other = other.clone();
                    return Err(ParseError::refused(
                        line,
                        Refusal::UnexpectedAfterCommand { other },
                    ));
                }
            }
        }
        Ok(Program { statements })
    }

    fn background(&mut self, statement: Statement, start: usize) -> Result<Statement, ParseError> {
        let line = self.line();
        if let Statement::Function(definition) = &statement {
            return Err(ParseError::refused(
                line,
                Refusal::BackgroundFunction {
                    name: definition.name.clone(),
                },
            ));
        }
        let source_end = self.source.len();
        let end = self.peek().map_or(source_end, |token| token.offset);
        self.position += 1;
        let text = self.source.get(start..end).unwrap_or_default().trim();
        let statement = Arc::new(statement);
        let definitions = self.depth.definitions;
        definitions.borrow_mut().jobs.push(Arc::clone(&statement));
        Ok(Statement::Background(Background {
            statement,
            text: Arc::from(text),
        }))
    }

    fn parse_statement(&mut self) -> Result<Statement, ParseError> {
        match self.peek_reserved() {
            Some("if" | "for" | "while" | "until" | "case" | "[[") => {
                return self.parse_and_or_list().map(Statement::List);
            }
            Some("esac") => {
                let line = self.line();
                return Err(ParseError::refused(line, Refusal::UnmatchedEsac));
            }
            Some(other) => {
                let reason =
                    refused_keyword(other).unwrap_or(Refusal::UnexpectedReserved { other });
                return Err(ParseError::refused(self.line(), reason));
            }
            None => {}
        }

        if let Some(definition) = self.try_parse_function()? {
            return Ok(Statement::Function(definition));
        }

        self.parse_and_or_list().map(Statement::List)
    }

    fn try_parse_function(&mut self) -> Result<Option<FunctionDefinition>, ParseError> {
        let Some(TokenKind::Word(word)) = self.peek_kind() else {
            return Ok(None);
        };
        let Some(name) = word.as_literal().map(str::to_owned) else {
            return Ok(None);
        };
        self.lex_position = after_command_word(&name);
        if !matches!(
            self.token_at(self.position + 1).map(|token| &token.kind),
            Some(TokenKind::LeftParen)
        ) || !matches!(
            self.token_at(self.position + 2).map(|token| &token.kind),
            Some(TokenKind::RightParen)
        ) {
            return Ok(None);
        }

        let line = self.line();
        if !is_valid_name(&name) {
            return Err(ParseError::refused(
                line,
                Refusal::InvalidFunctionName { name },
            ));
        }
        if let Some(rejected) = crate::builtins::RejectedCommand::lookup(&name) {
            return Err(ParseError::refused(
                line,
                Refusal::RejectedFunction { name, rejected },
            ));
        }
        if RESERVED_WORDS.contains(&name.as_str()) {
            return Err(ParseError::refused(
                line,
                Refusal::ReservedFunction { name },
            ));
        }

        self.position += 3;
        self.lex_position = Position::Command;
        self.skip_newlines();
        if !matches!(self.peek_kind(), Some(TokenKind::LeftBrace)) {
            let line = self.line();
            return Err(ParseError::refused(
                line,
                Refusal::ExpectedFunctionOpen { name },
            ));
        }
        self.position += 1;
        let body = self.nest(Construct::Function)?.parse_function_body()?;
        if !matches!(self.peek_kind(), Some(TokenKind::RightBrace)) {
            let line = self.line();
            return Err(ParseError::refused(
                line,
                Refusal::ExpectedFunctionClose { name },
            ));
        }
        self.position += 1;
        self.lex_position = Position::Command;
        let body = Arc::new(body);
        let definitions = self.depth.definitions;
        definitions.borrow_mut().functions.push(Arc::clone(&body));
        Ok(Some(FunctionDefinition { name, body }))
    }

    fn parse_for(&mut self) -> Result<ForLoop, ParseError> {
        self.expect_reserved("for", Construct::For)?;
        self.lex_position = Position::Argument;
        let line = self.line();
        if matches!(self.peek_kind(), Some(TokenKind::LeftParen)) {
            return Err(ParseError::refused(line, Refusal::CStyleFor));
        }
        let Some(TokenKind::Word(word)) = self.peek_kind() else {
            return Err(ParseError::refused(line, Refusal::ExpectedForVariable));
        };
        let Some(variable) = word.as_literal().map(str::to_owned) else {
            return Err(ParseError::refused(line, Refusal::ForVariableNotPlain));
        };
        if !is_valid_name(&variable) {
            return Err(ParseError::refused(
                line,
                Refusal::InvalidForVariable { variable },
            ));
        }
        self.position += 1;
        self.lex_position = Position::Keyword;
        self.expect_reserved("in", Construct::For)?;
        self.lex_position = Position::Argument;

        let mut words = Vec::new();
        while let Some(TokenKind::Word(word)) = self.peek_kind().cloned() {
            self.refuse_expansions(&word)?;
            self.position += 1;
            words.push(word);
        }

        self.lex_position = Position::Command;
        self.skip_separators();
        self.expect_reserved("do", Construct::For)?;
        self.nest(Construct::For)?.parse_for_body(variable, words)
    }

    fn parse_case(&mut self) -> Result<CaseStatement, ParseError> {
        self.expect_reserved("case", Construct::Case)?;
        self.lex_position = Position::Argument;
        let line = self.line();
        let Some(TokenKind::Word(word)) = self.peek_kind() else {
            return Err(ParseError::refused(line, Refusal::ExpectedCaseSubject));
        };
        let subject = word.clone();
        self.position += 1;
        self.lex_position = Position::Keyword;
        self.skip_newlines();
        self.expect_reserved("in", Construct::Case)?;
        self.lex_position = Position::Pattern;

        let mut clauses = Vec::new();
        loop {
            self.skip_separators();
            if self.peek_reserved() == Some("esac") {
                break;
            }
            if self.peek().is_none() {
                let line = self.line();
                return Err(ParseError::refused(
                    line,
                    Refusal::ExpectedReserved {
                        expected: "esac",
                        context: Construct::Case,
                    },
                ));
            }
            clauses.push(self.parse_case_clause()?);
        }
        self.expect_reserved("esac", Construct::Case)?;
        Ok(CaseStatement { subject, clauses })
    }

    fn parse_case_clause(&mut self) -> Result<CaseClause, ParseError> {
        if matches!(self.peek_kind(), Some(TokenKind::LeftParen)) {
            self.position += 1;
            self.lex_position = Position::Argument;
        }

        let mut patterns = vec![self.parse_case_pattern()?];
        while matches!(self.peek_kind(), Some(TokenKind::Pipe)) {
            self.position += 1;
            self.lex_position = Position::Argument;
            self.skip_newlines();
            patterns.push(self.parse_case_pattern()?);
        }
        if !matches!(self.peek_kind(), Some(TokenKind::RightParen)) {
            let line = self.line();
            return Err(ParseError::refused(line, Refusal::ExpectedCasePatternClose));
        }
        self.position += 1;
        self.lex_position = Position::Command;

        self.nest(Construct::Case)?.parse_case_body(patterns)
    }

    fn parse_case_pattern(&mut self) -> Result<Word, ParseError> {
        let line = self.line();
        let Some(TokenKind::Word(word)) = self.peek_kind() else {
            let found = self.peek_kind().cloned();
            return Err(ParseError::refused(
                line,
                Refusal::ExpectedCasePattern {
                    found: Found(found),
                },
            ));
        };
        let word = word.clone();
        self.position += 1;
        self.lex_position = Position::Argument;
        shell_pattern(word, line)
    }

    fn parse_and_or_list(&mut self) -> Result<AndOrList, ParseError> {
        let first = self.parse_pipeline()?;
        let mut rest = Vec::new();
        loop {
            let operator = match self.peek_kind() {
                Some(TokenKind::AndAnd) => AndOr::And,
                Some(TokenKind::OrOr) => AndOr::Or,
                _ => break,
            };
            self.position += 1;
            self.lex_position = Position::Command;
            self.skip_newlines();
            rest.push((operator, self.parse_pipeline()?));
        }
        Ok(AndOrList { first, rest })
    }

    fn parse_pipeline(&mut self) -> Result<Pipeline, ParseError> {
        let negated = self.eat_pipeline_negation();
        let mut commands = Vec::new();
        loop {
            let mut command = self.parse_command()?;
            if matches!(self.peek_kind(), Some(TokenKind::PipeBoth)) {
                let redirects = match &mut command {
                    Command::Simple(simple) => &mut simple.redirects,
                    Command::Compound { redirects, .. } => redirects,
                };
                redirects.output.push(Redirect {
                    source: Stream::Stderr,
                    target: RedirectTarget::Stream(Stream::Stdout),
                });
            }
            commands.push(command);
            if !matches!(
                self.peek_kind(),
                Some(TokenKind::Pipe | TokenKind::PipeBoth)
            ) {
                break;
            }
            self.position += 1;
            self.lex_position = Position::Command;
            self.skip_newlines();
        }
        Ok(Pipeline { commands, negated })
    }

    fn parse_command(&mut self) -> Result<Command, ParseError> {
        let compound = match self.peek_reserved() {
            Some("if") => Some(Statement::If(self.nest(Construct::If)?.parse_if()?)),
            Some("for") => Some(Statement::For(self.parse_for()?)),
            Some("while") => Some(Statement::While(
                self.nest(Construct::While)?.parse_while(false)?,
            )),
            Some("until") => Some(Statement::While(
                self.nest(Construct::Until)?.parse_while(true)?,
            )),
            Some("case") => Some(Statement::Case(self.parse_case()?)),
            _ => None,
        };
        let compound = match compound {
            Some(statement) => Some(statement),
            None if self.peek_reserved() == Some("[[") => Some(Statement::Conditional(
                self.nest(Construct::Conditional)?.parse_conditional()?,
            )),
            None if matches!(self.peek_kind(), Some(TokenKind::LeftBrace)) => Some(
                Statement::Group(self.nest(Construct::Group)?.parse_group()?),
            ),
            None => match self.peek_kind() {
                Some(TokenKind::Arithmetic(expression)) => {
                    let expression = expression.clone();
                    self.position += 1;
                    Some(Statement::Arithmetic(expression))
                }
                _ => None,
            },
        };
        let Some(statement) = compound else {
            return Ok(Command::Simple(self.parse_simple_command()?));
        };
        let mut redirects = Redirects::default();
        self.parse_redirects(&mut redirects)?;
        check_duplication_order(&redirects.output, self.line())?;
        Ok(Command::Compound {
            statement: Box::new(statement),
            redirects,
        })
    }

    fn peek_literal_word(&mut self, expected: &str) -> bool {
        matches!(self.peek_kind(), Some(TokenKind::Word(word)) if word.as_literal() == Some(expected))
    }

    fn parse_conditional_or(&mut self) -> Result<Conditional, ParseError> {
        let first = self.parse_conditional_and()?;
        if !matches!(self.peek_kind(), Some(TokenKind::OrOr)) {
            return Ok(first);
        }
        let mut terms = vec![first];
        while matches!(self.peek_kind(), Some(TokenKind::OrOr)) {
            self.position += 1;
            terms.push(self.parse_conditional_and()?);
        }
        Ok(Conditional::Or(terms))
    }

    fn parse_conditional_and(&mut self) -> Result<Conditional, ParseError> {
        let first = self.parse_conditional_unary()?;
        if !matches!(self.peek_kind(), Some(TokenKind::AndAnd)) {
            return Ok(first);
        }
        let mut terms = vec![first];
        while matches!(self.peek_kind(), Some(TokenKind::AndAnd)) {
            self.position += 1;
            terms.push(self.parse_conditional_unary()?);
        }
        Ok(Conditional::And(terms))
    }

    fn parse_conditional_unary(&mut self) -> Result<Conditional, ParseError> {
        if self.peek_literal_word("!") {
            return self.nest(Construct::TestNot)?.parse_test_not();
        }
        if matches!(self.peek_kind(), Some(TokenKind::LeftParen)) {
            return self.nest(Construct::TestGroup)?.parse_test_group();
        }
        self.parse_conditional_test()
    }

    fn parse_conditional_test(&mut self) -> Result<Conditional, ParseError> {
        let line = self.line();
        let mut words = Vec::new();
        loop {
            match self.peek_kind() {
                Some(TokenKind::Word(word)) => {
                    let word = word.clone();
                    self.position += 1;
                    words.push(word);
                }
                Some(TokenKind::Less) => {
                    self.position += 1;
                    words.push(Word {
                        parts: vec![WordPart::SingleQuoted("<".to_owned())],
                    });
                }
                Some(TokenKind::Redirect {
                    source: Stream::Stdout,
                    append: false,
                }) => {
                    self.position += 1;
                    words.push(Word {
                        parts: vec![WordPart::SingleQuoted(">".to_owned())],
                    });
                }
                _ => break,
            }
        }

        if words.is_empty() {
            let found = self.peek_kind().cloned();
            return Err(ParseError::refused(
                line,
                Refusal::ExpectedCondition {
                    found: Found(found),
                },
            ));
        }
        if words.len() > 3 {
            return Err(ParseError::refused(line, Refusal::TooManyConditionOperands));
        }

        if let [subject, operator, pattern] = words.as_mut_slice() {
            match operator.as_literal() {
                Some("=~") => return Err(ParseError::refused(line, Refusal::RegexCondition)),
                Some(op @ ("=" | "==" | "!=")) => {
                    let test = Conditional::Match {
                        subject: std::mem::take(subject),
                        pattern: shell_pattern(std::mem::take(pattern), line)?,
                    };
                    return Ok(if op == "!=" {
                        Conditional::Not(Box::new(test))
                    } else {
                        test
                    });
                }
                _ => {}
            }
        }
        Ok(Conditional::Test(words))
    }

    fn redirect_word(&mut self, missing: Refusal) -> Result<Word, ParseError> {
        let line = self.line();
        let after = self.lex_position.after_redirect();
        self.position += 1;
        self.lex_position = Position::Argument;
        let Some(TokenKind::Word(word)) = self.peek_kind() else {
            return Err(ParseError::refused(line, missing));
        };
        let word = word.clone();
        self.refuse_braces(&word)?;
        self.position += 1;
        self.lex_position = after;
        Ok(word)
    }

    fn parse_redirects(&mut self, redirects: &mut Redirects) -> Result<(), ParseError> {
        let after = self.lex_position.after_redirect();
        loop {
            match self.peek_kind() {
                Some(TokenKind::Less) => {
                    if redirects.input.is_some() {
                        return Err(ParseError::refused(self.line(), Refusal::MultipleInputs));
                    }
                    redirects.input = Some(InputRedirect::File(
                        self.redirect_word(Refusal::ExpectedInputFile)?,
                    ));
                }
                Some(TokenKind::HereDoc(body)) => {
                    let body = body.clone();
                    let line = self.line();
                    self.position += 1;
                    self.lex_position = after;
                    match &redirects.input {
                        None => redirects.input = Some(InputRedirect::HereDoc(body)),
                        Some(InputRedirect::File(_)) => {
                            return Err(ParseError::refused(line, Refusal::MultipleInputs));
                        }
                        Some(InputRedirect::HereDoc(_)) => {
                            self.duplicate_here_doc.get_or_insert(ParseError::refused(
                                line,
                                Refusal::MultipleHereDocuments,
                            ));
                        }
                    }
                }
                Some(TokenKind::Redirect { source, append }) => {
                    let (source, append) = (*source, *append);
                    let target = self.redirect_word(Refusal::ExpectedRedirectBuffer)?;
                    redirects.output.push(Redirect {
                        source,
                        target: RedirectTarget::Buffer { append, target },
                    });
                }
                Some(TokenKind::Duplicate { source, target }) => {
                    let (source, target) = (*source, *target);
                    let line = self.line();
                    self.position += 1;
                    self.lex_position = after;
                    if source == target {
                        return Err(ParseError::refused(
                            line,
                            Refusal::SelfDuplication { source, target },
                        ));
                    }
                    redirects.output.push(Redirect {
                        source,
                        target: RedirectTarget::Stream(target),
                    });
                }
                _ => break,
            }
        }
        Ok(())
    }

    fn eat_pipeline_negation(&mut self) -> bool {
        if !matches!(self.peek_kind(), Some(TokenKind::Bang)) {
            return false;
        }
        self.position += 1;
        true
    }

    fn parse_list_items(&mut self, name: &str) -> Result<Vec<ListItem>, ParseError> {
        let mut items = Vec::new();
        loop {
            self.lex_position = Position::List;
            let line = self.line();
            match self.peek_kind().cloned() {
                Some(TokenKind::Word(word)) => {
                    self.refuse_expansions(&word)?;
                    items.push(ListItem::Plain(word));
                }
                Some(TokenKind::KeyedItem(item)) => items.push(item),
                Some(TokenKind::Newline) => {}
                Some(TokenKind::RightParen) => {
                    self.position += 1;
                    return Ok(items);
                }
                found => {
                    return Err(ParseError::refused(
                        line,
                        Refusal::UnclosedList {
                            name: name.to_owned(),
                            found: Found(found),
                        },
                    ));
                }
            }
            self.position += 1;
        }
    }

    fn parse_simple_command(&mut self) -> Result<SimpleCommand, ParseError> {
        let mut assignments = Vec::new();
        let mut words: Vec<Word> = Vec::new();
        let mut declared = Vec::new();
        let mut redirects = Redirects::default();
        let mut array_line = None;

        loop {
            match self.peek_kind().cloned() {
                Some(TokenKind::Word(word)) => {
                    self.refuse_braces(&word)?;
                    self.position += 1;
                    if words.is_empty() {
                        self.lex_position = word
                            .as_literal()
                            .map_or(Position::Argument, after_command_word);
                    }
                    words.push(word);
                }
                Some(TokenKind::Assignment(assignment)) => {
                    let line = self.line();
                    self.position += 1;
                    self.lex_position = Position::Prefix;
                    match assignment.value {
                        Assigned::Word(_) => {}
                        Assigned::Element { .. } | Assigned::List(_) => {
                            array_line.get_or_insert(line);
                        }
                    }
                    assignments.push(assignment);
                }
                Some(TokenKind::CompoundAssignment { name, append }) => {
                    let line = self.line();
                    let after = self.lex_position;
                    self.position += 1;
                    let value = Assigned::List(self.parse_list_items(&name)?);
                    let assignment = Assignment {
                        name,
                        value,
                        append,
                    };
                    if words.is_empty() {
                        self.lex_position = Position::Prefix;
                        array_line.get_or_insert(line);
                        assignments.push(assignment);
                    } else {
                        self.lex_position = after;
                        declared.push(assignment);
                    }
                }
                Some(
                    TokenKind::Redirect { .. }
                    | TokenKind::Duplicate { .. }
                    | TokenKind::Less
                    | TokenKind::HereDoc(_),
                ) => {
                    self.parse_redirects(&mut redirects)?;
                }
                Some(TokenKind::LeftParen) => {
                    let line = self.line();
                    let end = self.peek().map(|token| token.end);
                    if self.token_at(self.position + 1).is_some_and(|token| {
                        token.kind == TokenKind::LeftParen && Some(token.offset) == end
                    }) {
                        return Err(ParseError::refused(line, Refusal::ArithmeticCommand));
                    }
                    return Err(ParseError::refused(line, Refusal::Subshell));
                }
                Some(TokenKind::RightParen) => {
                    if self.substitution {
                        break;
                    }
                    let line = self.line();
                    return Err(ParseError::refused(line, Refusal::UnexpectedRightParen));
                }
                Some(TokenKind::LessParen) => {
                    let line = self.line();
                    return Err(ParseError::refused(line, Refusal::ProcessSubstitution));
                }
                _ => break,
            }
        }

        let file_substitution = self.substitution
            && matches!(redirects.input, Some(InputRedirect::File(_)))
            && redirects.output.is_empty()
            && matches!(self.peek_kind(), Some(TokenKind::RightParen));
        if words.is_empty() && assignments.is_empty() && !file_substitution {
            let line = self.line();
            let found = self.peek_kind().cloned();
            return Err(ParseError::refused(
                line,
                Refusal::ExpectedCommand {
                    found: Found(found),
                },
            ));
        }

        if let Some(line) = array_line
            && !words.is_empty()
        {
            return Err(ParseError::refused(line, Refusal::ArrayBeforeCommand));
        }
        check_duplication_order(&redirects.output, self.line())?;
        Ok(SimpleCommand {
            assignments,
            words,
            declared,
            redirects,
        })
    }
}

fn after_command_word(command: &str) -> Position {
    match command {
        "declare" | "local" => Position::Declaration,
        _ => Position::Argument,
    }
}

pub(crate) fn is_name_start(character: char) -> bool {
    character.is_ascii_alphabetic() || character == '_'
}

pub(crate) fn is_name_character(character: char) -> bool {
    character.is_ascii_alphanumeric() || character == '_'
}

pub(crate) fn is_valid_name(name: &str) -> bool {
    let mut characters = name.chars();
    characters.next().is_some_and(is_name_start) && characters.all(is_name_character)
}

pub(crate) fn shell_pattern(word: Word, line: usize) -> Result<Word, ParseError> {
    crate::interp::validate_pattern(&word)
        .map_err(|cause| ParseError::refused(line, Refusal::UnsupportedBracket(cause)))?;
    Ok(word)
}

#[derive(Clone, Debug, PartialEq)]
enum ArithToken {
    Integer(i64),
    Float(f64),
    Place(Place),
    Value(String),
    Symbol(&'static str),
}

enum ArithSymbol {
    Kept,
    Rejected(Refusal),
}

const ASSIGNMENTS: &[(&str, Option<ArithBinaryOp>)] = &[
    ("=", None),
    ("+=", Some(ArithBinaryOp::Add)),
    ("-=", Some(ArithBinaryOp::Subtract)),
    ("*=", Some(ArithBinaryOp::Multiply)),
    ("/=", Some(ArithBinaryOp::Divide)),
    ("%=", Some(ArithBinaryOp::Remainder)),
];

const STEPS: &[(&str, ArithBinaryOp)] =
    &[("++", ArithBinaryOp::Add), ("--", ArithBinaryOp::Subtract)];

const ARITH_SYMBOLS: &[(&str, ArithSymbol)] = &[
    ("**", ArithSymbol::Rejected(Refusal::ArithmeticPower)),
    ("++", ArithSymbol::Kept),
    ("--", ArithSymbol::Kept),
    ("+=", ArithSymbol::Kept),
    ("-=", ArithSymbol::Kept),
    ("*=", ArithSymbol::Kept),
    ("/=", ArithSymbol::Kept),
    ("%=", ArithSymbol::Kept),
    ("<<", ArithSymbol::Rejected(Refusal::ArithmeticBitwise)),
    (">>", ArithSymbol::Rejected(Refusal::ArithmeticBitwise)),
    ("&&", ArithSymbol::Kept),
    ("||", ArithSymbol::Kept),
    ("<=", ArithSymbol::Kept),
    (">=", ArithSymbol::Kept),
    ("==", ArithSymbol::Kept),
    ("!=", ArithSymbol::Kept),
    ("+", ArithSymbol::Kept),
    ("-", ArithSymbol::Kept),
    ("*", ArithSymbol::Kept),
    ("/", ArithSymbol::Kept),
    ("%", ArithSymbol::Kept),
    ("(", ArithSymbol::Kept),
    (")", ArithSymbol::Kept),
    ("<", ArithSymbol::Kept),
    (">", ArithSymbol::Kept),
    ("!", ArithSymbol::Kept),
    ("=", ArithSymbol::Kept),
    ("?", ArithSymbol::Rejected(Refusal::ArithmeticTernary)),
    (":", ArithSymbol::Rejected(Refusal::ArithmeticTernary)),
    ("&", ArithSymbol::Rejected(Refusal::ArithmeticBitwise)),
    ("|", ArithSymbol::Rejected(Refusal::ArithmeticBitwise)),
    ("^", ArithSymbol::Rejected(Refusal::ArithmeticBitwise)),
    ("~", ArithSymbol::Rejected(Refusal::ArithmeticBitwise)),
    (",", ArithSymbol::Rejected(Refusal::ArithmeticComma)),
];

pub(crate) fn arithmetic_integer(text: &str) -> Result<Option<i64>, Refusal> {
    let digits = text.strip_prefix(['+', '-']).unwrap_or(text);
    if digits.starts_with('0') && digits.bytes().all(|byte| byte.is_ascii_digit()) {
        if digits.contains(['8', '9']) {
            return Err(Refusal::InvalidOctalInteger {
                literal: text.to_owned(),
            });
        }
        Ok(i64::from_str_radix(text, 8).ok())
    } else {
        Ok(text.parse().ok())
    }
}

#[expect(
    clippy::map_err_ignore,
    reason = "the scanner already validated the float as ASCII digits with one dot"
)]
fn tokenize_arithmetic(
    source: &str,
    mut line: usize,
    mut subscript: impl FnMut(usize) -> Option<(usize, Word)>,
) -> Result<Vec<(ArithToken, usize)>, ParseError> {
    let mut tokens = Vec::new();
    let bytes = source.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        if tokens.len() >= MAX_ARITHMETIC_TOKENS {
            return Err(ParseError::refused(line, Refusal::ArithmeticTokenLimit));
        }
        let character = source[index..].chars().next().unwrap_or('\0');
        if character.is_ascii_whitespace() {
            if character == '\n' {
                line += 1;
            }
            index += 1;
            continue;
        }
        if character.is_ascii_digit() {
            let start = index;
            while index < bytes.len() && (bytes[index] as char).is_ascii_digit() {
                index += 1;
            }
            if index < bytes.len() && bytes[index] == b'.' {
                index += 1;
                while index < bytes.len() && (bytes[index] as char).is_ascii_digit() {
                    index += 1;
                }
                let literal = &source[start..index];
                let value = literal.parse::<f64>().map_err(|_| {
                    ParseError::refused(
                        line,
                        Refusal::InvalidArithmeticLiteral {
                            literal: literal.to_owned(),
                        },
                    )
                })?;
                tokens.push((ArithToken::Float(value), line));
            } else {
                let literal = &source[start..index];
                let value = arithmetic_integer(literal)
                    .map_err(|reason| ParseError::refused(line, reason))?
                    .ok_or_else(|| {
                        ParseError::refused(
                            line,
                            Refusal::ArithmeticLiteralOutOfRange {
                                literal: literal.to_owned(),
                            },
                        )
                    })?;
                tokens.push((ArithToken::Integer(value), line));
            }
            continue;
        }
        if character.is_ascii_alphabetic() || character == '_' || character == '$' {
            if character == '$' {
                index += 1;
            }
            let start = index;
            while index < bytes.len()
                && ((bytes[index] as char).is_ascii_alphanumeric() || bytes[index] == b'_')
            {
                index += 1;
            }
            if start == index {
                let refusal = match &bytes[index..] {
                    [b'#', ..] | [b'{', b'#', b'}', ..] => Refusal::ArithmeticArgumentCount,
                    [b'?', ..] | [b'{', b'?', b'}', ..] => Refusal::ArithmeticStatus,
                    [b'{', b'#', ..] => Refusal::ArithmeticLength,
                    [b'{', ..] => Refusal::BracedArithmeticVariable,
                    [b'(', next, ..] if *next != b'(' => Refusal::ArithmeticSubstitution,
                    _ => Refusal::ExpectedArithmeticVariable,
                };
                return Err(ParseError::refused(line, refusal));
            }
            let name = source[start..index].to_owned();
            if character == '$' {
                tokens.push((ArithToken::Value(name), line));
                continue;
            }
            let at = line;
            let subscript = if bytes.get(index) == Some(&b'[') {
                let (end, word) = subscript(index).ok_or_else(|| {
                    ParseError::refused(line, Refusal::ArithmeticCharacter { character: '[' })
                })?;
                line += source[index..end].matches('\n').count();
                index = end;
                Some(word)
            } else {
                None
            };
            tokens.push((ArithToken::Place(Place { name, subscript }), at));
            continue;
        }
        let (matched, symbol) = ARITH_SYMBOLS
            .iter()
            .find(|(symbol, _)| source[index..].starts_with(*symbol))
            .ok_or_else(|| ParseError::refused(line, Refusal::ArithmeticCharacter { character }))?;
        match symbol {
            ArithSymbol::Kept => {}
            ArithSymbol::Rejected(reason) => return Err(ParseError::refused(line, reason.clone())),
        }
        // As in Bash, `++` away from a name is two signs: `1 - --5` is -4.
        let mut matched = *matched;
        if STEPS.iter().any(|(step, _)| *step == matched) {
            let after = source[index + matched.len()..].trim_start();
            let beside = match tokens.last() {
                Some((ArithToken::Place(_), _)) => true,
                Some((ArithToken::Value(_), _)) if after.is_empty() || after.starts_with(')') => {
                    let refusal = Refusal::ArithmeticTarget { symbol: matched };
                    return Err(ParseError::refused(line, refusal));
                }
                _ => after.starts_with(is_name_start),
            };
            if !beside {
                matched = &matched[1..];
            }
        }
        index += matched.len();
        tokens.push((ArithToken::Symbol(matched), line));
    }
    Ok(tokens)
}

struct ArithParser<'d> {
    tokens: Vec<(ArithToken, usize)>,
    position: usize,
    line: usize,
    depth: Depth<'d>,
}

pub(crate) fn parse_subscript(source: &str) -> Result<ArithExpr, ParseError> {
    let tokens = tokenize_arithmetic(source, 1, |open| text_subscript(source, open))?;
    parse_arithmetic_tokens(tokens, 1, Depth::top(&RefCell::default()))
}

// `None` when a `]` inside the text closes the subscript early.
pub(crate) fn parse_key(text: &str) -> Result<Option<Word>, ParseError> {
    let source = format!("{text}]");
    let definitions = RefCell::default();
    Lexer::new(&source, Depth::top(&definitions), 1).read_key()
}

// This text is already expanded, so a subscript in it stands for itself.
fn text_subscript(source: &str, open: usize) -> Option<(usize, Word)> {
    let mut depth = 0_usize;
    for (offset, byte) in source.bytes().enumerate().skip(open) {
        match byte {
            b'[' => depth += 1,
            b']' => depth -= 1,
            _ => {}
        }
        if depth == 0 {
            let text = source[open + 1..offset].to_owned();
            let parts = vec![WordPart::SingleQuoted(text)];
            return Some((offset + 1, Word { parts }));
        }
    }
    None
}

pub(crate) fn parse_arithmetic(
    source: &str,
    line: usize,
    depth: Depth<'_>,
    subscripts: Vec<Subscript>,
) -> Result<ArithExpr, ParseError> {
    let mut subscripts = subscripts.into_iter();
    let tokens = tokenize_arithmetic(source, line, |open| {
        let read = subscripts.find(|subscript| subscript.open == open)?;
        Some((read.end, read.word))
    })?;
    parse_arithmetic_tokens(tokens, line, depth)
}

fn parse_arithmetic_tokens(
    tokens: Vec<(ArithToken, usize)>,
    line: usize,
    depth: Depth<'_>,
) -> Result<ArithExpr, ParseError> {
    if tokens.is_empty() {
        return Err(ParseError::refused(line, Refusal::EmptyArithmetic));
    }
    let mut parser = ArithParser {
        tokens,
        position: 0,
        line,
        depth,
    };
    let expression = parser.parse_assignment()?;
    if parser.position != parser.tokens.len() {
        return Err(ParseError::refused(
            parser.tokens[parser.position].1,
            Refusal::TrailingArithmeticTokens,
        ));
    }
    Ok(expression)
}

impl ArithParser<'_> {
    fn peek_symbol(&self) -> Option<&'static str> {
        match self.tokens.get(self.position) {
            Some((ArithToken::Symbol(symbol), _)) => Some(symbol),
            _ => None,
        }
    }

    fn eat_symbol(&mut self, symbol: &str) -> bool {
        if self.peek_symbol() == Some(symbol) {
            self.position += 1;
            return true;
        }
        false
    }

    fn arithmetic_too_deep(&self, _error: crate::ast::ArithTooDeep) -> ParseError {
        ParseError::TooDeep {
            line: self.line,
            refusal: TooDeep::ArithmeticOperators,
        }
    }

    fn parse_binary_level(
        &mut self,
        operators: &[(&str, ArithBinaryOp)],
        next: fn(&mut Self) -> Result<ArithExpr, ParseError>,
    ) -> Result<ArithExpr, ParseError> {
        let mut left = next(self)?;
        while let Some(symbol) = self.peek_symbol() {
            let Some((_, operator)) = operators.iter().find(|(text, _)| *text == symbol) else {
                break;
            };
            let operator = *operator;
            self.position += 1;
            let right = next(self)?;
            left = ArithExpr::binary(operator, left, right)
                .map_err(|error| self.arithmetic_too_deep(error))?;
        }
        Ok(left)
    }

    fn eat_row<T: Copy>(&mut self, rows: &[(&'static str, T)]) -> Option<(&'static str, T)> {
        let symbol = self.peek_symbol()?;
        let row = rows.iter().find(|(text, _)| *text == symbol)?;
        self.position += 1;
        Some(*row)
    }

    fn eat_place(&mut self) -> Option<Place> {
        let Some((ArithToken::Place(place), _)) = self.tokens.get(self.position) else {
            return None;
        };
        let place = place.clone();
        self.position += 1;
        Some(place)
    }

    fn target(&self, symbol: &'static str) -> ParseError {
        let line = self
            .tokens
            .get(self.position)
            .map_or(self.line, |(_, line)| *line);
        ParseError::refused(line, Refusal::ArithmeticTarget { symbol })
    }

    fn parse_assignment(&mut self) -> Result<ArithExpr, ParseError> {
        let mut targets = Vec::new();
        loop {
            let start = self.position;
            if let Some(place) = self.eat_place()
                && let Some((_, operator)) = self.eat_row(ASSIGNMENTS)
            {
                targets.push((place, operator));
            } else {
                self.position = start;
                break;
            }
        }
        let mut value = self.parse_or()?;
        if let Some((symbol, _)) = self.eat_row(ASSIGNMENTS) {
            return Err(self.target(symbol));
        }
        for (place, operator) in targets.into_iter().rev() {
            value = ArithExpr::assign(place, operator, value, Yields::After)
                .map_err(|error| self.arithmetic_too_deep(error))?;
        }
        Ok(value)
    }

    fn step(
        &self,
        place: Place,
        operator: ArithBinaryOp,
        yields: Yields,
    ) -> Result<ArithExpr, ParseError> {
        ArithExpr::assign(place, Some(operator), ArithExpr::integer(1), yields)
            .map_err(|error| self.arithmetic_too_deep(error))
    }

    fn parse_or(&mut self) -> Result<ArithExpr, ParseError> {
        self.parse_binary_level(&[("||", ArithBinaryOp::Or)], Self::parse_and)
    }

    fn parse_and(&mut self) -> Result<ArithExpr, ParseError> {
        self.parse_binary_level(&[("&&", ArithBinaryOp::And)], Self::parse_equality)
    }

    fn parse_equality(&mut self) -> Result<ArithExpr, ParseError> {
        self.parse_binary_level(
            &[
                ("==", ArithBinaryOp::Equal),
                ("!=", ArithBinaryOp::NotEqual),
            ],
            Self::parse_relational,
        )
    }

    fn parse_relational(&mut self) -> Result<ArithExpr, ParseError> {
        self.parse_binary_level(
            &[
                ("<=", ArithBinaryOp::LessOrEqual),
                (">=", ArithBinaryOp::GreaterOrEqual),
                ("<", ArithBinaryOp::Less),
                (">", ArithBinaryOp::Greater),
            ],
            Self::parse_additive,
        )
    }

    fn parse_additive(&mut self) -> Result<ArithExpr, ParseError> {
        self.parse_binary_level(
            &[("+", ArithBinaryOp::Add), ("-", ArithBinaryOp::Subtract)],
            Self::parse_multiplicative,
        )
    }

    fn parse_multiplicative(&mut self) -> Result<ArithExpr, ParseError> {
        self.parse_binary_level(
            &[
                ("*", ArithBinaryOp::Multiply),
                ("/", ArithBinaryOp::Divide),
                ("%", ArithBinaryOp::Remainder),
            ],
            Self::parse_unary,
        )
    }

    fn parse_unary(&mut self) -> Result<ArithExpr, ParseError> {
        let mut operators = Vec::new();
        loop {
            if self.eat_symbol("-") {
                operators.push(ArithUnaryOp::Negate);
            } else if self.eat_symbol("!") {
                operators.push(ArithUnaryOp::Not);
            } else if !self.eat_symbol("+") {
                break;
            }
        }
        let mut operand = match self.eat_row(STEPS) {
            Some((symbol, operator)) => {
                let place = self.eat_place().ok_or_else(|| self.target(symbol))?;
                self.step(place, operator, Yields::After)?
            }
            None => self.parse_primary()?,
        };
        for operator in operators.into_iter().rev() {
            operand = ArithExpr::unary(operator, operand)
                .map_err(|error| self.arithmetic_too_deep(error))?;
        }
        Ok(operand)
    }

    fn parse_primary(&mut self) -> Result<ArithExpr, ParseError> {
        let line = self
            .tokens
            .get(self.position)
            .map_or(self.line, |(_, line)| *line);
        self.line = line;
        match self
            .tokens
            .get(self.position)
            .map(|(token, _)| token)
            .cloned()
        {
            Some(ArithToken::Integer(value)) => {
                self.position += 1;
                Ok(ArithExpr::integer(value))
            }
            Some(ArithToken::Float(value)) => {
                self.position += 1;
                Ok(ArithExpr::float(value))
            }
            Some(ArithToken::Value(name)) => {
                self.position += 1;
                Ok(ArithExpr::expansion(name))
            }
            Some(ArithToken::Place(place)) => {
                self.position += 1;
                match self.eat_row(STEPS) {
                    Some((_, operator)) => self.step(place, operator, Yields::Before),
                    None => Ok(ArithExpr::place(place)),
                }
            }
            Some(ArithToken::Symbol("(")) => {
                self.position += 1;
                let inner = self.group()?.parse_assignment()?;
                if !self.eat_symbol(")") {
                    return Err(ParseError::refused(line, Refusal::UnbalancedArithmetic));
                }
                Ok(inner)
            }
            Some(ArithToken::Symbol(symbol)) => Err(ParseError::refused(
                line,
                Refusal::UnexpectedArithmeticSymbol { symbol },
            )),
            None => Err(ParseError::refused(line, Refusal::ArithmeticEnded)),
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::ast::{
        ArithBinaryOp, ArithExpr, Command, Redirect, RedirectTarget, SimpleCommand, Statement,
        Stream, Word, WordPart,
    };

    use super::{Construct, ParseError, Refusal, TokenKind, TooDeep, parse};
    use crate::{builtins::RejectedCommand, lexer::LexError};

    fn assert_refusal(source: &str, refusal: Refusal) {
        assert_eq!(
            parse(source).expect_err(source),
            ParseError::refused(1, refusal)
        );
    }

    #[test]
    fn substitution_reports_unexpected_token_variants() {
        for (source, kind) in [
            ("$(})", TokenKind::RightBrace),
            ("$(echo a ;; )", TokenKind::DoubleSemicolon),
        ] {
            assert_refusal(source, Refusal::UnexpectedToken { kind });
        }
    }

    #[test]
    fn pending_substitution_close_keeps_the_here_doc_refusal() {
        let source = "echo \"$(cat <<EOF)\"\nhi\nEOF\n";
        assert_eq!(
            parse(source).expect_err(source),
            ParseError::lexical(
                1,
                LexError::UnterminatedHereDocument {
                    delimiter: "EOF".to_owned()
                }
            )
        );
    }

    #[test]
    fn a_second_header_in_a_substitution_keeps_the_unterminated_body_refusal() {
        for source in [
            "echo \"$(cat <<A <<B)\"\na\nA\nb\nB\n",
            "echo $(cat <<A <<B)`x`\na\nA\nb\nB\n",
        ] {
            assert_eq!(
                parse(source).expect_err(source),
                ParseError::lexical(
                    1,
                    LexError::UnterminatedHereDocument {
                        delimiter: "A".to_owned()
                    }
                ),
                "{source}"
            );
        }
    }

    #[test]
    fn a_refusal_before_a_substitution_close_or_end_of_input_beats_an_unread_body() {
        for (source, refusal) in [
            (
                "echo \"$(cat <<A <<B |)\"\na\nA\nb\nB\n",
                Refusal::MultipleHereDocuments,
            ),
            (
                "echo $(cat <<A; })\na\nA\n",
                Refusal::UnexpectedToken {
                    kind: TokenKind::RightBrace,
                },
            ),
            (
                "echo $(cat <<A <input; f() { true; })\na\nA\n",
                Refusal::MultipleInputs,
            ),
            (
                "echo $(cat <<A <input; echo case x in y)\na\nA\n",
                Refusal::MultipleInputs,
            ),
            (
                "echo $(cat <<A <input; [[ ( x ) && case == in ]])`x`\nbody\nA\n",
                Refusal::MultipleInputs,
            ),
            ("cat <<A <<B <input", Refusal::MultipleHereDocuments),
            ("cat <<A; esac", Refusal::UnmatchedEsac),
            ("cat <<A; esac ", Refusal::UnmatchedEsac),
        ] {
            assert_eq!(
                parse(source).expect_err(source),
                ParseError::refused(1, refusal),
                "{source}"
            );
        }
    }

    #[test]
    fn a_here_document_body_nests_at_its_headers_depth() {
        let after = format!(
            "cat <<E; {}\n$(echo ok)\nE\n:{}",
            "{ ".repeat(31),
            "; }".repeat(31)
        );
        parse(&after).expect("the body nests at the top-level header's depth");
        let inside = format!(
            "{}cat <<E{}\n$(echo ok)\nE\n",
            "{ ".repeat(31),
            "; }".repeat(31)
        );
        assert_eq!(
            parse(&inside).expect_err("the body nests inside the groups"),
            ParseError::TooDeep {
                line: 2,
                refusal: TooDeep::CommandSubstitution
            }
        );
    }

    #[test]
    fn a_here_doc_interpolation_failure_keeps_its_own_refusal() {
        let source = "echo $(cat <<EOF; case a in a) true;; esac\n`x`\nEOF\n)";
        assert_eq!(
            parse(source).expect_err(source),
            ParseError::lexical(2, LexError::Backtick)
        );
    }

    #[test]
    fn completed_here_doc_keeps_a_later_backtick_refusal() {
        let source = "echo $(cat <<EOF; case a in a) true;; esac\nhi\nEOF\n`x`\n)";
        assert_eq!(
            parse(source).expect_err(source),
            ParseError::lexical(4, LexError::Backtick)
        );
    }

    #[test]
    fn completed_here_doc_keeps_a_later_quote_refusal() {
        let source = "echo $(cat <<EOF; case a in a) true;; esac\nhi\nEOF\necho \"oops\n)";
        assert_eq!(
            parse(source).expect_err(source),
            ParseError::lexical(4, LexError::UnterminatedDoubleQuoted)
        );
    }

    #[test]
    fn completed_empty_quoted_here_doc_keeps_a_later_backtick_refusal() {
        let source = "echo $(cat <<'EOF'; case a in a) true;; esac\nEOF\n`x`\n)";
        assert_eq!(
            parse(source).expect_err(source),
            ParseError::lexical(3, LexError::Backtick)
        );
    }

    #[test]
    fn substitution_keeps_the_whole_case_program() {
        let command = simple_command_of(r#"echo "$(case ready in ready) echo yes;; esac)""#);
        assert_eq!(
            command.words[1],
            Word {
                parts: vec![WordPart::DoubleQuoted(vec![WordPart::CommandSubstitution(
                    crate::ast::Program {
                        statements: vec![Statement::List(crate::ast::AndOrList {
                            first: crate::ast::Pipeline {
                                negated: false,
                                commands: vec![Command::Compound {
                                    redirects: Default::default(),
                                    statement: Box::new(Statement::Case(
                                        crate::ast::CaseStatement {
                                            subject: Word {
                                                parts: vec![WordPart::Literal("ready".to_owned())]
                                            },
                                            clauses: vec![crate::ast::CaseClause {
                                                patterns: vec![Word {
                                                    parts: vec![WordPart::Literal(
                                                        "ready".to_owned()
                                                    )]
                                                }],
                                                body: crate::ast::Program {
                                                    statements: vec![Statement::List(
                                                        crate::ast::AndOrList {
                                                            first: crate::ast::Pipeline {
                                                                negated: false,
                                                                commands: vec![Command::Simple(
                                                                    simple_command_of("echo yes")
                                                                )],
                                                            },
                                                            rest: vec![],
                                                        }
                                                    )],
                                                },
                                            }],
                                        }
                                    )),
                                }],
                            },
                            rest: vec![],
                        })],
                    }
                )])]
            }
        );
    }

    #[test]
    fn parameter_default_keeps_quoted_delimiters() {
        for (source, part) in [
            (r#"echo ${x:-'}'}"#, WordPart::SingleQuoted("}".to_owned())),
            (
                r#"echo ${x:-"("}"#,
                WordPart::DoubleQuoted(vec![WordPart::Literal("(".to_owned())]),
            ),
        ] {
            assert_eq!(
                simple_command_of(source).words[1],
                Word {
                    parts: vec![WordPart::Parameter(crate::ast::Parameter::Named {
                        name: "x".to_owned(),
                        index: None,
                        length: false,
                        modifier: crate::ast::Modifier::Default {
                            colon: true,
                            word: Word { parts: vec![part] }
                        },
                    })]
                }
            );
        }
    }

    #[test]
    fn parameter_default_keeps_whitespace_and_hash_text() {
        for (source, text) in [
            (r#"echo "${x:-  a  b  }""#, "  a  b  "),
            (r##"echo "${x:-#fff}""##, "#fff"),
        ] {
            assert_eq!(
                simple_command_of(source).words[1],
                Word {
                    parts: vec![WordPart::DoubleQuoted(vec![WordPart::Parameter(
                        crate::ast::Parameter::Named {
                            name: "x".to_owned(),
                            index: None,
                            length: false,
                            modifier: crate::ast::Modifier::Default {
                                colon: true,
                                word: Word {
                                    parts: vec![WordPart::Literal(text.to_owned())]
                                }
                            },
                        }
                    )])]
                }
            );
        }
    }

    #[test]
    fn parses_assignments_pipelines_and_lists() {
        let program = parse("x=1\necho $x | grep 1 && echo ok || echo no").expect("valid script");
        assert_eq!(program.statements.len(), 2);
        let Statement::List(list) = &program.statements[1] else {
            panic!("expected a list");
        };
        assert_eq!(list.first.commands.len(), 2);
        assert_eq!(list.rest.len(), 2);
    }

    #[test]
    fn a_compound_command_parses_the_same_alone_as_in_a_pipeline() {
        let alone = compound_in(&parse("while true; do echo x; done").unwrap().statements[0]);
        let piped = {
            let program = parse("cat | while true; do echo x; done").expect("valid script");
            let Statement::List(list) = &program.statements[0] else {
                panic!("expected a list");
            };
            assert_eq!(list.first.commands.len(), 2);
            let Command::Compound { statement, .. } = &list.first.commands[1] else {
                panic!("expected a compound stage");
            };
            (**statement).clone()
        };
        assert_eq!(alone, piped);
    }

    #[test]
    fn parses_control_flow_and_functions() {
        let program = parse(
            "greet() { echo \"hi $1\"; }\nfor name in a b; do greet $name; done\nwhile false; do break; done\nif true; then echo y; elif false; then echo m; else echo n; fi",
        )
        .expect("valid script");
        assert_eq!(program.statements.len(), 4);
        assert!(matches!(program.statements[0], Statement::Function(_)));
        assert!(matches!(
            compound_in(&program.statements[1]),
            Statement::For(_)
        ));
        assert!(matches!(
            compound_in(&program.statements[2]),
            Statement::While(_)
        ));
        assert!(matches!(
            compound_in(&program.statements[3]),
            Statement::If(_)
        ));
    }

    fn compound_in(statement: &Statement) -> Statement {
        let Statement::List(list) = statement else {
            panic!("expected a list, found {statement:?}");
        };
        let Command::Compound { statement, .. } = &list.first.commands[0] else {
            panic!("expected a compound command");
        };
        (**statement).clone()
    }

    fn simple_command_of(source: &str) -> SimpleCommand {
        let program = parse(source).expect("valid script");
        let Statement::List(list) = &program.statements[0] else {
            panic!("expected a list");
        };
        let Command::Simple(command) = &list.first.commands[0] else {
            panic!("expected a simple command");
        };
        command.clone()
    }

    fn redirects_of(source: &str) -> Vec<Redirect> {
        simple_command_of(source).redirects.output
    }

    #[test]
    fn parses_buffer_redirections() {
        assert_eq!(
            redirects_of("echo hi > buf"),
            vec![Redirect {
                source: Stream::Stdout,
                target: RedirectTarget::Buffer {
                    append: false,
                    target: Word {
                        parts: vec![WordPart::Literal("buf".to_owned())]
                    }
                }
            }]
        );
        let appended = redirects_of("echo there >> buf");
        assert!(matches!(
            appended.as_slice(),
            [Redirect {
                target: RedirectTarget::Buffer { append: true, .. },
                ..
            }]
        ));
    }

    #[test]
    fn parses_each_stream_and_keeps_redirections_in_source_order() {
        let redirects = redirects_of("cmd > out 2> err");
        assert_eq!(redirects.len(), 2);
        assert_eq!(redirects[0].source, Stream::Stdout);
        assert_eq!(redirects[1].source, Stream::Stderr);

        assert_eq!(
            redirects_of("cmd > out 2>&1")[1],
            Redirect {
                source: Stream::Stderr,
                target: RedirectTarget::Stream(Stream::Stdout)
            }
        );
        assert_eq!(
            redirects_of("echo oops >&2"),
            vec![Redirect {
                source: Stream::Stdout,
                target: RedirectTarget::Stream(Stream::Stderr)
            }]
        );
        let both = redirects_of("cmd &> all");
        assert_eq!(both[0].source, Stream::Both);
    }

    #[test]
    fn redirections_that_would_do_nothing_or_mislead_are_refused() {
        for (source, stream) in [("cmd >&1", Stream::Stdout), ("cmd 2>&2", Stream::Stderr)] {
            assert_refusal(
                source,
                Refusal::SelfDuplication {
                    source: stream,
                    target: stream,
                },
            );
        }
        assert_refusal(
            "cmd >&2 2> buf",
            Refusal::DuplicationOrder {
                source: Stream::Stdout,
                copied: Stream::Stderr,
            },
        );
        let redirects = redirects_of("cmd 2>&1 > buf");
        assert_eq!(redirects[0].target, RedirectTarget::Stream(Stream::Stdout));
        assert_eq!(redirects[1].source, Stream::Stdout);
    }

    #[test]
    fn unsupported_brackets_are_refused_even_beside_expansions() {
        for script in [
            "echo ${name#$prefix[[:alpha:]]}",
            "[[ x != [[:alpha:]]$suffix ]]",
            "[[ x == ${p:-[[:alpha:]]} ]]",
            "echo ${x%${p:+[[:alpha:]]}}",
            "case x in [[:alpha:]]) :;; esac",
        ] {
            assert_refusal(
                script,
                Refusal::UnsupportedBracket(crate::interp::UnsupportedBracket::Class),
            );
        }
    }

    #[test]
    fn arithmetic_refusals_keep_their_typed_causes() {
        for (body, refusal) in [
            ("", Refusal::EmptyArithmetic),
            ("1 & 2", Refusal::ArithmeticBitwise),
            ("1 ** 2", Refusal::ArithmeticPower),
            ("1 ? 2 : 3", Refusal::ArithmeticTernary),
            ("$x += 1", Refusal::ArithmeticTarget { symbol: "+=" }),
            ("x + y = 1", Refusal::ArithmeticTarget { symbol: "=" }),
            ("(x) = 1", Refusal::ArithmeticTarget { symbol: "=" }),
            ("$x++", Refusal::ArithmeticTarget { symbol: "++" }),
            ("x++ = 1", Refusal::ArithmeticTarget { symbol: "=" }),
            ("$a[1]", Refusal::ArithmeticCharacter { character: '[' }),
            ("a[1][2]", Refusal::ArithmeticCharacter { character: '[' }),
            ("5++", Refusal::ArithmeticEnded),
            ("1,2", Refusal::ArithmeticComma),
            (
                "08",
                Refusal::InvalidOctalInteger {
                    literal: "08".to_owned(),
                },
            ),
            (
                "9223372036854775808",
                Refusal::ArithmeticLiteralOutOfRange {
                    literal: "9223372036854775808".to_owned(),
                },
            ),
            ("$((1))", Refusal::ExpectedArithmeticVariable),
            ("é", Refusal::ArithmeticCharacter { character: 'é' }),
            ("1 2", Refusal::TrailingArithmeticTokens),
            ("1 +", Refusal::ArithmeticEnded),
        ] {
            assert_refusal(&format!("echo $(( {body} ))"), refusal);
        }
        assert_refusal(
            &format!("echo $(( {} ))", "1 ".repeat(4_097)),
            Refusal::ArithmeticTokenLimit,
        );
    }

    #[test]
    fn arithmetic_refusals_explain_how_to_use_each_value_in_both_forms() {
        for (bodies, refusal, message) in [
            (
                &["RANDOM % ${#a[@]}", "${#m[@]} > 1", "${#s}"][..],
                Refusal::ArithmeticLength,
                "arithmetic cannot expand `${#...}`. Save the count or length first, as in `n=${#a[@]}; i=$((RANDOM % n))` for a nonempty array or `n=${#m[@]}; (( n > 1 ))` for a table",
            ),
            (
                &["$# > 1", "${#}"],
                Refusal::ArithmeticArgumentCount,
                "arithmetic cannot expand `$#`. Save the argument count first, as in `n=$#; (( n > 1 ))`",
            ),
            (
                &["$? == 0", "${?}"],
                Refusal::ArithmeticStatus,
                "arithmetic cannot expand `$?`. Save the status immediately after the command you want to check, as in `status=$?; (( status == 0 ))`",
            ),
            (
                &["$(echo 7) > 1"],
                Refusal::ArithmeticSubstitution,
                "arithmetic cannot run a command substitution. Save its numeric output first, as in `n=$(echo 2); (( n > 1 ))`",
            ),
            (
                &["${x} + 1", "${m[key]}"],
                Refusal::BracedArithmeticVariable,
                "`${name}` is not supported inside an arithmetic expansion; write `name`, or `n[key]` for one item. One that isn't there counts as 0",
            ),
            (
                &["$"],
                Refusal::ExpectedArithmeticVariable,
                "expected a variable name after `$` in an arithmetic expansion",
            ),
        ] {
            for body in bodies {
                for script in [format!("(( {body} ))"), format!("echo $(( {body} ))")] {
                    let error = parse(&script).expect_err(&script);
                    assert_eq!(error, ParseError::refused(1, refusal.clone()), "{script}");
                    assert_eq!(error.reason(), message, "{script}");
                }
            }
        }
    }

    #[test]
    fn parses_arithmetic_with_precedence() {
        let command = simple_command_of("echo $(( 1 + 2 * 3 ))");
        let WordPart::Arithmetic(expression) = &command.words[1].parts[0] else {
            panic!("expected arithmetic");
        };
        let crate::ast::ArithNode::Binary(ArithBinaryOp::Add, left, right) = expression.node()
        else {
            panic!("expected addition at the root, found {expression:?}");
        };
        assert_eq!(**left, ArithExpr::integer(1));
        assert!(matches!(
            right.node(),
            crate::ast::ArithNode::Binary(ArithBinaryOp::Multiply, _, _)
        ));
    }

    #[test]
    fn an_ampersand_starts_a_job_and_separates_like_a_semicolon() {
        let program = parse("sleep 1 & echo hi").expect("valid script");
        let [Statement::Background(job), Statement::List(_)] = program.statements.as_slice() else {
            panic!("expected a job then a list: {program:?}");
        };
        assert!(matches!(*job.statement, Statement::List(_)));
        assert_eq!(&*job.text, "sleep 1");
        for source in [
            "true & ;",
            "{ echo a; } &",
            "true && false &",
            "while false; do :; done &",
            "a | b &\necho c",
        ] {
            let program = parse(source).unwrap_or_else(|error| panic!("{source}: {error}"));
            assert!(
                matches!(program.statements[0], Statement::Background(_)),
                "{source}: {program:?}"
            );
        }
        parse("if true; then echo a & fi").expect("a job inside a branch");
        let program = parse("while false; do\n  :\ndone &").expect("valid script");
        let Statement::Background(job) = &program.statements[0] else {
            panic!("expected a job");
        };
        assert_eq!(&*job.text, "while false; do\n  :\ndone");
    }

    #[test]
    fn a_function_definition_cannot_be_started_as_a_job() {
        assert_refusal(
            "f() { echo x; } &",
            Refusal::BackgroundFunction {
                name: "f".to_owned(),
            },
        );
    }

    #[test]
    fn a_stray_closing_parenthesis_has_its_typed_refusal() {
        assert_refusal(")", Refusal::UnexpectedRightParen);
    }

    #[test]
    fn dropped_grammar_is_rejected_by_name() {
        assert_refusal("(echo hi)", Refusal::Subshell);
        assert_eq!(
            parse("cat <<<\"$x\"").expect_err("here-string"),
            ParseError::lexical(1, LexError::HereString)
        );
        assert_refusal("diff <(a) b", Refusal::ProcessSubstitution);
        assert_refusal("cat <", Refusal::ExpectedInputFile);
        assert_refusal("cat < a < b", Refusal::MultipleInputs);
        assert_refusal("cat < a <<B\nb\nB", Refusal::MultipleInputs);
        assert_refusal("select x in a; do echo $x; done", Refusal::Select);
        assert_refusal("function f { echo hi; }", Refusal::FunctionKeyword);
        assert_refusal("esac", Refusal::UnmatchedEsac);
    }

    #[test]
    fn parses_case_statements_with_alternatives_and_a_default() {
        let program =
            parse("case $x in\n  a|b) echo ab ;;\n  ready) echo go ;;\n  *) echo other ;;\nesac")
                .expect("valid script");
        let Statement::Case(statement) = &compound_in(&program.statements[0]) else {
            panic!(
                "expected a case statement, found {:?}",
                program.statements[0]
            );
        };
        assert_eq!(statement.clauses.len(), 3);
        assert_eq!(statement.clauses[0].patterns.len(), 2);
        assert_eq!(statement.clauses[2].patterns[0].as_literal(), Some("*"));
    }

    #[test]
    fn a_final_case_clause_may_omit_its_terminator() {
        let program = parse("case $x in a) echo a ;; *) echo b\nesac").expect("valid script");
        let Statement::Case(statement) = &compound_in(&program.statements[0]) else {
            panic!("expected a case statement");
        };
        assert_eq!(statement.clauses.len(), 2);
    }

    #[test]
    fn case_glob_patterns_retain_their_quote_structure() {
        for (pattern, parts) in [
            ("*.json", vec![WordPart::Literal("*.json".to_owned())]),
            ("a?c", vec![WordPart::Literal("a?c".to_owned())]),
            ("[ab]", vec![WordPart::Literal("[ab]".to_owned())]),
            ("'*'", vec![WordPart::SingleQuoted("*".to_owned())]),
            (r"\*", vec![WordPart::SingleQuoted("*".to_owned())]),
            (
                "'*'.json",
                vec![
                    WordPart::SingleQuoted("*".to_owned()),
                    WordPart::Literal(".json".to_owned()),
                ],
            ),
        ] {
            let program =
                parse(&format!("case $f in {pattern}) echo yes ;; esac")).expect("case pattern");
            let Statement::Case(statement) = compound_in(&program.statements[0]) else {
                panic!("expected a case statement");
            };
            assert_eq!(statement.clauses[0].patterns[0], Word { parts });
        }
    }

    #[test]
    fn malformed_case_statements_are_reported() {
        assert_refusal(
            "case $x in a) echo a ;;",
            Refusal::ExpectedReserved {
                expected: "esac",
                context: Construct::Case,
            },
        );
        assert_refusal(
            "case $x in a echo a ;; esac",
            Refusal::ExpectedCasePatternClose,
        );
        assert_refusal(
            "case in a) echo a ;; esac",
            Refusal::ExpectedReserved {
                expected: "in",
                context: Construct::Case,
            },
        );
    }

    #[test]
    fn a_here_document_becomes_the_command_input() {
        let command = simple_command_of("jq . <<EOF\n{\"a\": 1}\nEOF\n");
        assert_eq!(command.words.len(), 2);
        let Some(crate::ast::InputRedirect::HereDoc(document)) = command.redirects.input else {
            panic!("expected a here-document");
        };
        let body = document.body().expect("a here-document body");
        assert_eq!(body.as_literal(), Some("{\"a\": 1}\n"));
    }

    #[test]
    fn a_command_accepts_at_most_one_here_document() {
        assert_refusal("cat <<A <<B\na\nA\nb\nB\n", Refusal::MultipleHereDocuments);
    }

    #[test]
    fn parses_until_loops_and_nested_control_flow() {
        let program = parse(
            "outer() {\n  for a in 1 2; do\n    until false; do\n      if true; then break; fi\n    done\n  done\n}\nouter",
        )
        .expect("nested control flow composes");
        assert_eq!(program.statements.len(), 2);
        let Statement::Function(definition) = &program.statements[0] else {
            panic!("expected a function definition");
        };
        let Statement::For(loop_statement) = &compound_in(&definition.body.statements[0]) else {
            panic!("expected a for loop");
        };
        let Statement::While(inner) = &compound_in(&loop_statement.body.statements[0]) else {
            panic!("expected an until loop");
        };
        assert!(inner.until);
        assert!(matches!(
            compound_in(&inner.body.statements[0]),
            Statement::If(_)
        ));
    }

    #[test]
    fn functions_cannot_shadow_rejected_commands() {
        assert_refusal(
            "eval() { echo hi; }",
            Refusal::RejectedFunction {
                name: "eval".to_owned(),
                rejected: RejectedCommand::Eval,
            },
        );
    }

    #[test]
    fn globbing_characters_parse_as_literal_words() {
        assert_eq!(
            simple_command_of("echo *").words[1].parts,
            vec![WordPart::Literal("*".to_owned())],
            "an unquoted `*` is an ordinary character"
        );
    }

    #[test]
    fn command_substitution_is_parsed_recursively() {
        let command = simple_command_of("x=$(echo hi)");
        let assignment = &command.assignments[0];
        assert_eq!(assignment.name, "x");
        let crate::ast::Assigned::Word(value) = &assignment.value else {
            panic!("{assignment:?}");
        };
        assert!(value.is_bare_command_substitution());
    }

    #[test]
    fn unterminated_blocks_are_reported() {
        assert_refusal(
            "if true; then echo hi",
            Refusal::ExpectedReserved {
                expected: "fi",
                context: Construct::If,
            },
        );
        assert_refusal(
            "for x in a; do echo $x",
            Refusal::ExpectedReserved {
                expected: "done",
                context: Construct::For,
            },
        );
        assert_refusal(
            "f() { echo hi",
            Refusal::ExpectedFunctionClose {
                name: "f".to_owned(),
            },
        );
    }
}

#[cfg(test)]
#[path = "nesting_tests.rs"]
mod nesting_tests;

#[cfg(test)]
#[path = "parser/line_tests.rs"]
mod line_tests;
