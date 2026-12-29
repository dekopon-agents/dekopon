use std::{
    borrow::Cow,
    sync::{Arc, OnceLock},
};

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Program {
    pub statements: Vec<Statement>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Statement {
    List(AndOrList),
    If(IfStatement),
    For(ForLoop),
    While(WhileLoop),
    Case(CaseStatement),
    Group(Program),
    Conditional(Conditional),
    Arithmetic(ArithExpr),
    Function(FunctionDefinition),
    Background(Background),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Background {
    pub statement: Arc<Statement>,
    pub text: Arc<str>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AndOrList {
    pub first: Pipeline,
    pub rest: Vec<(AndOr, Pipeline)>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AndOr {
    And,
    Or,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Pipeline {
    pub commands: Vec<Command>,
    pub negated: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Command {
    Simple(SimpleCommand),
    Compound {
        statement: Box<Statement>,
        redirects: Vec<Redirect>,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SimpleCommand {
    pub assignments: Vec<Assignment>,
    pub words: Vec<Word>,
    pub declared: Vec<Assignment>,
    pub redirects: Vec<Redirect>,
    pub here_doc: Option<HereDocument>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct HereDocument(Arc<OnceLock<Word>>);

impl HereDocument {
    pub(crate) fn fill(&self, body: Word) {
        self.0.get_or_init(|| body);
    }

    #[must_use]
    pub(crate) fn body(&self) -> Option<&Word> {
        self.0.get()
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Assignment {
    pub name: String,
    pub value: Assigned,
    pub append: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Assigned {
    Word(Word),
    Element { subscript: Word, value: Word },
    List(Vec<ListItem>),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ListItem {
    Plain(Word),
    Keyed {
        subscript: Word,
        value: Word,
        append: bool,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Stream {
    Stdout,
    Stderr,
    Both,
}

impl Stream {
    #[must_use]
    pub const fn descriptor(self) -> &'static str {
        match self {
            Self::Stdout => "1",
            Self::Stderr => "2",
            Self::Both => "&",
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RedirectTarget {
    Buffer { append: bool, target: Word },
    Stream(Stream),
}

pub const DEV_NULL: &str = "/dev/null";

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Redirect {
    pub source: Stream,
    pub target: RedirectTarget,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IfStatement {
    pub branches: Vec<(AndOrList, Program)>,
    pub otherwise: Option<Program>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ForLoop {
    pub variable: String,
    pub words: Vec<Word>,
    pub body: Program,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WhileLoop {
    pub condition: AndOrList,
    pub body: Program,
    pub until: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CaseStatement {
    pub subject: Word,
    pub clauses: Vec<CaseClause>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CaseClause {
    pub patterns: Vec<Word>,
    pub body: Program,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FunctionDefinition {
    pub name: String,
    pub body: Arc<Program>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Word {
    pub parts: Vec<WordPart>,
}

impl Word {
    #[must_use]
    pub(crate) fn as_literal(&self) -> Option<&str> {
        match self.parts.as_slice() {
            [WordPart::Literal(text)] => Some(text),
            _ => None,
        }
    }

    pub(crate) fn describe(&self) -> String {
        self.as_literal().map_or_else(
            || "with expansions".to_owned(),
            |literal| format!("{literal:?}"),
        )
    }

    #[must_use]
    #[cfg(test)]
    pub(crate) fn is_bare_command_substitution(&self) -> bool {
        matches!(self.parts.as_slice(), [WordPart::CommandSubstitution(_)])
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum WordPart {
    Asset(dekopon_core::AssetNumber),
    Literal(String),
    SingleQuoted(String),
    DoubleQuoted(Vec<WordPart>),
    Parameter(Parameter),
    CommandSubstitution(Program),
    Arithmetic(ArithExpr),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Parameter {
    Named {
        name: String,
        index: Option<Index>,
        modifier: Modifier,
        length: bool,
    },
    Positional(usize),
    PositionalDefault {
        position: usize,
        colon: bool,
        word: Word,
    },
    AllPositional,
    AllPositionalJoined,
    PositionalCount,
    LastStatus,
    LastJob,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Index {
    At(Word),
    All,
    AllJoined,
    Keys,
    KeysJoined,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Modifier {
    None,
    Default {
        colon: bool,
        word: Word,
    },
    Assign {
        colon: bool,
        word: Word,
    },
    Require {
        colon: bool,
        word: Option<Word>,
    },
    Alternate {
        colon: bool,
        word: Word,
    },
    Strip {
        side: Side,
        length: MatchLength,
        pattern: Word,
    },
    Replace {
        mode: ReplaceMode,
        pattern: Word,
        replacement: Word,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Conditional {
    Test(Vec<Word>),
    Match { subject: Word, pattern: Word },
    Not(Box<Conditional>),
    And(Vec<Conditional>),
    Or(Vec<Conditional>),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Side {
    Prefix,
    Suffix,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MatchLength {
    Shortest,
    Longest,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReplaceMode {
    First,
    All,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ArithExpr {
    node: ArithNode,
    height: Height,
    indexes: bool,
    expands: bool,
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct Height(u32);

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct ArithTooDeep;

impl ArithExpr {
    pub(crate) fn integer(value: i64) -> Self {
        Self {
            node: ArithNode::Integer(value),
            height: Height(0),
            indexes: false,
            expands: false,
        }
    }
    pub(crate) fn float(value: f64) -> Self {
        Self {
            node: ArithNode::Float(value),
            height: Height(0),
            indexes: false,
            expands: false,
        }
    }
    pub(crate) fn expansion(value: String) -> Self {
        Self {
            node: ArithNode::Variable(value),
            height: Height(0),
            indexes: false,
            expands: true,
        }
    }
    pub(crate) fn place(place: Place) -> Self {
        let indexes = place.subscript.is_some();
        Self {
            node: match place.subscript {
                Some(subscript) => ArithNode::Item {
                    name: place.name,
                    subscript,
                },
                None => ArithNode::Variable(place.name),
            },
            height: Height(0),
            indexes,
            expands: false,
        }
    }
    pub(crate) fn assign(
        place: Place,
        operator: Option<ArithBinaryOp>,
        value: Self,
        yields: Yields,
    ) -> Result<Self, ArithTooDeep> {
        let height = value.height.next()?;
        let indexes = place.subscript.is_some() || value.indexes;
        Ok(Self {
            expands: value.expands,
            node: ArithNode::Assign {
                place,
                operator,
                value: Box::new(value),
                yields,
            },
            height,
            indexes,
        })
    }
    pub(crate) fn unary(op: ArithUnaryOp, operand: Self) -> Result<Self, ArithTooDeep> {
        let height = operand.height.next()?;
        let indexes = operand.indexes;
        Ok(Self {
            expands: operand.expands,
            node: ArithNode::Unary(op, Box::new(operand)),
            height,
            indexes,
        })
    }
    pub(crate) fn binary(op: ArithBinaryOp, left: Self, right: Self) -> Result<Self, ArithTooDeep> {
        let height = Height(left.height.0.max(right.height.0)).next()?;
        let indexes = left.indexes || right.indexes;
        Ok(Self {
            expands: left.expands || right.expands,
            node: ArithNode::Binary(op, Box::new(left), Box::new(right)),
            height,
            indexes,
        })
    }
    pub(crate) fn expanded<E>(
        &self,
        mut read: impl FnMut(&str) -> Result<ArithNode, E>,
    ) -> Result<Cow<'_, Self>, E> {
        let mut expression = Cow::Borrowed(self);
        if self.expands {
            expression.to_mut().expand(&mut read)?;
        }
        Ok(expression)
    }
    fn expand<E>(&mut self, read: &mut impl FnMut(&str) -> Result<ArithNode, E>) -> Result<(), E> {
        if self.expands {
            match &mut self.node {
                ArithNode::Variable(name) => self.node = read(name)?,
                ArithNode::Assign { value, .. } | ArithNode::Unary(_, value) => {
                    value.expand(read)?
                }
                ArithNode::Binary(_, left, right) => {
                    left.expand(read)?;
                    right.expand(read)?;
                }
                ArithNode::Integer(_) | ArithNode::Float(_) | ArithNode::Item { .. } => {}
            }
            self.expands = false;
        }
        Ok(())
    }
    pub(crate) fn operators_around_indexes(&self) -> u32 {
        if self.indexes { self.height.0 } else { 0 }
    }
    pub(crate) fn node(&self) -> &ArithNode {
        &self.node
    }
}

impl Height {
    fn next(self) -> Result<Self, ArithTooDeep> {
        if self.0 >= 64 {
            return Err(ArithTooDeep);
        }
        Ok(Self(self.0 + 1))
    }
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum ArithNode {
    Integer(i64),
    Float(f64),
    Variable(String),
    Item {
        name: String,
        subscript: Word,
    },
    Assign {
        place: Place,
        operator: Option<ArithBinaryOp>,
        value: Box<ArithExpr>,
        yields: Yields,
    },
    Unary(ArithUnaryOp, Box<ArithExpr>),
    Binary(ArithBinaryOp, Box<ArithExpr>, Box<ArithExpr>),
}

impl Eq for ArithExpr {}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Place {
    pub(crate) name: String,
    pub(crate) subscript: Option<Word>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Yields {
    Before,
    After,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ArithUnaryOp {
    Negate,
    Not,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ArithBinaryOp {
    Add,
    Subtract,
    Multiply,
    Divide,
    Remainder,
    Less,
    LessOrEqual,
    Greater,
    GreaterOrEqual,
    Equal,
    NotEqual,
    And,
    Or,
}
