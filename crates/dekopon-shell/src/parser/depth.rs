use super::{Construct, TooDeep};
use super::{Definitions, MAX_NESTING_DEPTH, ParseError, too_deep};
use std::cell::RefCell;

pub(super) const MAX_PARAMETER_NESTING: u32 = 32;

#[derive(Clone, Copy, Debug)]
pub(crate) struct Depth<'d> {
    lexer: u32,
    block: u32,
    pub(super) definitions: &'d RefCell<Definitions>,
}

#[cfg(test)]
pub(crate) fn test_depth() -> Depth<'static> {
    Depth {
        lexer: 0,
        block: 0,
        definitions: Box::leak(Box::default()),
    }
}

impl<'d> Depth<'d> {
    pub(super) const fn top(definitions: &'d RefCell<Definitions>) -> Self {
        Self {
            lexer: 0,
            block: 1,
            definitions,
        }
    }

    pub(super) fn nest(
        self,
        units: u32,
        line: usize,
        construct: Construct,
    ) -> Result<Self, ParseError> {
        if self.lexer + self.block + units > MAX_NESTING_DEPTH {
            return Err(too_deep(line, construct));
        }
        Ok(Self {
            block: self.block + units,
            ..self
        })
    }

    pub(super) fn substitution(self, line: usize) -> Result<Self, ParseError> {
        let sum = self.lexer + self.block;
        if sum >= MAX_NESTING_DEPTH - 1 {
            return Err(ParseError::TooDeep {
                line,
                refusal: TooDeep::CommandSubstitution,
            });
        }
        Ok(Self {
            lexer: sum + 1,
            block: 1,
            ..self
        })
    }

    pub(crate) fn parameter(self, line: usize) -> Result<Self, ParseError> {
        if self.lexer + 1 >= MAX_PARAMETER_NESTING {
            return Err(ParseError::TooDeep {
                line,
                refusal: TooDeep::Parameter,
            });
        }
        Ok(Self {
            lexer: self.lexer + 1,
            ..self
        })
    }

    pub(super) fn arithmetic_group(self, line: usize) -> Result<Self, ParseError> {
        self.nest(1, line, Construct::Arithmetic)
    }
}
