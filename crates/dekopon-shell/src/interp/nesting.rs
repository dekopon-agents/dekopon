use super::{ArithExpr, ArithNode, CommandFailure, Evaluator, Number, TextIndex, Word, WordPart};
use dekopon_process::LimitExceeded;
use std::borrow::Cow;

// An index can hold another expression, so the operators around one stay on the stack under it.
const OPERATORS_PER_LEVEL: u32 = 4;

pub(super) struct Nesting(u32);

impl Nesting {
    pub(super) fn root() -> Self {
        Self(0)
    }
    pub(super) fn fork(&self) -> Self {
        Self(self.0)
    }
}

impl Evaluator<'_> {
    pub(super) fn nested<T, E: From<LimitExceeded>>(
        &mut self,
        f: impl FnOnce(&mut Self) -> Result<T, E>,
    ) -> Result<T, E> {
        self.nested_by(1, f)
    }

    pub(super) fn evaluate_arithmetic_with(
        &mut self,
        expression: &ArithExpr,
        text_index: Option<TextIndex<'_>>,
    ) -> Result<Number, CommandFailure> {
        let levels = expression.operators_around_indexes() / OPERATORS_PER_LEVEL;
        self.nested_by(levels, |this| {
            let mut expression = Cow::Borrowed(expression);
            if expression.expands {
                this.expand_arithmetic(expression.to_mut(), text_index)?;
            }
            this.arithmetic_node(&expression, text_index)
        })
    }

    fn expand_arithmetic(
        &mut self,
        expression: &mut ArithExpr,
        text_index: Option<TextIndex<'_>>,
    ) -> Result<(), CommandFailure> {
        if !expression.expands {
            return Ok(());
        }
        match &mut expression.node {
            ArithNode::Variable(name) => {
                expression.node = self.arithmetic_expansion(name, text_index)?;
            }
            ArithNode::Item { name, subscript } => self.expand_index(name, subscript)?,
            ArithNode::Assign { place, value, .. } => {
                if let Some(word) = &mut place.subscript {
                    self.expand_index(&place.name, word)?;
                }
                self.expand_arithmetic(value, text_index)?;
            }
            ArithNode::Unary(_, value) => self.expand_arithmetic(value, text_index)?,
            ArithNode::Binary(_, left, right) => {
                self.expand_arithmetic(left, text_index)?;
                self.expand_arithmetic(right, text_index)?;
            }
            ArithNode::Integer(_) | ArithNode::Float(_) => {}
        }
        Ok(())
    }

    fn expand_index(&mut self, name: &str, word: &mut Word) -> Result<(), CommandFailure> {
        let text = self.nested(|this| {
            if this.is_table(name) {
                this.expand_quoted(&word.parts)
            } else {
                this.subscript_text(word)
            }
        })?;
        word.parts = vec![WordPart::SingleQuoted(text)];
        Ok(())
    }

    fn nested_by<T, E: From<LimitExceeded>>(
        &mut self,
        levels: u32,
        f: impl FnOnce(&mut Self) -> Result<T, E>,
    ) -> Result<T, E> {
        if self.nesting.0 + levels > self.limits.max_recursion_depth {
            return Err(LimitExceeded::RecursionDepth {
                maximum: self.limits.max_recursion_depth,
            }
            .into());
        }
        let saved = self.nesting.0;
        self.nesting.0 += levels;
        let result = f(self);
        self.nesting.0 = saved;
        result
    }
}
