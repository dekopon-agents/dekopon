use super::{ArithExpr, CommandFailure, Evaluator, Number, TextIndex};
use dekopon_process::LimitExceeded;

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
            let expression =
                expression.expanded(|name| this.arithmetic_expansion(name, text_index))?;
            this.arithmetic_node(&expression, text_index)
        })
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
