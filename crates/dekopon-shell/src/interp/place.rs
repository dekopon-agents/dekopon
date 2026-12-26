use super::{
    ArithExpr, CommandFailure, Evaluator, Number, TextAccess, TextIndex, Word, arithmetic,
    array::{Spot, Write},
    render_number, unbound,
};
use crate::ast::{ArithBinaryOp, Place, Yields};

impl Evaluator<'_> {
    fn arithmetic_spot(
        &mut self,
        name: &str,
        subscript: &Word,
        access: TextAccess,
    ) -> Result<Spot, CommandFailure> {
        let spot = self.nested(|this| this.locate(name, subscript, access))?;
        match &spot {
            // As in Bash, one blank line doesn't end a loop that counts words.
            Spot::Key(key) if key.is_empty() => Err(CommandFailure::failed(format!(
                "dekopon-shell: {name}[]: bad array subscript"
            ))),
            Spot::Key(_) | Spot::Index(_) => Ok(spot),
        }
    }

    fn item_number(
        &mut self,
        name: &str,
        spot: &Spot,
        text_index: Option<TextIndex<'_>>,
    ) -> Result<Number, CommandFailure> {
        if self.options.nounset && self.binding(name).is_none() {
            return Err(unbound(name));
        }
        let text = self.item(name, spot)?.unwrap_or_default().into_owned();
        self.arithmetic_value(name, &text, text_index)
    }

    pub(super) fn arithmetic_item(
        &mut self,
        name: &str,
        subscript: &Word,
        text_index: Option<TextIndex<'_>>,
    ) -> Result<Number, CommandFailure> {
        let spot = self.arithmetic_spot(name, subscript, TextAccess::Read)?;
        self.item_number(name, &spot, text_index)
    }

    pub(super) fn arithmetic_assign(
        &mut self,
        Place { name, subscript }: &Place,
        operator: Option<ArithBinaryOp>,
        value: &ArithExpr,
        yields: Yields,
    ) -> Result<Number, CommandFailure> {
        let spot = subscript
            .as_ref()
            .map(|word| self.arithmetic_spot(name, word, TextAccess::Write))
            .transpose()?;
        let before = match (operator, &spot) {
            (None, _) => None,
            (Some(operator), Some(spot)) => Some((operator, self.item_number(name, spot, None)?)),
            (Some(operator), None) => {
                let text = self.arithmetic_name(name, None)?.into_owned();
                Some((operator, self.arithmetic_value(name, &text, None)?))
            }
        };
        let value = self.arithmetic_node(value, None)?;
        let (before, after) = match before {
            Some((operator, before)) => (before, arithmetic(operator, before, value)?),
            None => (value, value),
        };
        let text = render_number(after);
        match spot {
            None => self.assign(name, text)?,
            at @ Some(_) => {
                let write = Write {
                    at,
                    text,
                    append: false,
                };
                self.write_items(name, [write], true)?;
            }
        }
        Ok(match yields {
            Yields::Before => before,
            Yields::After => after,
        })
    }
}
