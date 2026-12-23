use std::ops::Range;

use super::check_list_entries;
use crate::builtins::CommandFailure;

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Selection {
    ranges: Vec<(usize, Option<usize>)>,
}

impl Selection {
    pub(crate) fn parse(command: &str, list: &str) -> Result<Self, CommandFailure> {
        check_list_entries(
            command,
            list,
            ',',
            "positions in the list",
            "write neighbours as a range like 1-9",
        )?;
        let mut ranges = Vec::new();
        for entry in list.split(',') {
            let entry = entry.trim();
            if entry.is_empty() {
                return Err(CommandFailure::usage(format!(
                    "{command}: empty entry in selection list {list:?}"
                )));
            }
            let parsed = match entry.split_once('-') {
                None => {
                    let position = parse_position(command, entry)?;
                    (position, Some(position))
                }
                Some(("", end)) => (1, Some(parse_position(command, end)?)),
                Some((start, "")) => (parse_position(command, start)?, None),
                Some((start, end)) => (
                    parse_position(command, start)?,
                    Some(parse_position(command, end)?),
                ),
            };
            if let (start, Some(end)) = parsed
                && start > end
            {
                return Err(CommandFailure::usage(format!(
                    "{command}: selection {entry:?} ends before it starts"
                )));
            }
            ranges.push(parsed);
        }
        ranges.sort_unstable_by_key(|(start, _)| *start);
        let mut merged: Vec<(usize, Option<usize>)> = Vec::with_capacity(ranges.len());
        for (start, end) in ranges {
            if let Some((_, previous_end)) = merged.last_mut()
                && previous_end.is_none_or(|last| start <= last.saturating_add(1))
            {
                *previous_end = match (*previous_end, end) {
                    (None, _) | (_, None) => None,
                    (Some(left), Some(right)) => Some(left.max(right)),
                };
            } else {
                merged.push((start, end));
            }
        }
        Ok(Self { ranges: merged })
    }

    pub(super) fn spans(
        &self,
        boundaries: impl Iterator<Item = Range<usize>>,
        line_len: usize,
    ) -> impl Iterator<Item = Range<usize>> {
        let mut boundaries = boundaries.enumerate();
        self.ranges
            .iter()
            .enumerate()
            .map_while(move |(run, &(first, last))| {
                let (_, boundary) = boundaries.find(|(index, _)| index + 1 == first)?;
                let start = if run == 0 {
                    boundary.end
                } else {
                    boundary.start
                };
                // Merged ranges leave a gap, so consuming the next start cannot skip a selection.
                let end = last
                    .and_then(|last| boundaries.find(|(index, _)| *index == last))
                    .map_or(line_len, |(_, boundary)| boundary.start);
                Some(start..end)
            })
    }
}

#[allow(
    clippy::map_err_ignore,
    reason = "ParseIntError separates only empty, non-digit, and overflow for a field spec the \
              message quotes back in full; the zero check below is what distinguishes the one \
              rejection an operator is likely to hit"
)]
fn parse_position(command: &str, text: &str) -> Result<usize, CommandFailure> {
    let position = text.trim().parse::<usize>().map_err(|_| {
        CommandFailure::usage(format!("{command}: {text:?} is not a positive position"))
    })?;
    if position == 0 {
        return Err(CommandFailure::usage(format!(
            "{command}: positions are one-based, so 0 is not valid"
        )));
    }
    Ok(position)
}

#[cfg(test)]
mod tests {
    use super::{CommandFailure, Selection};

    #[test]
    fn unordered_overlapping_ranges_merge_and_spans_advance_once() {
        let selection = Selection::parse("cut", "9-,3-5,1-2,4-8").expect("valid ranges");
        assert_eq!(selection.ranges, vec![(1, None)]);
        assert_eq!(
            selection.spans((0..999).map(|i| i..i), 999).next(),
            Some(0..999)
        );
        let selection = Selection::parse("cut", "8,2,5-6").expect("valid gaps");
        assert_eq!(
            selection.spans((0..9).map(|i| i..i), 9).collect::<Vec<_>>(),
            [1..2, 4..6, 7..8]
        );
    }

    #[test]
    fn malformed_selections_are_rejected() {
        for list in ["0", "3-1", "x", "1,,2", ""] {
            assert!(
                Selection::parse("cut", list).is_err(),
                "{list:?} must be rejected"
            );
        }
    }

    #[test]
    fn a_list_past_the_limit_is_refused_by_count() {
        let list = |count: usize| {
            (1..=count)
                .map(|position| position.to_string())
                .collect::<Vec<_>>()
                .join(",")
        };
        let allowed = Selection::parse("cut", &list(65_536)).expect("at the limit");
        assert_eq!(allowed.ranges, vec![(1, Some(65_536))]);
        assert_eq!(
            Selection::parse("cut", &list(65_537)),
            Err(CommandFailure::usage(
                "cut: 65537 positions in the list; the limit is 65536, so write neighbours as a range like 1-9"
            ))
        );
    }
}
