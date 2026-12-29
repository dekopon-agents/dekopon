use super::*;

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
pub(super) struct Completion(u64);

#[derive(Default)]
pub(super) struct Failures {
    pub(super) previous: Option<Completion>,
    pub(super) current: Option<Completion>,
    calls: BTreeMap<Completion, (String, ExitCode)>,
}

impl Failures {
    pub(super) fn record(&mut self, word: &str, status: ExitCode) {
        static NEXT: atomic::AtomicU64 = atomic::AtomicU64::new(0);
        let id = Completion(NEXT.fetch_add(1, atomic::Ordering::Relaxed));
        self.calls.insert(id, (word.to_owned(), status));
        self.current = Some(id);
    }

    pub(super) fn tested(&mut self) {
        self.previous = None;
        if let Some(id) = self.current.take() {
            self.calls.remove(&id);
        }
    }

    pub(super) fn join(&mut self, stage: &mut Self) {
        self.calls.extend(std::mem::take(&mut stage.calls));
    }

    pub(super) fn finish(self) -> FailedCommands {
        let mut positions = BTreeMap::new();
        let mut result = FailedCommands::default();
        for (word, status) in self.calls.values() {
            let next = positions.len();
            let index = *positions.entry((word, *status)).or_insert(next);
            if let Some(entry) = result.entries.get_mut(index) {
                entry.count += 1;
            } else if index < 8 {
                result.entries.push(Entry {
                    word: word.clone(),
                    status: *status,
                    count: 1,
                });
            }
        }
        result.more = positions.len() - result.entries.len();
        result
    }
}

#[derive(Debug, Deserialize, Serialize)]
struct Entry {
    word: String,
    status: ExitCode,
    count: usize,
}

#[derive(Debug, Default, Deserialize, Serialize)]
pub struct FailedCommands {
    entries: Vec<Entry>,
    more: usize,
}

impl FailedCommands {
    const PREFIX: &str = "[failed, script continued: ";

    pub fn shorten_result(
        text: &str,
        room: usize,
        cut: impl FnOnce(&str, usize) -> String,
    ) -> String {
        if text.len() > room
            && let Some(start) = text.rfind(Self::PREFIX)
            && let Some(body) = text[..start].strip_suffix('\n')
            && let Some((line, rest)) = text[start..].split_once('\n')
            && line.ends_with(']')
            && (rest.starts_with("[exit code: ") || rest.starts_with("[incomplete: "))
            && text.len() - start <= room
        {
            let tail = &text[start..];
            let mut shown = cut(body, room.saturating_sub(tail.len() + 1));
            if !shown.is_empty() {
                shown.push('\n');
            }
            shown.push_str(tail);
            return shown;
        }
        cut(text, room)
    }

    pub fn line(&self) -> Option<String> {
        if self.entries.is_empty() {
            return None;
        }
        let mut entries = Vec::new();
        for entry in &self.entries {
            let mut item = format!("{} exit {}", entry.word, entry.status);
            if entry.count > 1 {
                item.push_str(&format!(" ×{}", entry.count));
            }
            entries.push(item);
        }
        if self.more > 0 {
            entries.push(format!("and {} more", self.more));
        }
        Some(format!("{}{}]", Self::PREFIX, entries.join(", ")))
    }
}
