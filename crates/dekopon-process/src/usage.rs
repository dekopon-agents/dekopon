use std::sync::{
    Arc,
    atomic::{AtomicU32, AtomicU64, Ordering},
};

use dekopon_core::CallUsage;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct UsageTotal {
    pub calls: u32,
    pub fuel: u64,
    pub peak_memory_bytes: u64,
}

#[derive(Clone, Debug, Default)]
pub struct UsageMeter(Arc<Node>);

#[derive(Debug, Default)]
struct Node {
    calls: AtomicU32,
    fuel: AtomicU64,
    peak_memory_bytes: AtomicU64,
    parent: Option<UsageMeter>,
}

impl UsageMeter {
    #[must_use]
    pub fn child(&self) -> Self {
        Self(Arc::new(Node {
            parent: Some(self.clone()),
            ..Node::default()
        }))
    }

    pub fn record(&self, usage: CallUsage) {
        let mut next = Some(self);
        while let Some(Self(node)) = next {
            node.calls.fetch_add(1, Ordering::Relaxed);
            node.fuel
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |fuel| {
                    Some(fuel.saturating_add(usage.fuel))
                })
                .ok();
            node.peak_memory_bytes
                .fetch_max(usage.peak_memory_bytes, Ordering::Relaxed);
            next = node.parent.as_ref();
        }
    }

    #[must_use]
    pub fn total(&self) -> UsageTotal {
        let Self(node) = self;
        UsageTotal {
            calls: node.calls.load(Ordering::Relaxed),
            fuel: node.fuel.load(Ordering::Relaxed),
            peak_memory_bytes: node.peak_memory_bytes.load(Ordering::Relaxed),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{CallUsage, UsageMeter, UsageTotal};

    #[test]
    fn a_child_meter_feeds_its_ancestors_and_never_its_siblings() {
        let root = UsageMeter::default();
        let (first, second) = (root.child(), root.child());
        let grandchild = first.child();
        first.record(CallUsage {
            fuel: 5,
            peak_memory_bytes: 10,
        });
        grandchild.record(CallUsage {
            fuel: 7,
            peak_memory_bytes: 4,
        });
        second.record(CallUsage {
            fuel: u64::MAX,
            peak_memory_bytes: 30,
        });
        let total = |calls, fuel, peak_memory_bytes| UsageTotal {
            calls,
            fuel,
            peak_memory_bytes,
        };
        assert_eq!(grandchild.total(), total(1, 7, 4));
        assert_eq!(first.total(), total(2, 12, 10));
        assert_eq!(second.total(), total(1, u64::MAX, 30));
        assert_eq!(root.total(), total(3, u64::MAX, 30));
    }
}
