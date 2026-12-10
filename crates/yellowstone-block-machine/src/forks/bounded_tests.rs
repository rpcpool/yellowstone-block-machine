//! Enumerate one to five operations on slots 0 through 3 at rooted capacities 1 and 2.
//! Parents have lower slot numbers. Operations never name an evicted root and only fork existing, unrooted nodes.
//! Run with `cargo test -p yellowstone-block-machine bounded_fork_graph -- --nocapture` to see the property counts.

use super::*;

const SLOTS: std::ops::Range<u8> = 0..4;
const MAX_STEPS: usize = 5;

#[derive(Clone, Copy, Debug)]
enum Op {
    Reparent(u8, u8),
    Root(u8),
    Fork(u8),
    Truncate,
}

#[derive(Clone)]
struct Model {
    graph: Forks<u8>,
    evicted: BTreeSet<u8>,
}

impl Model {
    fn accepts(&self, op: Op) -> bool {
        match op {
            Op::Reparent(slot, parent) => {
                !self.evicted.contains(&slot) && !self.evicted.contains(&parent)
            }
            Op::Root(slot) => !self.evicted.contains(&slot),
            Op::Fork(slot) => {
                !self.evicted.contains(&slot)
                    && self.graph.contains(&slot)
                    && !self.graph.is_rooted_slot(&slot)
            }
            Op::Truncate => true,
        }
    }

    fn apply(&mut self, op: Op) {
        match op {
            Op::Reparent(slot, parent) => {
                self.graph
                    .reparent_with_rooted_trace(slot, parent, &mut NoTrace, &mut NoTrace);
                assert_eq!(self.graph.get_parent(&slot), Some(parent));
                assert!(self.graph.parent_children_map[&parent].contains(&slot));
            }
            Op::Root(slot) => {
                self.graph.make_slot_rooted(slot, &mut NoTrace);
                assert!(self.graph.is_rooted_slot(&slot));
            }
            Op::Fork(slot) => {
                self.graph.mark_slot_as_forked(slot, &mut NoTrace);
                assert!(self.graph.forked_slots.contains(&slot));
            }
            Op::Truncate => {
                let before = self.graph.rooted_slots.clone();
                self.graph
                    .truncate_excess_rooted_slots(&mut FxHashSet::default());
                assert!(self.graph.rooted_slots.len() <= self.graph.max_rooted_depth_capacity);
                Extend::extend(
                    &mut self.evicted,
                    before.difference(&self.graph.rooted_slots).copied(),
                );
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
struct Violations {
    missing_forward_edge: bool,
    evicted_root_returned: bool,
    missing_fork_node: bool,
    unclassified_sibling: bool,
}

impl Violations {
    fn observe(&mut self, model: &Model) {
        let graph = &model.graph;
        self.missing_forward_edge |=
            graph
                .reverse_parent_children_map
                .iter()
                .any(|(child, parent)| {
                    !graph
                        .parent_children_map
                        .get(parent)
                        .is_some_and(|children| children.contains(child))
                });
        self.evicted_root_returned |= !model.evicted.is_disjoint(&graph.rooted_slots);
        self.missing_fork_node |= graph.forked_slots.iter().any(|slot| !graph.contains(slot));
        self.unclassified_sibling |= graph.parent_children_map.iter().any(|(parent, children)| {
            graph.is_rooted_slot(parent)
                && children.iter().any(|slot| graph.is_rooted_slot(slot))
                && children
                    .iter()
                    .any(|slot| !graph.is_rooted_slot(slot) && !graph.forked_slots.contains(slot))
        });
    }
}

#[derive(Default, Debug)]
struct Counts {
    sequences: usize,
    missing_forward_edge: usize,
    evicted_root_returned: usize,
    missing_fork_node: usize,
    unclassified_sibling: usize,
}

fn enumerate(model: &Model, ops: &[Op], remaining: usize, seen: Violations, counts: &mut Counts) {
    if remaining == 0 {
        return;
    }
    for &op in ops {
        if !model.accepts(op) {
            continue;
        }
        let mut next = model.clone();
        next.apply(op);
        let mut violations = seen;
        violations.observe(&next);
        counts.sequences += 1;
        counts.missing_forward_edge += usize::from(violations.missing_forward_edge);
        counts.evicted_root_returned += usize::from(violations.evicted_root_returned);
        counts.missing_fork_node += usize::from(violations.missing_fork_node);
        counts.unclassified_sibling += usize::from(violations.unclassified_sibling);
        enumerate(&next, ops, remaining - 1, violations, counts);
    }
}

#[test]
fn bounded_fork_graph() {
    let mut ops = vec![Op::Truncate];
    for slot in SLOTS {
        ops.push(Op::Root(slot));
        ops.push(Op::Fork(slot));
        ops.extend((0..slot).map(|parent| Op::Reparent(slot, parent)));
    }
    let mut counts = Counts::default();
    for capacity in 1..=2 {
        let model = Model {
            graph: Forks::with_max_capacity(capacity),
            evicted: BTreeSet::new(),
        };
        enumerate(&model, &ops, MAX_STEPS, Violations::default(), &mut counts);
    }
    println!("{counts:#?}");
    // Truncation can remove fork nodes, which changes the set of valid subsequent Fork operations.
    assert_eq!(counts.sequences, 600_730);
    assert_eq!(counts.unclassified_sibling, 0);
}
