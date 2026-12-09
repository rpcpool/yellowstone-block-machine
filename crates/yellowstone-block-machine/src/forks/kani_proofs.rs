//! Kani proof harnesses for [`Forks`]. Run them with `cargo kani -p yellowstone-block-machine`.
//! Each harness applies a bounded sequence of the operations that `BlocksStateMachine` calls,
//! with every possible choice of operation and slot, and checks a property after each step.

use super::*;

/// Slots are `0..SLOTS`. A parent is always a lower slot than its child, as on Solana.
const SLOTS: u8 = 4;
/// Number of operations in each sequence.
const STEPS: usize = 3;
/// The shortest sequences that reach a rooted chain with a gap need five operations.
const LONG_STEPS: usize = 5;

#[derive(Clone, Copy, Debug)]
enum Op {
    Reparent { slot: u8, parent: u8 },
    Root(u8),
    Fork(u8),
    Truncate,
}

impl Op {
    fn slots(self) -> [Option<u8>; 2] {
        match self {
            Op::Reparent { slot, parent } => [Some(slot), Some(parent)],
            Op::Root(slot) | Op::Fork(slot) => [Some(slot), None],
            Op::Truncate => [None, None],
        }
    }
}

fn any_slot() -> u8 {
    kani::any_where(|slot: &u8| *slot < SLOTS)
}

fn any_op() -> Op {
    match kani::any::<u8>() {
        0 => {
            let slot = any_slot();
            let parent = kani::any_where(|parent: &u8| *parent < slot);
            Op::Reparent { slot, parent }
        }
        1 => Op::Root(any_slot()),
        2 => Op::Fork(any_slot()),
        _ => Op::Truncate,
    }
}

struct Run {
    forks: Forks<u8>,
    forked: FxHashSet<u8>,
    /// What `make_slot_rooted_with_rooted_trace` reported as rooted during the last step.
    rooted_trace: FxHashSet<u8>,
    /// Every root that `truncate_excess_rooted_slots` removed so far.
    truncated_roots: BTreeSet<u8>,
}

impl Run {
    fn new() -> Self {
        let capacity = kani::any_where(|capacity: &usize| (1..=2).contains(capacity));
        Self {
            forks: Forks::with_max_capacity(capacity),
            forked: Default::default(),
            rooted_trace: Default::default(),
            truncated_roots: Default::default(),
        }
    }

    /// AGENTS.md invariant 8: callers mark a slot as forked only once it is a node.
    fn assume_caller_contract(&self, op: Op) {
        if let Op::Fork(slot) = op {
            kani::assume(self.forks.contains(&slot));
        }
    }

    fn apply(&mut self, op: Op) {
        self.rooted_trace.clear();
        match op {
            Op::Reparent { slot, parent } => {
                self.forks.reparent_with_rooted_trace(
                    slot,
                    parent,
                    &mut self.forked,
                    &mut self.rooted_trace,
                );
            }
            Op::Root(slot) => self.forks.make_slot_rooted_with_rooted_trace(
                slot,
                &mut self.forked,
                &mut self.rooted_trace,
            ),
            Op::Fork(slot) => self.forks.mark_slot_as_forked(slot, &mut self.forked),
            Op::Truncate => {
                let before = self.forks.rooted_slots.clone();
                let mut removed = FxHashSet::default();
                self.forks.truncate_excess_rooted_slots(&mut removed);
                let truncated = before.difference(&self.forks.rooted_slots).copied();
                Extend::extend(&mut self.truncated_roots, truncated);
            }
        }
    }
}

/// No operation sequence panics, overflows or loops forever, including a full graph walk.
#[kani::proof]
#[kani::unwind(6)]
fn no_panic() {
    let mut run = Run::new();
    for _ in 0..STEPS {
        run.apply(any_op());
    }
    let _ = run.forks.visit_slots().count();
    let _ = run.forks.capacity_status();
}

/// Every child-to-parent edge points to a parent that is still a node and still lists the child.
#[kani::proof]
#[kani::unwind(6)]
fn reverse_edges_point_to_live_parents() {
    let mut run = Run::new();
    for _ in 0..STEPS {
        let op = any_op();
        run.assume_caller_contract(op);
        run.apply(op);
        for (child, parent) in run.forks.reverse_parent_children_map.iter() {
            let children = run.forks.parent_children_map.get(parent);
            assert!(
                children.is_some_and(|children| children.contains(child)),
                "reverse edge child -> parent has no matching forward edge"
            );
        }
    }
}

/// A root that truncation removed is never reported as rooted again, unless a later
/// operation names it. The harness only generates operations that do not name it.
#[kani::proof]
#[kani::unwind(7)]
#[kani::solver(kissat)]
fn truncated_roots_stay_gone() {
    let mut run = Run::new();
    for _ in 0..LONG_STEPS {
        let op = any_op();
        run.assume_caller_contract(op);
        for slot in op.slots().into_iter().flatten() {
            kani::assume(!run.truncated_roots.contains(&slot));
        }
        run.apply(op);
        for slot in run.rooted_trace.iter() {
            assert!(
                !run.truncated_roots.contains(slot),
                "a truncated root was reported as rooted again"
            );
        }
    }
}

/// Every forked slot is a node of the graph, so that truncation can remove it later.
#[kani::proof]
#[kani::unwind(6)]
fn forked_slots_are_nodes() {
    let mut run = Run::new();
    for _ in 0..STEPS {
        let op = any_op();
        run.assume_caller_contract(op);
        run.apply(op);
        for slot in run.forks.forked_slots.iter() {
            assert!(
                run.forks.parent_children_map.contains_key(slot),
                "forked slot is not a node"
            );
        }
    }
}

/// When a rooted slot has a rooted child, every other child that is not rooted is forked.
#[kani::proof]
#[kani::unwind(7)]
#[kani::solver(kissat)]
fn siblings_of_the_rooted_chain_are_forked() {
    let mut run = Run::new();
    for _ in 0..LONG_STEPS {
        let op = any_op();
        run.assume_caller_contract(op);
        run.apply(op);
        let forks = &run.forks;
        for (parent, children) in forks.parent_children_map.iter() {
            if !forks.is_rooted_slot(parent) || !children.iter().any(|c| forks.is_rooted_slot(c)) {
                continue;
            }
            for child in children.iter() {
                assert!(
                    forks.is_rooted_slot(child) || forks.forked_slots.contains(child),
                    "sibling of a rooted slot is neither rooted nor forked"
                );
            }
        }
    }
}

/// Three parent edges, then two roots, over every choice of slots. Smaller than the
/// free-form harness above, so the solver can finish it.
#[kani::proof]
#[kani::unwind(7)]
#[kani::solver(kissat)]
fn siblings_forked_after_edges_then_roots() {
    let mut run = Run::new();
    for _ in 0..3 {
        let slot = any_slot();
        let parent = kani::any_where(|parent: &u8| *parent < slot);
        run.apply(Op::Reparent { slot, parent });
    }
    run.apply(Op::Root(any_slot()));
    run.apply(Op::Root(any_slot()));
    let forks = &run.forks;
    for (parent, children) in forks.parent_children_map.iter() {
        if !forks.is_rooted_slot(parent) || !children.iter().any(|c| forks.is_rooted_slot(c)) {
            continue;
        }
        for child in children.iter() {
            assert!(
                forks.is_rooted_slot(child) || forks.forked_slots.contains(child),
                "sibling of a rooted slot is neither rooted nor forked"
            );
        }
    }
}

/// Root, edge, root, truncate, root, over every choice of slots and capacity 1.
#[kani::proof]
#[kani::unwind(7)]
#[kani::solver(kissat)]
fn truncated_root_not_rerooted_by_leftover_child() {
    let mut run = Run {
        forks: Forks::with_max_capacity(1),
        forked: Default::default(),
        rooted_trace: Default::default(),
        truncated_roots: Default::default(),
    };
    run.apply(Op::Root(any_slot()));
    let slot = any_slot();
    let parent = kani::any_where(|parent: &u8| *parent < slot);
    run.apply(Op::Reparent { slot, parent });
    run.apply(Op::Root(any_slot()));
    run.apply(Op::Truncate);
    let last = any_slot();
    kani::assume(!run.truncated_roots.contains(&last));
    run.apply(Op::Root(last));
    for slot in run.rooted_trace.iter() {
        assert!(
            !run.truncated_roots.contains(slot),
            "a truncated root was reported as rooted again"
        );
    }
}

/// Root one slot, then add two parent edges, over every choice among three slots.
#[kani::proof]
#[kani::unwind(5)]
#[kani::solver(kissat)]
fn siblings_forked_after_root_then_edges() {
    let any_small = || kani::any_where(|slot: &u8| *slot < 3);
    let mut run = Run::new();
    run.apply(Op::Root(any_small()));
    for _ in 0..2 {
        let slot = any_small();
        let parent = kani::any_where(|parent: &u8| *parent < slot);
        run.apply(Op::Reparent { slot, parent });
    }
    let forks = &run.forks;
    for (parent, children) in forks.parent_children_map.iter() {
        if !forks.is_rooted_slot(parent) || !children.iter().any(|c| forks.is_rooted_slot(c)) {
            continue;
        }
        for child in children.iter() {
            assert!(
                forks.is_rooted_slot(child) || forks.forked_slots.contains(child),
                "sibling of a rooted slot is neither rooted nor forked"
            );
        }
    }
}
