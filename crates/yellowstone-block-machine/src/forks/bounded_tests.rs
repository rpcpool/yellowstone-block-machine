//! Bounded exhaustive check of [`Forks`]: the same model as `kani_proofs.rs`, enumerated in
//! plain Rust. It prints how many operation sequences break each property, and the shortest one.
//! Run it with `cargo test --release -p yellowstone-block-machine bounded -- --ignored --nocapture`.

use super::*;

#[derive(Clone, Copy, Debug)]
enum Op {
    Reparent(u8, u8),
    Root(u8),
    Fork(u8),
    Truncate,
}

const PROPERTIES: [&str; 4] = [
    "reverse edge points to a parent that does not list the child",
    "truncated root reported as rooted again",
    "forked slot is not a node",
    "sibling of the rooted chain is neither rooted nor forked",
];

/// Slots `0..4`, and a parent is always a lower slot than its child.
fn all_ops() -> Vec<Op> {
    let mut ops = vec![Op::Truncate];
    for slot in 0..4u8 {
        ops.push(Op::Root(slot));
        ops.push(Op::Fork(slot));
        ops.extend((0..slot).map(|parent| Op::Reparent(slot, parent)));
    }
    ops
}

/// Applies `seq` and returns which properties broke, or `None` if `seq` breaks the caller
/// contract: fork only a non-rooted node (AGENTS.md invariant 8), never name a truncated root.
fn check(seq: &[Op], capacity: usize) -> Option<[bool; 4]> {
    let mut forks = Forks::<u8>::with_max_capacity(capacity);
    let mut forked = FxHashSet::default();
    let mut truncated = BTreeSet::new();
    let mut broken = [false; 4];
    for op in seq {
        let named = match *op {
            Op::Reparent(slot, parent) => vec![slot, parent],
            Op::Root(slot) | Op::Fork(slot) => vec![slot],
            Op::Truncate => vec![],
        };
        if named.iter().any(|slot| truncated.contains(slot)) {
            return None;
        }
        let mut rooted = FxHashSet::default();
        match *op {
            Op::Reparent(slot, parent) => {
                forks.reparent_with_rooted_trace(slot, parent, &mut forked, &mut rooted);
            }
            Op::Root(slot) => {
                forks.make_slot_rooted_with_rooted_trace(slot, &mut forked, &mut rooted)
            }
            Op::Fork(slot) => {
                if !forks.contains(&slot) || forks.is_rooted_slot(&slot) {
                    return None;
                }
                forks.mark_slot_as_forked(slot, &mut forked);
            }
            Op::Truncate => {
                let before = forks.rooted_slots.clone();
                forks.truncate_excess_rooted_slots(&mut FxHashSet::default());
                Extend::extend(
                    &mut truncated,
                    before.difference(&forks.rooted_slots).copied(),
                );
            }
        }
        broken[0] |= forks
            .reverse_parent_children_map
            .iter()
            .any(|(child, parent)| {
                !forks
                    .parent_children_map
                    .get(parent)
                    .is_some_and(|children| children.contains(child))
            });
        broken[1] |= rooted.iter().any(|slot| truncated.contains(slot));
        broken[2] |= forks
            .forked_slots
            .iter()
            .any(|slot| !forks.parent_children_map.contains_key(slot));
        broken[3] |= forks.parent_children_map.iter().any(|(parent, children)| {
            forks.is_rooted_slot(parent)
                && children.iter().any(|c| forks.is_rooted_slot(c))
                && children
                    .iter()
                    .any(|c| !forks.is_rooted_slot(c) && !forks.forked_slots.contains(c))
        });
    }
    Some(broken)
}

#[test]
#[ignore = "reports counterexamples; run with --ignored --nocapture"]
fn bounded_all_sequences_up_to_five_ops() {
    let ops = all_ops();
    let mut counts = [0u64; 4];
    let mut shortest: [Option<(usize, Vec<Op>)>; 4] = Default::default();
    let mut checked = 0u64;
    for steps in 1..=5u32 {
        for capacity in 1..=2usize {
            for code in 0..ops.len().pow(steps) {
                let seq: Vec<Op> = (0..steps)
                    .map(|i| ops[(code / ops.len().pow(i)) % ops.len()])
                    .collect();
                let Some(broken) = check(&seq, capacity) else {
                    continue;
                };
                checked += 1;
                for (i, hit) in broken.into_iter().enumerate() {
                    if hit {
                        counts[i] += 1;
                        shortest[i].get_or_insert_with(|| (capacity, seq.clone()));
                    }
                }
            }
        }
    }
    println!("sequences checked: {checked}");
    for i in 0..4 {
        println!(
            "{}: {} sequences, shortest {:?}",
            PROPERTIES[i], counts[i], shortest[i]
        );
    }
}
