//! Tests for the local S3-FIFO contract: protected entries, soft capacity,
//! and eventual reclamation. Protection models either a pin or dirty data.

use super::S3Fifo;
use std::cell::Cell;
use std::collections::HashSet;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Value {
    payload: usize,
    protected: bool,
}

fn value(payload: usize, protected: bool) -> Value {
    Value { payload, protected }
}

fn can_evict(value: &Value) -> bool {
    !value.protected
}

fn assert_consistent(cache: &S3Fifo<usize, Value>) {
    let mut queued = HashSet::new();
    for key in cache.small.iter().chain(&cache.main) {
        assert!(queued.insert(*key), "resident key {key} is queued twice");
        assert!(cache.items.contains_key(key), "queued key {key} is missing");
    }
    assert_eq!(
        queued.len(),
        cache.len(),
        "resident entry is missing its queue"
    );
    for (key, entry) in &cache.items {
        assert!(
            !cache.ghost_set.contains(key),
            "resident key {key} is a ghost"
        );
        assert!(entry.freq <= 3, "frequency counter exceeded its cap");
    }
    assert!(cache.ghost_set.len() <= cache.capacity);
    for key in &cache.ghost_set {
        assert!(
            cache.ghost_queue.contains(key),
            "ghost key {key} has no queue entry"
        );
    }
}

#[test]
fn insertion_overflows_instead_of_removing_protected_entries() {
    let mut cache = S3Fifo::new(2);
    for key in 0..6 {
        cache.put_with(key, value(key, true), can_evict);
        assert_eq!(cache.len(), key + 1);
        for resident in 0..=key {
            assert_eq!(cache.get(&resident), Some(&value(resident, true)));
        }
        assert_consistent(&cache);
    }
    assert_eq!(
        cache.capacity, 2,
        "overflow must not raise the target capacity"
    );
}

#[test]
fn newly_inserted_entry_is_admitted_even_if_it_is_the_only_evictable_entry() {
    let mut cache = S3Fifo::new(1);
    cache.put_with(0, value(0, true), can_evict);
    cache.put_with(1, value(1, false), can_evict);
    assert_eq!(cache.len(), 2);
    assert_eq!(cache.get(&1), Some(&value(1, false)));

    cache.trim_with(can_evict);
    assert_eq!(cache.len(), 1);
    assert!(cache.contains(&0));
    assert!(!cache.contains(&1));
    assert_consistent(&cache);
}

#[test]
fn trimming_all_protected_entries_in_both_queues_terminates() {
    let mut cache = S3Fifo::new(10);
    for key in 0..10 {
        cache.put_with(key, value(key, false), can_evict);
        cache.get(&key);
    }
    cache.put_with(10, value(10, false), can_evict);
    assert!(!cache.small.is_empty());
    assert!(!cache.main.is_empty());
    for entry in cache.items.values_mut() {
        entry.value.protected = true;
    }
    cache.put_with(11, value(11, true), can_evict);
    let before: HashSet<_> = cache.items.keys().copied().collect();

    // Fail promptly if a regression turns a protected queue into an infinite scan.
    let calls = Cell::new(0);
    cache.trim_with(|entry| {
        calls.set(calls.get() + 1);
        assert!(calls.get() <= 1_000, "eviction scan did not terminate");
        can_evict(entry)
    });
    assert!(calls.get() > 0);
    assert_eq!(cache.items.keys().copied().collect::<HashSet<_>>(), before);
    assert_consistent(&cache);
}

#[test]
fn trim_reclaims_released_entries_but_can_remain_over_capacity() {
    let mut cache = S3Fifo::new(2);
    for key in 0..6 {
        cache.put_with(key, value(key, true), can_evict);
    }
    for key in 0..3 {
        cache.get_mut(&key).unwrap().protected = false;
    }
    cache.trim_with(can_evict);
    assert_eq!(cache.len(), 3);
    for key in 3..6 {
        assert!(cache.contains(&key));
    }

    cache.get_mut(&3).unwrap().protected = false;
    cache.trim_with(can_evict);
    assert_eq!(cache.len(), 2);
    assert!(!cache.contains(&3));
    assert!(cache.contains(&4));
    assert!(cache.contains(&5));
    assert_consistent(&cache);
}

#[test]
fn next_insertion_reclaims_multiple_released_entries_and_keeps_the_new_one() {
    let mut cache = S3Fifo::new(2);
    for key in 0..6 {
        cache.put_with(key, value(key, true), can_evict);
    }
    for key in 0..5 {
        cache.get_mut(&key).unwrap().protected = false;
    }

    cache.put_with(6, value(6, false), can_evict);
    assert_eq!(cache.len(), 2);
    assert!(cache.contains(&5));
    assert!(cache.contains(&6));
    assert_consistent(&cache);
}

#[test]
fn protection_predicate_does_not_prohibit_replacing_the_same_key() {
    // PageCacheManager preserves page identity itself. The generic cache's
    // predicate controls eviction only; put_with still replaces existing values.
    let mut cache = S3Fifo::new(1);
    cache.put_with(0, value(10, true), can_evict);
    cache.put_with(0, value(20, true), can_evict);
    assert_eq!(cache.get(&0), Some(&value(20, true)));
    assert_eq!(cache.len(), 1);
    assert_consistent(&cache);
}

#[test]
fn replacing_an_existing_entry_also_trims_overflow() {
    let mut cache = S3Fifo::new(2);
    for key in 0..6 {
        cache.put_with(key, value(key, true), can_evict);
    }
    for key in 0..5 {
        cache.get_mut(&key).unwrap().protected = false;
    }

    cache.put_with(5, value(50, true), can_evict);
    assert_eq!(cache.len(), 2);
    assert_eq!(cache.get(&5), Some(&value(50, true)));
    assert_consistent(&cache);
}

#[test]
fn trimming_at_or_below_capacity_leaves_entries_alone() {
    let mut cache = S3Fifo::new(2);
    for count in 0..=2 {
        cache.trim_with(|_| panic!("no eviction needed at or below capacity"));
        assert_eq!(cache.len(), count);
        assert_consistent(&cache);
        if count < 2 {
            cache.put_with(count, value(count, false), can_evict);
        }
    }
}

#[test]
fn unrestricted_put_can_reclaim_overflow_created_by_restricted_insertion() {
    let mut cache = S3Fifo::new(2);
    for key in 0..6 {
        cache.put_with(key, value(key, true), can_evict);
    }
    // Protection is supplied by the caller, not persisted inside S3Fifo.
    cache.put(6, value(6, false));
    assert_eq!(cache.len(), 2);
    assert!(cache.contains(&6));
    assert_consistent(&cache);
}

fn next_random(state: &mut u64) -> u64 {
    // Fixed seeds keep failures reproducible without an extra dependency.
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

#[test]
fn mixed_operations_preserve_protected_entries_and_reclaim_all_available_overflow() {
    // Include capacities either side of the 10% small-queue threshold.
    for capacity in [1, 2, 3, 9, 10, 11, 16, 32] {
        for seed in [1, 42, 0xdeadbeef, 0x123456789abcdef] {
            let mut state = seed;
            let mut cache: S3Fifo<usize, Value> = S3Fifo::new(capacity);
            for step in 0..1_000 {
                let key = (next_random(&mut state) % 64) as usize;
                let operation = next_random(&mut state) % 5;
                let protected = next_random(&mut state) % 2 == 0;
                let protected_before: Vec<_> = cache
                    .items
                    .iter()
                    .filter(|(_, entry)| entry.value.protected)
                    .map(|(key, entry)| (*key, entry.value))
                    .collect();
                let old_len = cache.len();
                let existing = cache.contains(&key);
                let calls = Cell::new(0);
                let bounded_predicate = |entry: &Value| {
                    calls.set(calls.get() + 1);
                    assert!(
                        calls.get() <= 100_000,
                        "scan did not terminate: capacity={capacity}, seed={seed}, step={step}"
                    );
                    can_evict(entry)
                };

                match operation {
                    0 | 1 => {
                        cache.put_with(key, value(step, protected), bounded_predicate);
                        let expected_len = if existing {
                            let protected_after = protected_before.len()
                                - usize::from(protected_before.iter().any(|(k, _)| *k == key))
                                + usize::from(protected);
                            old_len.min(capacity.max(protected_after))
                        } else {
                            assert!(cache.contains(&key), "new entry must be admitted");
                            old_len.min((capacity - 1).max(protected_before.len())) + 1
                        };
                        assert_eq!(
                            cache.len(),
                            expected_len,
                            "insert: capacity={capacity}, seed={seed}, step={step}"
                        );
                        if let Some(entry) = cache.items.get(&key) {
                            assert_eq!(entry.value, value(step, protected));
                        }
                    }
                    2 => {
                        let expected = cache.items.get(&key).map(|entry| entry.value);
                        assert_eq!(cache.get(&key).copied(), expected);
                        assert_eq!(cache.len(), old_len);
                    }
                    3 => {
                        if let Some(entry) = cache.get_mut(&key) {
                            entry.protected = protected;
                        }
                        assert_eq!(cache.len(), old_len);
                    }
                    _ => {
                        cache.trim_with(bounded_predicate);
                        assert_eq!(
                            cache.len(),
                            old_len.min(capacity.max(protected_before.len())),
                            "trim: capacity={capacity}, seed={seed}, step={step}"
                        );
                    }
                }

                for (resident, old_value) in protected_before {
                    if resident == key && matches!(operation, 0 | 1 | 3) {
                        continue; // Explicit replacement or protection change.
                    }
                    assert_eq!(
                        cache.items.get(&resident).map(|entry| entry.value),
                        Some(old_value),
                        "protected entry changed: capacity={capacity}, seed={seed}, step={step}"
                    );
                }
                assert_eq!(cache.capacity, capacity);
                assert_consistent(&cache);
            }
        }
    }
}
