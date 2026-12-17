//! Pure computation of the wanted LFS object set.
//!
//! Input is every LFS pointer found at the mirrored revision tips; output is
//! the deduplicated set of objects that are missing locally, plus what the
//! filter skipped and what is already in the blob store. No I/O, no async, so
//! the whole sync decision is unit-testable.

use std::collections::BTreeMap;

use meltingface_store::{LfsPointer, Oid};

use crate::filter::MirrorFilter;

/// One object to download, with every repo path that references it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WantedObject {
    /// sha256 of the content.
    pub oid: Oid,
    /// Declared content size in bytes.
    pub size: u64,
    /// Repo-relative paths whose pointers reference this oid, sorted.
    pub paths: Vec<String>,
}

/// Result of [`plan_sync`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SyncPlan {
    /// Objects to download, sorted by oid.
    pub wanted: Vec<WantedObject>,
    /// Paths rejected by the filter, sorted.
    pub skipped_by_filter: Vec<String>,
    /// Objects already present in the blob store, sorted by oid.
    pub already_have: Vec<Oid>,
    /// Sum of `wanted` sizes, the number the disk-space guard needs.
    pub total_bytes: u64,
}

impl SyncPlan {
    /// Number of objects to download.
    pub fn wanted_count(&self) -> usize {
        self.wanted.len()
    }

    /// Whether there is nothing to download.
    pub fn is_empty(&self) -> bool {
        self.wanted.is_empty()
    }

    /// Oids to download, in sorted order.
    pub fn wanted_oids(&self) -> Vec<Oid> {
        self.wanted
            .iter()
            .map(|object| object.oid.clone())
            .collect()
    }

    /// Total bytes already present (objects that were skipped because the blob
    /// store has them).
    pub fn already_have_count(&self) -> usize {
        self.already_have.len()
    }
}

/// Decide what to download.
///
/// `pointers_at_tip` is `(repo-relative path, parsed pointer)` for every LFS
/// pointer reachable from the revisions being mirrored. Pointers with the same
/// oid are merged (content addressing: one download serves every path).
/// `have` answers "is this oid already in the blob store?".
pub fn plan_sync(
    pointers_at_tip: Vec<(String, LfsPointer)>,
    filter: &MirrorFilter,
    have: impl Fn(&Oid) -> bool,
) -> SyncPlan {
    // BTreeMap keeps the output deterministic without extra sorting work for
    // oids; paths are sorted per object below.
    let mut merged: BTreeMap<Oid, (u64, Vec<String>)> = BTreeMap::new();
    let mut skipped_by_filter = Vec::new();

    for (path, pointer) in pointers_at_tip {
        if !filter.accepts(&path) {
            skipped_by_filter.push(path);
            continue;
        }
        let entry = merged
            .entry(pointer.oid().clone())
            .or_insert_with(|| (pointer.size(), Vec::new()));
        entry.1.push(path);
    }

    let mut wanted = Vec::new();
    let mut already_have = Vec::new();
    let mut total_bytes = 0u64;

    for (oid, (size, mut paths)) in merged {
        paths.sort();
        paths.dedup();
        if have(&oid) {
            already_have.push(oid);
        } else {
            total_bytes = total_bytes.saturating_add(size);
            wanted.push(WantedObject { oid, size, paths });
        }
    }

    skipped_by_filter.sort();

    SyncPlan {
        wanted,
        skipped_by_filter,
        already_have,
        total_bytes,
    }
}

#[cfg(test)]
mod tests {
    use meltingface_store::LfsPointer;

    use super::*;
    use crate::filter::MirrorFilter;

    fn oid(byte: u8) -> Oid {
        Oid::from_bytes(&[byte; 32]).expect("oid")
    }

    fn pointer(byte: u8, size: u64) -> LfsPointer {
        LfsPointer::new(oid(byte), size)
    }

    fn filter(include: &[&str], exclude: &[&str]) -> MirrorFilter {
        let include: Vec<String> = include.iter().map(|p| (*p).to_owned()).collect();
        let exclude: Vec<String> = exclude.iter().map(|p| (*p).to_owned()).collect();
        MirrorFilter::new(&include, &exclude).expect("filter")
    }

    #[test]
    fn dedupes_by_oid_and_collects_paths() {
        let pointers = vec![
            ("a/model.safetensors".to_owned(), pointer(1, 100)),
            ("b/model.safetensors".to_owned(), pointer(1, 100)),
            ("weights.bin".to_owned(), pointer(2, 250)),
        ];
        let plan = plan_sync(pointers, &filter(&[], &[]), |_| false);
        assert_eq!(plan.wanted_count(), 2);
        assert_eq!(plan.total_bytes, 350);
        assert_eq!(plan.wanted[0].oid, oid(1));
        assert_eq!(
            plan.wanted[0].paths,
            vec![
                "a/model.safetensors".to_owned(),
                "b/model.safetensors".to_owned()
            ]
        );
        assert_eq!(plan.wanted[1].size, 250);
    }

    #[test]
    fn filter_removes_paths_before_dedup() {
        let pointers = vec![
            ("keep.safetensors".to_owned(), pointer(1, 100)),
            ("drop.bin".to_owned(), pointer(2, 50)),
            ("nested/drop2.bin".to_owned(), pointer(3, 25)),
        ];
        let plan = plan_sync(pointers, &filter(&["*.safetensors"], &[]), |_| false);
        assert_eq!(plan.wanted_oids(), vec![oid(1)]);
        assert_eq!(
            plan.skipped_by_filter,
            vec!["drop.bin".to_owned(), "nested/drop2.bin".to_owned()]
        );
        assert_eq!(plan.total_bytes, 100);
    }

    #[test]
    fn exclude_wins_and_shrinks_the_wanted_set() {
        let pointers = vec![
            ("model.safetensors".to_owned(), pointer(1, 100)),
            ("model.fp16.safetensors".to_owned(), pointer(2, 50)),
        ];
        let plan = plan_sync(
            pointers,
            &filter(&["*.safetensors"], &["*.fp16.safetensors"]),
            |_| false,
        );
        assert_eq!(plan.wanted_oids(), vec![oid(1)]);
        assert_eq!(
            plan.skipped_by_filter,
            vec!["model.fp16.safetensors".to_owned()]
        );
    }

    #[test]
    fn already_present_objects_are_reported_not_downloaded() {
        let pointers = vec![
            ("a.bin".to_owned(), pointer(1, 100)),
            ("b.bin".to_owned(), pointer(2, 200)),
        ];
        let plan = plan_sync(pointers, &filter(&[], &[]), |candidate| {
            *candidate == oid(2)
        });
        assert_eq!(plan.wanted_oids(), vec![oid(1)]);
        assert_eq!(plan.already_have, vec![oid(2)]);
        assert_eq!(plan.already_have_count(), 1);
        assert_eq!(plan.total_bytes, 100);
        assert!(!plan.is_empty());
    }

    #[test]
    fn empty_input_plans_nothing() {
        let plan = plan_sync(Vec::new(), &filter(&[], &[]), |_| false);
        assert!(plan.is_empty());
        assert_eq!(plan.total_bytes, 0);
        assert!(plan.skipped_by_filter.is_empty());
        assert!(plan.already_have.is_empty());
    }

    #[test]
    fn plan_is_deterministic() {
        let pointers = vec![
            ("z.bin".to_owned(), pointer(3, 3)),
            ("y.bin".to_owned(), pointer(2, 2)),
            ("x.bin".to_owned(), pointer(1, 1)),
            ("y2.bin".to_owned(), pointer(2, 2)),
        ];
        let plan = plan_sync(pointers, &filter(&[], &[]), |_| false);
        assert_eq!(plan.wanted_oids(), vec![oid(1), oid(2), oid(3)]);
        assert_eq!(
            plan.wanted[1].paths,
            vec!["y.bin".to_owned(), "y2.bin".to_owned()]
        );
        assert_eq!(plan.total_bytes, 6);
    }
}
