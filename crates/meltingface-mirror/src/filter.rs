//! Include/exclude filtering for mirrored files.
//!
//! Filters only decide **which LFS objects get downloaded**. Small files,
//! `.gitattributes`, and the model card are ordinary git blobs and are always
//! part of the mirrored commit, so excluding `*.json` does not remove
//! `config.json` from the tree — it only stops the mirror from fetching LFS
//! content that matches. That asymmetry is intentional: a commit whose tree
//! differs from upstream would change commit SHAs.

use globset::{GlobBuilder, GlobSet, GlobSetBuilder};

use crate::error::{MirrorError, MirrorResult};

/// Include/exclude patterns over repo-relative paths.
///
/// Semantics (`huggingface_hub`-like):
///
/// * An empty include list means "everything".
/// * `exclude` always wins over `include`.
/// * Patterns are matched against the repo-relative path with `/` separators.
/// * `*` also crosses `/`, so `--include '*.safetensors'` matches files in
///   subdirectories. Use `[!/]`-style bracket expressions for stricter
///   matching.
#[derive(Debug, Clone)]
pub struct MirrorFilter {
    include: Option<GlobSet>,
    exclude: GlobSet,
    include_patterns: Vec<String>,
    exclude_patterns: Vec<String>,
}

impl MirrorFilter {
    /// Build a filter from pattern lists.
    pub fn new(include: &[String], exclude: &[String]) -> MirrorResult<Self> {
        let include_set = if include.is_empty() {
            None
        } else {
            Some(build_set(include)?)
        };
        Ok(Self {
            include: include_set,
            exclude: build_set(exclude)?,
            include_patterns: include.to_vec(),
            exclude_patterns: exclude.to_vec(),
        })
    }

    /// A filter that accepts everything.
    pub fn all() -> Self {
        Self {
            include: None,
            exclude: GlobSetBuilder::new().build().expect("empty glob set"),
            include_patterns: Vec::new(),
            exclude_patterns: Vec::new(),
        }
    }

    /// Whether `path` (repo-relative, `/`-separated) should be mirrored.
    pub fn accepts(&self, path: &str) -> bool {
        let path = normalize(path);
        if self.exclude.is_match(&path) {
            return false;
        }
        match &self.include {
            None => true,
            Some(set) => set.is_match(&path),
        }
    }

    /// A glob that matches this exact normalized repo-relative path.
    pub fn literal_path(path: &str) -> String {
        globset::escape(&normalize(path))
    }

    /// Configured include patterns.
    pub fn include_patterns(&self) -> &[String] {
        &self.include_patterns
    }

    /// Configured exclude patterns.
    pub fn exclude_patterns(&self) -> &[String] {
        &self.exclude_patterns
    }

    /// Whether an include list was configured.
    pub fn has_includes(&self) -> bool {
        self.include.is_some()
    }

    /// Whether the filter is a no-op.
    pub fn is_unfiltered(&self) -> bool {
        self.include.is_none() && self.exclude_patterns.is_empty()
    }
}

impl Default for MirrorFilter {
    fn default() -> Self {
        Self::all()
    }
}

/// Normalize a repo-relative path the way globs expect it.
fn normalize(path: &str) -> String {
    path.trim_start_matches("./").replace('\\', "/")
}

fn build_set(patterns: &[String]) -> MirrorResult<GlobSet> {
    let mut builder = GlobSetBuilder::new();
    for pattern in patterns {
        // `literal_separator(false)`: `*` matches `/`, matching how
        // `huggingface_hub`'s `allow_patterns` behaves on full paths.
        let glob = GlobBuilder::new(pattern)
            .literal_separator(false)
            .build()
            .map_err(|err| MirrorError::Config(format!("invalid glob {pattern:?}: {err}")))?;
        builder.add(glob);
    }
    builder
        .build()
        .map_err(|err| MirrorError::Config(format!("invalid glob set: {err}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn filter(include: &[&str], exclude: &[&str]) -> MirrorFilter {
        let include: Vec<String> = include.iter().map(|p| (*p).to_owned()).collect();
        let exclude: Vec<String> = exclude.iter().map(|p| (*p).to_owned()).collect();
        MirrorFilter::new(&include, &exclude).expect("filter")
    }

    #[test]
    fn empty_include_accepts_everything() {
        let filter = filter(&[], &[]);
        assert!(filter.is_unfiltered());
        assert!(filter.accepts("model.safetensors"));
        assert!(filter.accepts("sub/dir/file.bin"));
        assert!(filter.accepts(".gitattributes"));
    }

    #[test]
    fn include_limits_to_matching_paths() {
        let filter = filter(&["*.safetensors", "*.json"], &[]);
        assert!(filter.has_includes());
        assert!(!filter.is_unfiltered());
        assert!(filter.accepts("model.safetensors"));
        assert!(filter.accepts("nested/shard-1.safetensors"));
        assert!(filter.accepts("config.json"));
        assert!(!filter.accepts("model.bin"));
        assert!(!filter.accepts("tokenizer/vocab.txt"));
    }

    #[test]
    fn exclude_wins_over_include() {
        let filter = filter(&["*.safetensors"], &["*.fp16.safetensors"]);
        assert!(filter.accepts("model.safetensors"));
        assert!(!filter.accepts("model.fp16.safetensors"));
        assert!(!filter.accepts("model.bin"), "not included either way");
    }

    #[test]
    fn exclude_without_include_applies_to_everything() {
        let filter = filter(&[], &["consolidated*"]);
        assert!(!filter.accepts("consolidated.00.pth"));
        assert!(filter.accepts("tokenizer.json"));
    }

    #[test]
    fn paths_are_normalized() {
        let filter = filter(&["data/*.parquet"], &[]);
        assert!(filter.accepts("./data/train.parquet"));
        assert!(filter.accepts("data\\train.parquet"));
    }

    #[test]
    fn invalid_globs_are_rejected() {
        let bad = vec!["[".to_owned()];
        let error = MirrorFilter::new(&bad, &[]).expect_err("invalid glob");
        assert!(matches!(error, MirrorError::Config(_)), "{error:?}");
    }

    #[test]
    fn exact_exclusion_does_not_expand_glob_metacharacters() {
        let literal = MirrorFilter::literal_path("weights/a[1]*?.bin");
        let filter = filter(&["*.bin"], &[&literal]);
        assert!(!filter.accepts("weights/a[1]*?.bin"));
        assert!(filter.accepts("weights/a1more.bin"));
    }

    #[test]
    fn patterns_are_reported() {
        let filter = filter(&["*.bin"], &["*.tmp"]);
        assert_eq!(filter.include_patterns(), vec!["*.bin".to_owned()]);
        assert_eq!(filter.exclude_patterns(), vec!["*.tmp".to_owned()]);
        assert!(!MirrorFilter::default().has_includes());
    }
}
