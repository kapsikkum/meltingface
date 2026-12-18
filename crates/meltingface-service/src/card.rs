//! Model card frontmatter (`README.md` YAML) → database card metadata.
//!
//! Hugging Face stores the raw YAML frontmatter object as `cardData` and lifts
//! three keys out of it: `tags`, `pipeline_tag` and `library_name`. Everything
//! else stays in the raw object.

use meltingface_db::CardMeta;

/// Largest README we are willing to read while indexing a card.
pub const MAX_README_BYTES: usize = 4 * 1024 * 1024;

const FRONTMATTER_FENCE: &str = "---";

/// Parse `README.md` content into [`CardMeta`].
///
/// A README without a well-formed YAML frontmatter block yields empty metadata;
/// callers use that to clear stale metadata.
pub fn parse_card(readme: &str) -> CardMeta {
    let Some(yaml) = frontmatter(readme) else {
        return CardMeta::default();
    };
    let Ok(value) = serde_norway::from_str::<serde_json::Value>(yaml) else {
        return CardMeta::default();
    };
    card_from_json(&value)
}

pub fn validate_card(readme: &str) -> bool {
    frontmatter(readme).is_none_or(|yaml| {
        serde_norway::from_str::<serde_json::Value>(yaml)
            .is_ok_and(|v| v.is_object() || v.is_null())
    })
}

fn frontmatter(readme: &str) -> Option<&str> {
    split_frontmatter(readme).map(|(yaml, _)| yaml)
}

/// Remove a leading fenced YAML block before displaying a README.
pub fn strip_frontmatter(readme: &str) -> &str {
    split_frontmatter(readme).map_or(readme, |(_, body)| body)
}

fn split_frontmatter(readme: &str) -> Option<(&str, &str)> {
    let rest = readme.strip_prefix(FRONTMATTER_FENCE)?;
    // The fence must occupy its own line.
    let rest = rest
        .strip_prefix("\r\n")
        .or_else(|| rest.strip_prefix('\n'))?;
    // Find a closing fence at the start of a line.
    let mut offset = 0usize;
    for line in rest.split_inclusive('\n') {
        let bare = line.trim_end_matches(['\r', '\n']);
        if bare == FRONTMATTER_FENCE {
            return Some((&rest[..offset], &rest[offset + line.len()..]));
        }
        offset += line.len();
    }
    None
}

fn card_from_json(value: &serde_json::Value) -> CardMeta {
    let object = value.as_object();
    let mut meta = CardMeta {
        card_data: Some(value.to_string()),
        ..CardMeta::default()
    };
    let Some(object) = object else {
        return meta;
    };

    meta.tags = object
        .get("tags")
        .and_then(|tags| tags.as_array())
        .map(|tags| {
            tags.iter()
                .filter_map(|tag| tag.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default();
    meta.pipeline_tag = object
        .get("pipeline_tag")
        .and_then(|tag| tag.as_str())
        .map(str::to_owned);
    meta.library_name = object
        .get("library_name")
        .and_then(|name| name.as_str())
        .map(str::to_owned);
    meta
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_fixture_card() {
        let readme = "---\nlicense: mit\ntags:\n  - test\n  - meltingface\npipeline_tag: text-classification\nlibrary_name: transformers\n---\n\n# Tiny Model\n";
        let meta = parse_card(readme);
        assert_eq!(meta.tags, vec!["test", "meltingface"]);
        assert_eq!(meta.pipeline_tag.as_deref(), Some("text-classification"));
        assert_eq!(meta.library_name.as_deref(), Some("transformers"));
        let card: serde_json::Value =
            serde_json::from_str(meta.card_data.as_deref().expect("card json")).expect("json");
        assert_eq!(card["license"], "mit");
        assert_eq!(card["tags"][1], "meltingface");
    }

    #[test]
    fn handles_crlf_and_no_frontmatter() {
        let meta = parse_card("---\r\nlicense: apache-2.0\r\n---\r\n# x\r\n");
        assert_eq!(
            meta.card_data
                .as_deref()
                .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
                .as_ref()
                .map(|value| value["license"].clone()),
            Some(serde_json::Value::String("apache-2.0".into()))
        );
        assert!(parse_card("# no card\n").card_data.is_none());
        assert!(parse_card("---\nnot: [valid\n---\n").card_data.is_none());
    }

    #[test]
    fn tags_must_be_strings() {
        let meta = parse_card("---\ntags: [a, 2, true]\n---\n");
        assert_eq!(meta.tags, vec!["a"]);
    }
}
