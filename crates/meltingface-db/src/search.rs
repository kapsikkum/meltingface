//! Full-text search helpers.
//!
//! User input never reaches FTS5 as syntax: it is split into alphanumeric
//! terms, each wrapped as a quoted prefix query. A query like
//! `foo" OR * NEAR(` therefore becomes `"foo"* "OR"* "NEAR"*` and cannot
//! escape the expression.

/// Maximum number of terms kept from one query string.
pub const MAX_TERMS: usize = 16;

/// Maximum length of a single term in characters.
pub const MAX_TERM_LEN: usize = 64;

/// Split free text into searchable alphanumeric terms.
///
/// `bert-base-uncased` yields `["bert", "base", "uncased"]`, so users are not
/// forced to reproduce hyphenation.
pub fn fts_terms(input: &str) -> Vec<String> {
    let mut terms = Vec::new();
    let mut current = String::new();
    for ch in input.chars() {
        if ch.is_alphanumeric() {
            if current.chars().count() < MAX_TERM_LEN {
                current.push(ch);
            }
        } else if !current.is_empty() {
            terms.push(std::mem::take(&mut current));
            if terms.len() >= MAX_TERMS {
                return terms;
            }
        }
    }
    if !current.is_empty() && terms.len() < MAX_TERMS {
        terms.push(current);
    }
    terms
}

/// Build an FTS5 `MATCH` expression from untrusted user input.
///
/// Returns `None` when the input has no usable terms. Terms are ANDed together
/// (FTS5's implicit operator) and matched as prefixes.
pub fn escape_fts_query(input: &str) -> Option<String> {
    let terms = fts_terms(input);
    if terms.is_empty() {
        return None;
    }
    let quoted: Vec<String> = terms
        .iter()
        // Terms are already restricted to alphanumeric characters; quoting keeps
        // that true even if the tokenizer rules change.
        .map(|term| format!("\"{term}\"*"))
        .collect();
    Some(quoted.join(" "))
}

/// `true` when the query string has anything searchable in it.
pub fn has_search_terms(input: &str) -> bool {
    !fts_terms(input).is_empty()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splits_on_punctuation() {
        assert_eq!(
            fts_terms("bert-base-uncased"),
            vec!["bert", "base", "uncased"]
        );
        assert_eq!(fts_terms("  spaced   out "), vec!["spaced", "out"]);
        assert!(fts_terms("   ... -- ").is_empty());
    }

    #[test]
    fn builds_prefix_query() {
        assert_eq!(
            escape_fts_query("llama 3").as_deref(),
            Some("\"llama\"* \"3\"*")
        );
        assert_eq!(escape_fts_query(""), None);
        assert_eq!(escape_fts_query("***"), None);
    }

    #[test]
    fn strips_fts_syntax() {
        // Every special character is a separator, never syntax.
        let query = escape_fts_query("foo\" OR * NEAR(bar) -baz").expect("terms");
        assert_eq!(query, "\"foo\"* \"OR\"* \"NEAR\"* \"bar\"* \"baz\"*");
        assert!(!query.contains('('));
        assert!(!query.contains("NEAR("));
    }

    #[test]
    fn caps_term_count_and_length() {
        let long = "a".repeat(200);
        let terms = fts_terms(&long);
        assert_eq!(terms.len(), 1);
        assert_eq!(terms[0].chars().count(), MAX_TERM_LEN);

        let many = (0..100)
            .map(|i| format!("t{i}"))
            .collect::<Vec<_>>()
            .join(" ");
        assert_eq!(fts_terms(&many).len(), MAX_TERMS);
    }
}
