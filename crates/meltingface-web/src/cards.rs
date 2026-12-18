use std::borrow::Cow;

use meltingface_api::util::percent_decode;
use meltingface_service::card::strip_frontmatter;
use pulldown_cmark::{html, Options, Parser};

use crate::routes::file_url;

/// The sole source of raw HTML for the README template. Strip the metadata
/// before parsing Markdown, then sanitize both Markdown and embedded HTML.
pub(crate) fn render_card(text: &str, page_base: &str, resolve_base: &str, rev: &str) -> String {
    let mut html = String::new();
    let options = Options::ENABLE_TABLES | Options::ENABLE_STRIKETHROUGH;
    html::push_html(&mut html, Parser::new_ext(strip_frontmatter(text), options));
    let (page_base, resolve_base, rev) = (
        page_base.to_owned(),
        resolve_base.to_owned(),
        rev.to_owned(),
    );
    ammonia::Builder::default()
        .url_schemes(["http", "https", "mailto"].into_iter().collect())
        .attribute_filter(move |tag, attr, value| {
            let (base, action) = match (tag, attr) {
                ("a", "href") => (&page_base, "blob"),
                ("img", "src") => (&resolve_base, "resolve"),
                _ => return Some(Cow::Borrowed(value)),
            };
            let end = value.find(['#', '?']).unwrap_or(value.len());
            let path = &value[..end];
            if path.is_empty() || path.starts_with('/') || path.contains(':') {
                return Some(Cow::Borrowed(value));
            }
            let path = percent_decode(path.trim_start_matches("./"));
            if path.split('/').any(|s| matches!(s, "" | "." | "..")) || path.contains('\\') {
                return None;
            }
            Some(Cow::Owned(format!(
                "{}{}",
                file_url(base, action, &rev, &path),
                &value[end..]
            )))
        })
        .clean(&html)
        .to_string()
}

#[cfg(test)]
mod tests {
    #[test]
    fn renders_and_sanitizes_readme() {
        let html = super::render_card(
            "---\r\nlicense: mit\r\n---\r\n# Hello\n\n[guide](./a%20b.md)\n\n\
             [bad](javascript:alert%281%29)\n\n\
             <script>steal()</script><style>body{display:none}</style>\n\n\
             <img src='picture.png' onerror='steal()'>\n\n\
             <div hx-get='/admin' hx-trigger='load' id='main'>ok</div>\n\n\
             <a href='JaVaScRiPt:alert(1)'>click</a><iframe src='//bad.test'></iframe>",
            "/org/model",
            "/org/model",
            "dev/demo",
        );
        assert!(html.contains("<h1>Hello</h1>"), "{html}");
        assert!(
            html.contains("/org/model/blob/dev%2Fdemo/a%20b.md"),
            "{html}"
        );
        assert!(
            html.contains("/org/model/resolve/dev%2Fdemo/picture.png"),
            "{html}"
        );
        for banned in [
            "license:",
            "<script",
            "<style",
            "steal()",
            "onerror",
            "javascript:",
            "hx-get",
            "<iframe",
        ] {
            assert!(!html.to_lowercase().contains(banned), "{banned}: {html}");
        }
    }
}
