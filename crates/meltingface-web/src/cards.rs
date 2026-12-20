use std::borrow::Cow;
use std::collections::HashMap;

use meltingface_api::util::percent_decode;
use meltingface_service::card::strip_frontmatter;
use pulldown_cmark::{html, Event, Options, Parser, Tag, TagEnd};

use crate::routes::file_url;

const HEADING_PREFIX: &str = "readme-";

/// The sole source of raw HTML for the README template. Strip the metadata
/// before parsing Markdown, then sanitize both Markdown and embedded HTML.
pub(crate) fn render_card(text: &str, page_base: &str, resolve_base: &str, rev: &str) -> String {
    let mut events = Vec::new();
    let mut heading_ids = HashMap::new();
    let mut parser = Parser::new_ext(
        strip_frontmatter(text),
        Options::ENABLE_TABLES | Options::ENABLE_STRIKETHROUGH,
    );
    while let Some(event) = parser.next() {
        match event {
            Event::Start(Tag::Heading { level, .. }) => {
                let mut inner = Vec::new();
                let mut plain = String::new();
                loop {
                    match parser.next() {
                        Some(Event::End(TagEnd::Heading(_))) | None => break,
                        Some(event) => {
                            match &event {
                                Event::Text(text) | Event::Code(text) => plain.push_str(text),
                                Event::SoftBreak | Event::HardBreak => plain.push(' '),
                                _ => {}
                            }
                            inner.push(event);
                        }
                    }
                }
                let id = heading_id(&plain, &mut heading_ids);
                events.push(Event::Start(Tag::Heading {
                    level,
                    id: Some(id.into()),
                    classes: Vec::new(),
                    attrs: Vec::new(),
                }));
                events.extend(inner);
                events.push(Event::End(TagEnd::Heading(level)));
            }
            event => events.push(event),
        }
    }
    let mut html = String::new();
    html::push_html(&mut html, events.into_iter());
    let (page_base, resolve_base, rev) = (
        page_base.to_owned(),
        resolve_base.to_owned(),
        rev.to_owned(),
    );
    let mut cleaner = ammonia::Builder::default();
    for tag in ["h1", "h2", "h3", "h4", "h5", "h6"] {
        cleaner.add_tag_attributes(tag, ["id"]);
    }
    cleaner
        .id_prefix(Some(HEADING_PREFIX))
        .url_schemes(["http", "https", "mailto"].into_iter().collect())
        .attribute_filter(move |tag, attr, value| {
            if tag == "a" && attr == "href" {
                if let Some(fragment) = value.strip_prefix('#') {
                    if !fragment.is_empty() {
                        return Some(Cow::Owned(format!("#{HEADING_PREFIX}{fragment}")));
                    }
                    return Some(Cow::Borrowed(value));
                }
            }
            let (base, action) = match (tag, attr) {
                ("a", "href") => (&page_base, "blob"),
                ("img", "src") => (&resolve_base, "resolve"),
                _ => return Some(Cow::Borrowed(value)),
            };
            let end = value.find(['#', '?']).unwrap_or(value.len());
            let path = &value[..end];
            if path.is_empty() {
                return Some(Cow::Borrowed(value));
            }
            if path.starts_with("//") || path.starts_with("/\\") {
                return None;
            }
            if path.starts_with('/') || path.contains(':') {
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

fn heading_id(text: &str, seen: &mut HashMap<String, usize>) -> String {
    let slug = slugify(text);
    let count = seen.entry(slug.clone()).or_insert(0);
    let suffix = if *count == 0 {
        String::new()
    } else {
        format!("-{count}")
    };
    *count += 1;
    format!("{HEADING_PREFIX}{slug}{suffix}")
}

fn slugify(text: &str) -> String {
    let mut slug = String::new();
    for ch in text.chars().flat_map(char::to_lowercase) {
        if ch.is_alphanumeric() || ch == '_' || ch == '-' {
            if ch == '-' && slug.is_empty() {
                continue;
            }
            slug.push(ch);
        } else if ch.is_whitespace() && !slug.is_empty() && !slug.ends_with('-') {
            slug.push('-');
        }
    }
    while slug.ends_with('-') {
        slug.pop();
    }
    if slug.is_empty() {
        "section".into()
    } else {
        slug
    }
}

#[cfg(test)]
mod tests {
    fn render(text: &str) -> String {
        super::render_card(text, "/org/model", "/org/model", "dev/demo")
    }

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
        assert!(
            html.contains("<h1 id=\"readme-hello\">Hello</h1>"),
            "{html}"
        );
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

    #[test]
    fn renders_tables_and_code_with_escaped_html() {
        let html = render(
            "| Name | Value |\n| --- | --- |\n| `a < b` | **ok** |\n\n\
             ```rust\nfn main() { println!(\"<script>alert(1)</script>\"); }\n```\n\n\
             <b onclick='steal()'>safe</b> and <img src=x onerror='steal()'>",
        );
        for expected in [
            "<table>",
            "<thead>",
            "<th>Name</th>",
            "<td><code>a &lt; b</code></td>",
            "<strong>ok</strong>",
            "<pre><code>",
            "&lt;script&gt;alert(1)&lt;/script&gt;",
            "<b>safe</b>",
        ] {
            assert!(html.contains(expected), "missing {expected}: {html}");
        }
        for banned in ["<script", "onclick", "onerror", "steal()"] {
            assert!(!html.to_lowercase().contains(banned), "{banned}: {html}");
        }
    }

    #[test]
    fn renders_stable_unique_heading_anchors_and_links() {
        let source = "# Overview\n\n## Setup & Run\n\n## Setup & Run\n\n\
                      [overview](#overview)\n\n\
                      [second setup](#setup-run-1)\n\n\
                      [top](#overview)\n";
        let html = render(source);
        assert_eq!(html, render(source));
        for expected in [
            "<h1 id=\"readme-overview\">Overview</h1>",
            "<h2 id=\"readme-setup-run\">Setup &amp; Run</h2>",
            "<h2 id=\"readme-setup-run-1\">Setup &amp; Run</h2>",
            "href=\"#readme-overview\"",
            "href=\"#readme-setup-run-1\"",
        ] {
            assert!(html.contains(expected), "missing {expected}: {html}");
        }
        assert!(!html.contains("href=\"#overview\""), "{html}");
    }

    #[test]
    fn resolves_safe_relative_links_and_drops_unsafe_ones() {
        let html = render(
            "## Usage\n\n\
             [guide](./docs/Guide.md?plain=1)\n\n\
             [parent](../secret.md)\n\n\
             [root](/org/model/issues)\n\n\
             [external](https://example.test/x)\n\n\
             [proto](//evil.test/x)\n\n\
             [bad](javascript:alert(1))\n\n\
             ![logo](./assets/logo%20v1.png)\n\n\
             [query](?tab=files)\n\n\
             [anchor](#usage)",
        );
        for expected in [
            "href=\"/org/model/blob/dev%2Fdemo/docs/Guide.md?plain=1\"",
            "href=\"/org/model/issues\"",
            "href=\"https://example.test/x\"",
            "src=\"/org/model/resolve/dev%2Fdemo/assets/logo%20v1.png\"",
            "href=\"?tab=files\"",
            "href=\"#readme-usage\"",
        ] {
            assert!(html.contains(expected), "missing {expected}: {html}");
        }
        for banned in ["secret.md", "evil.test", "javascript:", "alert(1)"] {
            assert!(!html.to_lowercase().contains(banned), "{banned}: {html}");
        }
    }
}
