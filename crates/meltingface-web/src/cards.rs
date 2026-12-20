use std::borrow::Cow;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};

use meltingface_service::card::strip_frontmatter;
use percent_encoding::percent_decode_str;
use pulldown_cmark::{html, Event, Options, Parser, Tag, TagEnd};
use unicode_normalization::{char::is_combining_mark, UnicodeNormalization};

use crate::routes::{file_url, segment};

const HEADING_PREFIX: &str = "readme-";
const HEADINGS: [&str; 6] = ["h1", "h2", "h3", "h4", "h5", "h6"];

/// Render a model or dataset card, hiding its Hub metadata.
pub(crate) fn render_card(text: &str, page_base: &str, resolve_base: &str, rev: &str) -> String {
    let repo =
        (!rev.is_empty() && local_base(page_base) && local_base(resolve_base)).then(|| RepoLinks {
            page_base: page_base.into(),
            resolve_base: resolve_base.into(),
            rev: rev.into(),
        });
    render_markdown(strip_frontmatter(text), repo)
}

pub(crate) struct RepoLinks {
    page_base: String,
    resolve_base: String,
    rev: String,
}

/// Render untrusted Markdown for a trusted prose container. Use `None` for a
/// profile README: without a real repository and revision, bare file paths
/// have no target and are dropped. Explicit site paths, external links and
/// in-document anchors still work. Only mount one README per page.
pub(crate) fn render_markdown(text: &str, repo: Option<RepoLinks>) -> String {
    let html = markdown_with_heading_candidates(text);

    // Collect surviving headings with the same HTML parser that sanitizes the
    // output. This handles raw HTML IDs and links that precede their headings.
    let candidates = Arc::new(Mutex::new(Vec::new()));
    let collected = candidates.clone();
    cleaner()
        .attribute_filter(move |tag, attr, value| {
            if heading_attribute(tag, attr) && !value.is_empty() {
                collected.lock().unwrap().push(value.to_owned());
            }
            Some(Cow::Borrowed(value))
        })
        .clean(&html);
    let (ids, fragments) = heading_ids(&candidates.lock().unwrap());
    let ids = Mutex::new(ids);

    cleaner()
        .attribute_filter(move |tag, attr, value| {
            if heading_attribute(tag, attr) {
                let id = ids.lock().unwrap().get_mut(value)?.pop_front()?;
                return Some(Cow::Owned(format!("{HEADING_PREFIX}{id}")));
            }
            match (tag, attr) {
                ("a", "href") => markdown_url(value, LinkKind::Anchor, repo.as_ref(), &fragments),
                ("img", "src") => markdown_url(value, LinkKind::Image, repo.as_ref(), &fragments),
                (_, "cite") => markdown_url(value, LinkKind::Citation, repo.as_ref(), &fragments),
                _ => Some(Cow::Borrowed(value)),
            }
        })
        .clean(&html)
        .to_string()
}

fn cleaner() -> ammonia::Builder<'static> {
    let mut cleaner = ammonia::Builder::default();
    for tag in HEADINGS {
        cleaner.add_tag_attributes(tag, ["id"]);
    }
    cleaner.url_schemes(["http", "https", "mailto"].into_iter().collect());
    cleaner
}

fn heading_attribute(tag: &str, attr: &str) -> bool {
    attr == "id" && HEADINGS.contains(&tag)
}

fn markdown_with_heading_candidates(text: &str) -> String {
    let mut events = Vec::new();
    let mut parser = Parser::new_ext(text, Options::ENABLE_TABLES | Options::ENABLE_STRIKETHROUGH);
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
                events.push(Event::Start(Tag::Heading {
                    level,
                    id: Some(slugify(&plain).into()),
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
    html
}

type HeadingIds = HashMap<String, VecDeque<String>>;
type Fragments = HashMap<String, String>;

fn heading_ids(candidates: &[String]) -> (HeadingIds, Fragments) {
    let bases: Vec<_> = candidates.iter().map(|id| anchor_base(id)).collect();
    let reserved: HashSet<_> = bases.iter().map(String::as_str).collect();
    let mut ids = HeadingIds::new();
    let mut fragments = Fragments::new();
    let mut next_suffix = HashMap::new();
    for (original, base) in candidates.iter().zip(&bases) {
        let assigned = ids.entry(original.clone()).or_default();
        let id = if assigned.is_empty() {
            base.clone()
        } else {
            let next = next_suffix.entry(base).or_insert(1);
            loop {
                let id = format!("{base}-{next}");
                *next += 1;
                if !reserved.contains(id.as_str()) {
                    break id;
                }
            }
        };
        fragments
            .entry(original.clone())
            .or_insert_with(|| id.clone());
        assigned.push_back(id);
    }
    for id in ids.values().flatten() {
        fragments.entry(id.clone()).or_insert_with(|| id.clone());
    }
    (ids, fragments)
}

fn anchor_base(value: &str) -> String {
    // Keep Unicode and punctuation in explicit HTML IDs. Never put literal
    // percent signs in an ID, where a browser could match a different target
    // before it percent-decodes the fragment. Use an escaped `~XX` instead.
    use std::fmt::Write;
    let mut id = String::with_capacity(value.len());
    for ch in value.chars() {
        if ch.is_ascii_control() || matches!(ch, ' ' | '%' | '~') {
            write!(id, "~{:02X}", u32::from(ch)).unwrap();
        } else {
            id.push(ch);
        }
    }
    id
}

#[derive(Clone, Copy)]
enum LinkKind {
    Anchor,
    Image,
    Citation,
}

fn local_base(value: &str) -> bool {
    value
        .strip_prefix('/')
        .is_some_and(|path| !path.split('/').any(|part| matches!(part, "" | "." | "..")))
        && !value.contains(['\\', '?', '#'])
        && !value.chars().any(|ch| ch <= ' ')
}

fn markdown_url<'a>(
    url: &'a str,
    kind: LinkKind,
    repo: Option<&RepoLinks>,
    fragments: &Fragments,
) -> Option<Cow<'a, str>> {
    let url = url.trim_matches(|ch| ch <= ' ');
    if url.is_empty() || url.chars().any(|ch| ch.is_ascii_control()) {
        return None;
    }
    if let Some(fragment) = url.strip_prefix('#') {
        if !matches!(kind, LinkKind::Anchor) {
            return None;
        }
        if fragment.is_empty() {
            return Some(Cow::Borrowed(url));
        }
        let fragment = percent_decode_str(fragment).decode_utf8().ok()?;
        let id = fragments
            .get(fragment.as_ref())
            .or_else(|| fragments.get(&fragment.nfc().collect::<String>()))
            .or_else(|| {
                fragment
                    .strip_prefix(HEADING_PREFIX)
                    .and_then(|id| fragments.get(id))
            })?;
        return Some(Cow::Owned(format!("#{HEADING_PREFIX}{}", segment(id))));
    }

    let end = url.find(['#', '?']).unwrap_or(url.len());
    let path = &url[..end];
    if path.starts_with("//") || path.contains('\\') {
        return None;
    }
    if path.starts_with('/') {
        return Some(Cow::Borrowed(url));
    }
    if let Some((scheme, _)) = path.split('/').next()?.split_once(':') {
        // Ammonia validates the original URL. Restrict pass-through further:
        // only explicit HTTP(S) authorities and mailto links on anchors.
        let web = scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https");
        let mail = scheme.eq_ignore_ascii_case("mailto") && matches!(kind, LinkKind::Anchor);
        return (mail || (web && path[scheme.len()..].starts_with("://")))
            .then_some(Cow::Borrowed(url));
    }
    if path.is_empty() {
        return matches!(kind, LinkKind::Anchor).then_some(Cow::Borrowed(url));
    }
    let repo = repo?;
    let (base, action) = match kind {
        LinkKind::Anchor | LinkKind::Citation => (&repo.page_base, "blob"),
        LinkKind::Image => (&repo.resolve_base, "resolve"),
    };
    let path = percent_decode_str(path.trim_start_matches("./"))
        .decode_utf8()
        .ok()?;
    if path.split('/').any(|s| matches!(s, "" | "." | ".."))
        || path.contains('\\')
        || path.chars().any(|ch| ch.is_ascii_control())
    {
        return None;
    }
    Some(Cow::Owned(format!(
        "{}{}",
        file_url(base, action, &repo.rev, &path),
        &url[end..]
    )))
}

fn slugify(text: &str) -> String {
    let mut slug = String::new();
    for ch in text.chars().flat_map(char::to_lowercase).nfc() {
        if ch.is_alphanumeric() || is_combining_mark(ch) || ch == '_' || ch == '-' {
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
                      ## Setup Run-1\n\n## Setup & Run\n\n\
                      [overview](#overview)\n\n\
                      [natural suffix](#setup-run-1)\n\n\
                      [second setup](#setup-run-2)\n\n\
                      [top](#overview)\n";
        let html = render(source);
        assert_eq!(html, render(source));
        for expected in [
            "<h1 id=\"readme-overview\">Overview</h1>",
            "<h2 id=\"readme-setup-run\">Setup &amp; Run</h2>",
            "<h2 id=\"readme-setup-run-1\">Setup Run-1</h2>",
            "<h2 id=\"readme-setup-run-2\">Setup &amp; Run</h2>",
            "<h2 id=\"readme-setup-run-3\">Setup &amp; Run</h2>",
            "href=\"#readme-overview\"",
            "href=\"#readme-setup-run-1\"",
            "href=\"#readme-setup-run-2\"",
        ] {
            assert!(html.contains(expected), "missing {expected}: {html}");
        }
        assert!(!html.contains("href=\"#overview\""), "{html}");
    }

    #[test]
    fn links_to_unicode_and_embedded_html_headings() {
        let html = render(
            "[Unicode](#café-日本) [Encoded](#caf%C3%A9-%E6%97%A5%E6%9C%AC) \
             [Decomposed](#cafe%CC%81-日本) [Hindi](#हिन्दी)\n\n\
             [Raw](#Mixed%20Case%25) [Colon and hash](#Thing%3A%23) [Shell](#main)\n\n\
             # Café 日本\n\n## हिन्दी\n\n<h2 id='Mixed Case%'>Raw</h2>\n\n\
             <h2 id='Thing:#'>More</h2>\n\n<h3 id='Thing:#'>Repeated</h3>\n\n\
             <h2 id='readme-café-日本'>Already namespaced input</h2>\n\n\
             <div id='main'>Not a heading</div>\n\n<a name='main'>Not a heading</a>",
        );
        for expected in [
            "id=\"readme-café-日本\"",
            "id=\"readme-हिन्दी\"",
            "href=\"#readme-%E0%A4%B9%E0%A4%BF%E0%A4%A8%E0%A5%8D%E0%A4%A6%E0%A5%80\"",
            "id=\"readme-Mixed~20Case~25\"",
            "id=\"readme-Thing:#\"",
            "id=\"readme-Thing:#-1\"",
            "id=\"readme-readme-café-日本\"",
            "href=\"#readme-Mixed~20Case~25\"",
            "href=\"#readme-Thing%3A%23\"",
        ] {
            assert!(html.contains(expected), "missing {expected}: {html}");
        }
        assert_eq!(
            html.matches("href=\"#readme-caf%C3%A9-%E6%97%A5%E6%9C%AC\"")
                .count(),
            3,
            "{html}"
        );
        assert!(!html.contains("\"main\""), "{html}");
        assert!(!html.contains("href=\"#readme-main\""), "{html}");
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

    #[test]
    fn bounds_raw_html_urls_and_attributes() {
        let html = render(
            r#"<div class="site-head" style="display:none" data-hx-get="/admin" popover>
            <a href="  /safe/example  ">site</a>
            <a href="mailto:reader@example.test">mail</a>
            <img src="https://example.test/photo.png" srcset="https://deny.test/a 2x" />
            <img src="mailto:deny@example.test" />
            <img src="?deny" />
            <a href=" /&#9;/deny.test/path">network A</a>
            <a href="&#9;//deny.test/path">network B</a>
            <a href="/\deny.test/path">network C</a>
            <a href="\\deny.test/path">network D</a>
            <q cite="//deny.test/source">quote</q>
            <a href="doc/%2e%2e/deny">repo traversal</a>
            <a href="data:text/html,deny">data</a>
            <form action="/logout"><button>form</button></form>
            </div>"#,
        );
        for expected in [
            "href=\"/safe/example\"",
            "href=\"mailto:reader@example.test\"",
            "src=\"https://example.test/photo.png\"",
        ] {
            assert!(html.contains(expected), "missing {expected}: {html}");
        }
        for banned in [
            "deny.test",
            "deny@example",
            "?deny",
            "data:text",
            "class=",
            "style=",
            "data-hx",
            "popover",
            "srcset",
            "<form",
            "<button",
        ] {
            assert!(!html.contains(banned), "unexpected {banned}: {html}");
        }
        assert!(!html.contains("%2e%2e"), "{html}");
        assert!(!html.contains("/doc/"), "{html}");
    }

    #[test]
    fn profile_markdown_does_not_invent_file_routes() {
        let source =
            "# About\n\n[anchor](#about) [repo](/users/example) [site](https://example.test)\n\n\
                      [file](notes.md) ![badge](badge.png)";
        let html = super::render_markdown(source, None);
        assert_eq!(html, super::render_card(source, "", "", ""));
        for invalid in ["/", "//example.test", "/example/", "/example/.."] {
            assert_eq!(html, super::render_card(source, invalid, invalid, "main"));
        }
        for expected in [
            "href=\"#readme-about\"",
            "href=\"/users/example\"",
            "href=\"https://example.test\"",
        ] {
            assert!(html.contains(expected), "missing {expected}: {html}");
        }
        for banned in ["notes.md", "badge.png", "href=\"/blob/", "src=\"/resolve/"] {
            assert!(!html.contains(banned), "unexpected {banned}: {html}");
        }
    }
}
