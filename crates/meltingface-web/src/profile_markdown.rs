//! Safe Markdown rendering for profile READMEs.
//!
//! Raw HTML is dropped before rendering and the surviving Markdown output is
//! passed through the same `ammonia` sanitizer policy as repository cards.

use pulldown_cmark::{html, Event, Options, Parser};

pub(crate) fn render_profile_readme(text: &str) -> String {
    if text.trim().is_empty() {
        return String::new();
    }
    let mut rendered = String::new();
    let options = Options::ENABLE_TABLES | Options::ENABLE_STRIKETHROUGH;
    let parser = Parser::new_ext(text, options)
        .filter(|event| !matches!(event, Event::Html(_) | Event::InlineHtml(_)));
    html::push_html(&mut rendered, parser);
    ammonia::Builder::default()
        .url_schemes(["http", "https", "mailto"].into_iter().collect())
        .clean(&rendered)
        .to_string()
}

#[cfg(test)]
mod tests {
    #[test]
    fn renders_safe_markdown_and_strips_raw_html() {
        let html = super::render_profile_readme(
            "# Hello\n\n**bold** [guide](https://example.com)\n\n\
             [bad](javascript:alert(1))\n\n\
             <script>steal()</script><img src=x onerror=steal()>\n\n\
             <div hx-get='/admin'>ok</div>",
        );
        assert!(html.contains("<h1>Hello</h1>"), "{html}");
        assert!(html.contains("<strong>bold</strong>"), "{html}");
        assert!(html.contains("https://example.com"), "{html}");
        for banned in [
            "<script",
            "<img",
            "steal()",
            "onerror",
            "javascript:",
            "hx-get",
            "<div",
        ] {
            assert!(!html.to_lowercase().contains(banned), "{banned}: {html}");
        }
    }

    #[test]
    fn empty_profile_readme_renders_nothing() {
        assert!(super::render_profile_readme("  \n\t ").is_empty());
    }
}
