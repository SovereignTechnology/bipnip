//! Per-response edits of the two UI pages (`basic.html`, `pro.html`), which are this project's own
//! build output, never user content:
//! - every `<script` and `<style` tag gets the response's nonce (the page sets
//!   `window.RobosatsSettings` inline and styles its no-script notice inline; at run time the UI
//!   reads the nonce off its script tag and gives it to the styles it adds);
//! - the Django-era `onion-location` meta tag, whose value is an unrendered `{{ ONION_LOCATION }}`
//!   template variable outside Django, is removed.

/// Returns `page` with `nonce` on every `<script` and `<style` tag and without the onion-location
/// meta tag.
pub fn prepare_page(page: &str, nonce: &str) -> String {
    without_onion_location(page)
        .replace("<script", &format!("<script nonce=\"{nonce}\""))
        .replace("<style", &format!("<style nonce=\"{nonce}\""))
}

/// Returns `page` without its onion-location meta tag. Only the tag goes, quoted or not: the
/// production build puts the whole page on one line and drops the quotes it can.
fn without_onion_location(page: &str) -> String {
    let mut out = String::with_capacity(page.len());
    let mut rest = page;
    while let Some(start) = rest.find("<meta") {
        let Some(len) = rest[start..].find('>') else {
            break;
        };
        let (before, from_tag) = rest.split_at(start);
        let (tag, after) = from_tag.split_at(len + 1);
        out.push_str(before);
        if !tag.contains("onion-location") {
            out.push_str(tag);
        }
        rest = after;
    }
    out.push_str(rest);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn adds_nonce_and_drops_onion_location() {
        let page = "<html><head>\n  <meta http-equiv=\"onion-location\" content=\"{{ ONION_LOCATION }}\" />\n<script>window.RobosatsSettings='selfhosted-basic'</script>\n<script defer src=\"/static/frontend/main.js\"></script>\n<style>.noscript{display:none}</style>\n</head></html>\n";
        let out = prepare_page(page, "N0NCE");
        assert!(!out.contains("onion-location"));
        assert!(!out.contains("{{"));
        assert_eq!(out.matches("<script nonce=\"N0NCE\"").count(), 2);
        assert!(!out.contains("<script>"));
        assert_eq!(out.matches("<style nonce=\"N0NCE\"").count(), 1);
        assert!(!out.contains("<style>"));
    }

    #[test]
    fn cuts_only_the_onion_location_tag_from_the_production_page() {
        // The head as `npm run build:bipnip` writes it: one line, no quotes where HTML allows it.
        let page = "<!doctype html><head><meta http-equiv=onion-location content=\"{{ ONION_LOCATION }}\"><link rel=\"shortcut icon\" href=/static/assets/images/favicon-96x96.png><meta charset=UTF-8></head><body></body>";
        let without = "<!doctype html><head><link rel=\"shortcut icon\" href=/static/assets/images/favicon-96x96.png><meta charset=UTF-8></head><body></body>";
        assert_eq!(prepare_page(page, "N0NCE"), without);
        let quoted = page.replace("=onion-location", "=\"onion-location\"");
        assert_eq!(prepare_page(&quoted, "N0NCE"), without);
    }
}
