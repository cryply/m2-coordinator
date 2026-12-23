//! The public progress page: one static file, no external resources. It reads only
//! the public `/status` of the same origin.

pub const PAGE: &str = include_str!("monitor.html");

/// Nothing may be loaded from elsewhere, and the page may talk only to its own origin.
pub const CONTENT_SECURITY_POLICY: &str = "default-src 'none'; style-src 'unsafe-inline'; \
    script-src 'unsafe-inline'; connect-src 'self'; base-uri 'none'; form-action 'none'; \
    frame-ancestors 'none'";

#[cfg(test)]
mod tests {
    use super::PAGE;

    #[test]
    fn page_is_self_contained_and_reads_only_public_status() {
        for foreign in [
            "http:", "https:", "src=", "href=", "<link", "<img", "<iframe", "@import", "url(",
        ] {
            assert!(!PAGE.contains(foreign), "page contains {foreign}");
        }
        assert_eq!(PAGE.matches("fetch(").count(), 1);
        assert!(PAGE.contains(r#"fetch("/status""#));
        for secret in [
            "/mcp",
            "Authorization",
            "Bearer",
            "token",
            "nickname",
            "runner",
        ] {
            assert!(!PAGE.contains(secret), "page mentions {secret}");
        }
        assert!(PAGE.is_ascii());
    }
}
