//! The dashboard's files (RF-008), built into the binary. They hold no data:
//! the page asks for the API token and calls the API with it.

/// One dashboard file.
pub(crate) struct Asset {
    pub(crate) content_type: &'static str,
    pub(crate) body: &'static str,
}

const HTML: &str = "text/html; charset=utf-8";
const JS: &str = "text/javascript; charset=utf-8";
const CSS: &str = "text/css; charset=utf-8";

/// Headers sent with every dashboard file: only the page's own files may
/// load, nothing may frame it, and nothing is cached.
pub(crate) const SECURITY_HEADERS: [(&str, &str); 5] = [
    (
        "Content-Security-Policy",
        "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; \
         img-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'",
    ),
    ("X-Content-Type-Options", "nosniff"),
    ("X-Frame-Options", "DENY"),
    ("Referrer-Policy", "no-referrer"),
    ("Cache-Control", "no-store"),
];

/// The dashboard file served at `path`, if any.
pub(crate) fn asset(path: &str) -> Option<Asset> {
    let (content_type, body) = match path {
        "/ui" | "/ui/" => (HTML, include_str!("../ui/index.html")),
        "/ui/app.mjs" => (JS, include_str!("../ui/app.mjs")),
        "/ui/logic.mjs" => (JS, include_str!("../ui/logic.mjs")),
        "/ui/app.css" => (CSS, include_str!("../ui/app.css")),
        _ => return None,
    };
    Some(Asset { content_type, body })
}
