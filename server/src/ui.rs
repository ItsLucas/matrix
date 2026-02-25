use axum::response::Html;

/// Serve the built-in management WebUI.
pub async fn index() -> Html<&'static str> {
    Html(include_str!("ui/index.html"))
}
