"""Helpers for turning noisy HTML error bodies into readable log text."""

from __future__ import annotations

import re
from html.parser import HTMLParser

DEFAULT_MAX_LENGTH = 2000

_HTML_SIGNATURE = re.compile(
    r"<\s*(!doctype\s+html|html|head|body)\b",
    re.IGNORECASE,
)
_SKIP_TAGS = frozenset({"script", "style", "noscript"})
_CLOUDFLARE_MARKERS = (
    "cf-error-details",
    "attention required! | cloudflare",
    "cloudflare ray id",
    "checking your browser before accessing",
    "ddos protection by cloudflare",
)


class _HTMLTextExtractor(HTMLParser):
    """Collect visible text nodes from an HTML document."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self._chunks: list[str] = []
        self._skip_depth = 0

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag in _SKIP_TAGS:
            self._skip_depth += 1

    def handle_endtag(self, tag: str) -> None:
        if tag in _SKIP_TAGS and self._skip_depth:
            self._skip_depth -= 1

    def handle_data(self, data: str) -> None:
        if self._skip_depth:
            return
        text = data.strip()
        if text:
            self._chunks.append(text)

    def get_text(self) -> str:
        return "- ".join(self._chunks)


def looks_like_html(text: str | None) -> bool:
    """Return True when ``text`` appears to be an HTML document."""
    if not text:
        return False
    stripped = text.lstrip()
    if not stripped or stripped[0] in "{[":
        return False
    return bool(_HTML_SIGNATURE.search(stripped))


def extract_text_from_html(content: str) -> str:
    """Return visible text from HTML, matching the existing tap helper output.

    Args:
        content: Raw HTML body.

    Returns:
        Visible text joined with ``"- "``.
    """
    parser = _HTMLTextExtractor()
    try:
        parser.feed(content or "")
        parser.close()
    except Exception:
        return re.sub(r"<[^>]+>", " ", content or "")
    return parser.get_text()


def clean_response_text(text: str | None, max_length: int = DEFAULT_MAX_LENGTH) -> str:
    """Return log-friendly response text.

    HTML bodies are reduced to visible text. Other bodies are returned unchanged
    so existing JSON and plain-text error handling stays the same.

    Args:
        text: Response body text.
        max_length: Maximum length for cleaned HTML. Values <= 0 disable truncation.

    Returns:
        Cleaned text suitable for logs and exception messages.
    """
    if not text:
        return ""
    if not looks_like_html(text):
        return text

    cleaned = extract_text_from_html(text)
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    if max_length and max_length > 0 and len(cleaned) > max_length:
        cleaned = cleaned[:max_length].rstrip() + "... [truncated]"
    return cleaned


def is_cloudflare_response_text(text: str | None) -> bool:
    """Return True when ``text`` looks like a Cloudflare block or challenge page."""
    if not text or not looks_like_html(text):
        return False
    lowered = text.lower()
    if any(marker in lowered for marker in _CLOUDFLARE_MARKERS):
        return True
    return "just a moment..." in lowered and (
        "cloudflare" in lowered or "/cdn-cgi/" in lowered
    )


def cloudflare_error_message(response) -> str | None:
    """Return a clean Cloudflare error message, or None if this is not Cloudflare.

    Args:
        response: A response-like object with ``text`` and ``status_code``.

    Returns:
        A short error message, or None when the body is not a Cloudflare page.
    """
    try:
        body = response.text or ""
    except Exception:
        return None
    if not is_cloudflare_response_text(body):
        return None

    status_code = getattr(response, "status_code", "")
    cleaned = clean_response_text(body)
    prefix = f"Cloudflare error (HTTP {status_code})"
    if cleaned:
        return f"{prefix}: {cleaned}"
    return prefix


def readable_response_text(response) -> str:
    """Return log-friendly text from an HTTP error response.

    Taps and targets can call this when they put ``response.text`` into logs
    or exception messages. Cloudflare pages become a short message, other HTML
    pages are reduced to visible text, and JSON or plain text is left unchanged.

    Args:
        response: A response-like object with a ``text`` attribute.

    Returns:
        Cleaned text suitable for logs and exception messages.
    """
    cloudflare_message = cloudflare_error_message(response)
    if cloudflare_message:
        return cloudflare_message
    try:
        return clean_response_text(response.text)
    except Exception:
        return ""
