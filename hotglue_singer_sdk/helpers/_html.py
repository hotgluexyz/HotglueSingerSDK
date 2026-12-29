"""Helpers for turning noisy HTML error bodies into readable log text."""

from __future__ import annotations

import re
from html.parser import HTMLParser

import requests

DEFAULT_MAX_LENGTH = 2000

_HTML_SIGNATURE = re.compile(
    r"<\s*(!doctype html|html|head|body|div|p|span|table|title|script|style)\b",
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
    """Return True when ``text`` appears to contain HTML markup."""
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
    if not text:
        return False
    stripped = text.lstrip()
    if not stripped or stripped[0] in "{[":
        return False
    if not looks_like_html(stripped):
        return False
    lowered = stripped.lower()
    if any(marker in lowered for marker in _CLOUDFLARE_MARKERS):
        return True
    return "just a moment..." in lowered and (
        "cloudflare" in lowered or "/cdn-cgi/" in lowered
    )


def _response_body_for_detection(response) -> str:
    original = getattr(response, "_hg_original_text", None)
    if original:
        return original
    try:
        return response.text or ""
    except Exception:
        return ""


def cloudflare_error_message(response) -> str | None:
    """Return a clean Cloudflare error message, or None if this is not Cloudflare.

    Args:
        response: A ``requests.Response``-like object.

    Returns:
        A short error message, or None when the body is not a Cloudflare page.
    """
    body = _response_body_for_detection(response)
    if not is_cloudflare_response_text(body):
        return None

    status_code = getattr(response, "status_code", "")
    cleaned = clean_response_text(body)
    prefix = f"Cloudflare error (HTTP {status_code})"
    if cleaned:
        return f"{prefix}: {cleaned}"
    return prefix


def sanitize_html_response(response: requests.Response) -> requests.Response:
    """Replace an HTML error body with cleaned text.

    Successful responses, streamed bodies, JSON, and plain text are left
    unchanged. The original HTML is kept on ``response._hg_original_text`` so
    Cloudflare detection still works after the body is cleaned. Taps and targets
    that read ``response.text`` in their own ``validate_response`` overrides then
    log the cleaned error body automatically.
    """
    if getattr(response, "_hg_original_text", None):
        return response

    # stream=True leaves the body unread; do not consume it here.
    if getattr(response, "_content", True) is False:
        return response

    status_code = getattr(response, "status_code", 0) or 0
    if status_code < 400:
        return response

    content_type = ""
    try:
        content_type = (response.headers.get("Content-Type") or "").lower()
    except Exception:
        content_type = ""
    if content_type and "html" not in content_type and "json" in content_type:
        return response

    try:
        body = response.text or ""
    except Exception:
        return response

    stripped = body.lstrip()
    if not stripped or stripped[0] in "{[":
        return response

    if "html" not in content_type and not looks_like_html(stripped):
        return response

    response._hg_original_text = body
    cleaned = clean_response_text(body)
    response._content = cleaned.encode("utf-8")
    response.encoding = "utf-8"
    return response


class HTMLSanitizingSession(requests.Session):
    """Requests session that cleans HTML error bodies before taps read them."""

    def send(self, request, **kwargs):  # type: ignore[no-untyped-def]
        """Send the request and clean HTML error bodies on the response."""
        response = super().send(request, **kwargs)
        return sanitize_html_response(response)


_ORIGINAL_SESSION_SEND = requests.Session.send
_SESSION_SEND_PATCHED = False


def install_html_response_sanitizer() -> None:
    """Clean HTML error bodies for every ``requests.Session``."""
    global _SESSION_SEND_PATCHED
    if _SESSION_SEND_PATCHED:
        return

    def send(self, request, **kwargs):  # type: ignore[no-untyped-def]
        response = _ORIGINAL_SESSION_SEND(self, request, **kwargs)
        return sanitize_html_response(response)

    requests.Session.send = send  # type: ignore[method-assign]
    _SESSION_SEND_PATCHED = True


install_html_response_sanitizer()
