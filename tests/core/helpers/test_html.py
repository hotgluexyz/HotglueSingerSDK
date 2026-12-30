"""Tests for HTML cleaning and Cloudflare detection helpers."""

import requests

from hotglue_singer_sdk.helpers._html import (
    clean_response_text,
    cloudflare_error_message,
    extract_text_from_html,
    readable_response_text,
    is_cloudflare_response_text,
    looks_like_html,
)


CLOUDFLARE_HTML = """
<!DOCTYPE html>
<html>
  <head>
    <title>Attention Required! | Cloudflare</title>
    <style>body { color: red; }</style>
    <script>window._cf_chl_opt = {}</script>
  </head>
  <body>
    <div id="cf-error-details">
      <h1>Sorry, you have been blocked</h1>
      <p>You are unable to access example.com</p>
      <p>Cloudflare Ray ID: 954478784caffceb</p>
    </div>
  </body>
</html>
"""

CHALLENGE_HTML = """
<!DOCTYPE html>
<html lang="en-US">
  <head><title>Just a moment...</title></head>
  <body>
    <p>Checking your browser before accessing the site.</p>
    <script src="/cdn-cgi/challenge-platform/h/b/orchestrate/chl_page/v1"></script>
  </body>
</html>
"""


def _make_response(status_code=403, body="", reason="Forbidden"):
    response = requests.Response()
    response.status_code = status_code
    response.reason = reason
    response._content = body.encode()
    response.url = "https://example.com/dummy"
    return response


def test_looks_like_html_detects_html_documents():
    assert looks_like_html("<html><body>hi</body></html>")
    assert looks_like_html("<!DOCTYPE html><html><body>boom</body></html>")


def test_looks_like_html_rejects_plain_text_json_and_fragments():
    assert not looks_like_html("Internal Server Error")
    assert not looks_like_html('{"error": "nope"}')
    assert not looks_like_html('{"error":"Invalid <div> tag", "code":42}')
    assert not looks_like_html("<div>fragment</div>")
    assert not looks_like_html("")
    assert not looks_like_html(None)


def test_extract_text_from_html_skips_script_and_style():
    text = extract_text_from_html(CLOUDFLARE_HTML)
    assert "Attention Required! | Cloudflare" in text
    assert "Sorry, you have been blocked" in text
    assert "window._cf_chl_opt" not in text
    assert "color: red" not in text
    assert "<div" not in text


def test_clean_response_text_leaves_non_html_unchanged():
    body = '{"error":"invalid_grant"}'
    assert clean_response_text(body) == body
    html_in_json = '{"error":"Invalid <div> tag", "code":42}'
    assert clean_response_text(html_in_json) == html_in_json


def test_clean_response_text_truncates_long_html():
    html = "<html><body>" + ("blocked " * 500) + "</body></html>"
    cleaned = clean_response_text(html, max_length=40)
    assert cleaned.endswith("... [truncated]")
    assert len(cleaned) < 80


def test_detects_cloudflare_block_and_challenge_pages():
    assert is_cloudflare_response_text(CLOUDFLARE_HTML)
    assert is_cloudflare_response_text(CHALLENGE_HTML)
    assert not is_cloudflare_response_text("<html><body>Bad Request</body></html>")
    assert not is_cloudflare_response_text('{"error":"forbidden"}')
    assert not is_cloudflare_response_text('{"notes":"Cloudflare Ray ID: 123"}')
    assert not is_cloudflare_response_text('[{"id":1,"message":"Cloudflare Ray ID"}]')


def test_cloudflare_error_message_is_clean():
    message = cloudflare_error_message(_make_response(body=CLOUDFLARE_HTML))
    assert message is not None
    assert message.startswith("Cloudflare error (HTTP 403):")
    assert "Sorry, you have been blocked" in message
    assert "<html" not in message
    assert "cf-error-details" not in message


def test_cloudflare_error_message_returns_none_for_other_bodies():
    assert cloudflare_error_message(_make_response(body='{"error":"nope"}')) is None


def test_readable_response_text_cleans_html_and_cloudflare():
    html_message = readable_response_text(
        _make_response(status_code=500, body="<html><body>Gateway failed</body></html>")
    )
    assert html_message == "Gateway failed"
    assert "<html" not in html_message

    cloudflare_message = readable_response_text(_make_response(body=CLOUDFLARE_HTML))
    assert cloudflare_message.startswith("Cloudflare error (HTTP 403):")
    assert "Sorry, you have been blocked" in cloudflare_message
    assert "<html" not in cloudflare_message


def test_readable_response_text_leaves_json_unchanged():
    body = '{"message":"Invalid <div> tag"}'
    assert readable_response_text(_make_response(status_code=400, body=body)) == body
