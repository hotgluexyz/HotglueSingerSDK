"""Tests for HTML cleaning and Cloudflare detection helpers."""

import io

import requests
from urllib3.response import HTTPResponse

from hotglue_singer_sdk.helpers._html import (
    clean_response_text,
    cloudflare_error_message,
    extract_text_from_html,
    is_cloudflare_response_text,
    looks_like_html,
    sanitize_html_response,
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


def test_looks_like_html_detects_markup():
    assert looks_like_html("<html><body>hi</body></html>")
    assert looks_like_html("<!DOCTYPE html><p>boom</p>")


def test_looks_like_html_rejects_plain_text_and_json():
    assert not looks_like_html("Internal Server Error")
    assert not looks_like_html('{"error": "nope"}')
    assert not looks_like_html('{"error":"Invalid <div> tag", "code":42}')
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


def test_cloudflare_error_message_is_clean():
    message = cloudflare_error_message(_make_response(body=CLOUDFLARE_HTML))
    assert message is not None
    assert message.startswith("Cloudflare error (HTTP 403):")
    assert "Sorry, you have been blocked" in message
    assert "<html" not in message
    assert "cf-error-details" not in message


def test_cloudflare_error_message_returns_none_for_other_bodies():
    assert cloudflare_error_message(_make_response(body='{"error":"nope"}')) is None


def test_sanitize_html_response_replaces_html_body():
    response = _make_response(body=CLOUDFLARE_HTML)
    response.headers["Content-Type"] = "text/html"
    sanitize_html_response(response)
    assert "<html" not in response.text
    assert "Sorry, you have been blocked" in response.text
    assert "cf-error-details" in response._hg_original_text
    assert cloudflare_error_message(response).startswith("Cloudflare error (HTTP 403):")


def test_sanitize_html_response_leaves_json_unchanged():
    body = '{"error":"<html>not a page</html>"}'
    response = _make_response(status_code=400, body=body, reason="Bad Request")
    response.headers["Content-Type"] = "application/json"
    sanitize_html_response(response)
    assert response.text == body


def test_sanitize_html_response_leaves_success_html_unchanged():
    body = '<html><body><a href="/next">Next</a></body></html>'
    response = _make_response(status_code=200, body=body, reason="OK")
    response.headers["Content-Type"] = "text/html"
    sanitize_html_response(response)
    assert response.text == body
    assert not hasattr(response, "_hg_original_text")


def test_sanitize_html_response_does_not_truncate_success_html():
    body = "<html><body>" + ("record " * 500) + "</body></html>"
    response = _make_response(status_code=200, body=body, reason="OK")
    response.headers["Content-Type"] = "text/html"
    sanitize_html_response(response)
    assert response.text == body
    assert "[truncated]" not in response.text


def test_sanitize_html_response_leaves_streamed_body_unread():
    response = _make_response(status_code=200, body="id,name\n1,a\n", reason="OK")
    response.headers["Content-Type"] = "text/csv"
    response._content = False
    sanitize_html_response(response)
    assert response._content is False


def test_plain_requests_session_sanitizes_html():
    def fake_adapter_send(request, **kwargs):
        response = requests.Response()
        response.status_code = 403
        response.reason = "Forbidden"
        response._content = CLOUDFLARE_HTML.encode()
        response.headers["Content-Type"] = "text/html"
        response.url = request.url
        response.request = request
        return response

    session = requests.Session()
    session.get_adapter("https://").send = fake_adapter_send
    response = session.get(
        "https://example.my.salesforce.com/services/data/v61.0/sobjects"
    )
    assert "<html" not in response.text
    assert "<!DOCTYPE html>" not in response.text
    assert "Sorry, you have been blocked" in response.text


def test_plain_requests_session_leaves_success_html_unchanged():
    body = '<html><body><a href="/next">Next</a></body></html>'

    def fake_adapter_send(request, **kwargs):
        response = requests.Response()
        response.status_code = 200
        response.reason = "OK"
        response._content = body.encode()
        response.headers["Content-Type"] = "text/html"
        response.url = request.url
        response.request = request
        return response

    session = requests.Session()
    session.get_adapter("https://").send = fake_adapter_send
    response = session.get("https://example.com/page")
    assert response.text == body


def test_plain_requests_session_does_not_consume_stream():
    payload = b"id,name\n1,a\n"

    def fake_adapter_send(request, **kwargs):
        response = requests.Response()
        response.status_code = 200
        response.reason = "OK"
        response.raw = HTTPResponse(
            body=io.BytesIO(payload),
            preload_content=False,
        )
        response._content = False
        response.headers["Content-Type"] = "text/csv"
        response.url = request.url
        response.request = request
        return response

    session = requests.Session()
    session.get_adapter("https://").send = fake_adapter_send
    response = session.get("https://example.com/export.csv", stream=True)
    assert response._content is False
    assert response.raw.read() == payload
