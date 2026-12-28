"""Tests for HTML and Cloudflare handling in REST error paths."""

import pytest
import requests

from hotglue_singer_sdk.exceptions import FatalAPIError, RetriableAPIError
from hotglue_singer_sdk.helpers._html import sanitize_html_response
from hotglue_singer_sdk.target_sdk.rest import Rest


CLOUDFLARE_HTML = """
<!DOCTYPE html>
<html>
  <head><title>Attention Required! | Cloudflare</title></head>
  <body>
    <div id="cf-error-details">Sorry, you have been blocked</div>
  </body>
</html>
"""

GENERIC_HTML = """
<!DOCTYPE html>
<html>
  <head><title>Bad Request</title><style>.x{color:red}</style></head>
  <body><h1>Bad Request</h1><p>Please try again later.</p></body>
</html>
"""


def _make_response(status_code, body, reason="Error"):
    response = requests.Response()
    response.status_code = status_code
    response.reason = reason
    response._content = body.encode()
    response.url = "https://example.com/dummy"
    return response


def test_tap_cloudflare_403_is_fatal_with_clean_message(rest_tap):
    stream = rest_tap.streams["some_stream"]
    response = _make_response(403, CLOUDFLARE_HTML, reason="Forbidden")
    with pytest.raises(FatalAPIError, match="Cloudflare error \\(HTTP 403\\)") as excinfo:
        stream.validate_response(response)
    assert "Sorry, you have been blocked" in str(excinfo.value)
    assert "<html" not in str(excinfo.value)


def test_tap_cloudflare_503_is_retriable(rest_tap):
    stream = rest_tap.streams["some_stream"]
    response = _make_response(503, CLOUDFLARE_HTML, reason="Service Unavailable")
    with pytest.raises(RetriableAPIError, match="Cloudflare error \\(HTTP 503\\)"):
        stream.validate_response(response)


def test_tap_html_error_appends_cleaned_text(rest_tap):
    stream = rest_tap.streams["some_stream"]
    response = _make_response(400, GENERIC_HTML, reason="Bad request")
    with pytest.raises(
        FatalAPIError, match="400 Client Error: Bad request for path: /dummy"
    ) as excinfo:
        stream.validate_response(response)
    message = str(excinfo.value)
    assert "Bad Request" in message
    assert "Please try again later." in message
    assert "<html" not in message
    assert "color:red" not in message


def test_tap_html_error_on_request_path_appends_cleaned_text(rest_tap, requests_mock):
    stream = rest_tap.streams["some_stream"]
    requests_mock.get(
        "https://example.com/dummy",
        status_code=400,
        text=GENERIC_HTML,
        headers={"Content-Type": "text/html"},
    )
    with pytest.raises(FatalAPIError) as excinfo:
        list(stream.request_records(None))
    message = str(excinfo.value)
    assert "Please try again later." in message
    assert "<html" not in message
    assert "color:red" not in message


def test_tap_json_success_with_cloudflare_text_is_not_retried(rest_tap, requests_mock):
    stream = rest_tap.streams["some_stream"]
    requests_mock.get(
        "https://example.com/dummy",
        status_code=200,
        json=[{"notes": "Cloudflare Ray ID: 123"}],
        headers={"Content-Type": "application/json"},
    )
    records = list(stream.request_records(None))
    assert records == [{"notes": "Cloudflare Ray ID: 123"}]


def test_tap_json_error_message_is_unchanged(rest_tap):
    stream = rest_tap.streams["some_stream"]
    response = _make_response(400, '{"error":"nope"}', reason="Bad request")
    with pytest.raises(
        FatalAPIError,
        match=r"^400 Client Error: Bad request for path: /dummy$",
    ):
        stream.validate_response(response)


def test_target_html_4xx_uses_cleaned_text():
    rest = Rest()
    response = _make_response(400, GENERIC_HTML, reason="Bad Request")
    with pytest.raises(FatalAPIError) as excinfo:
        rest.validate_response(response)
    message = str(excinfo.value)
    assert "Bad Request" in message
    assert "Please try again later." in message
    assert "<html" not in message


def test_target_sanitized_html_4xx_falls_back_when_cleaned_text_is_empty():
    rest = Rest()
    response = _make_response(
        400,
        "<html><head><style>body{color:red}</style><script>x()</script></head><body></body></html>",
        reason="Bad Request",
    )
    response.headers["Content-Type"] = "text/html"
    sanitize_html_response(response)
    assert response.text == ""
    with pytest.raises(FatalAPIError) as excinfo:
        rest.validate_response(response)
    assert str(excinfo.value)
    assert "400 Client Error: Bad Request for url: https://example.com/dummy" in str(
        excinfo.value
    )


def test_target_json_success_with_cloudflare_text_is_accepted():
    rest = Rest()
    response = _make_response(
        200,
        '{"notes":"Cloudflare Ray ID: 123"}',
        reason="OK",
    )
    rest.validate_response(response)


def test_target_json_4xx_keeps_raw_body():
    rest = Rest()
    body = '{"error":"invalid"}'
    response = _make_response(400, body, reason="Bad Request")
    with pytest.raises(FatalAPIError, match=r'^\{"error":"invalid"\}$'):
        rest.validate_response(response)


def test_target_json_4xx_with_html_tags_keeps_raw_body():
    rest = Rest()
    body = '{"error":"Invalid <div> tag", "code":42}'
    response = _make_response(400, body, reason="Bad Request")
    response.headers["Content-Type"] = "application/json"
    with pytest.raises(FatalAPIError) as excinfo:
        rest.validate_response(response)
    assert str(excinfo.value) == body


def test_target_cloudflare_403_is_fatal_with_clean_message():
    rest = Rest()
    response = _make_response(403, CLOUDFLARE_HTML, reason="Forbidden")
    with pytest.raises(FatalAPIError, match="Cloudflare error \\(HTTP 403\\)") as excinfo:
        rest.validate_response(response)
    assert "<html" not in str(excinfo.value)


def test_overridden_validate_response_sees_cleaned_html(rest_tap, requests_mock):
    """Taps that override validate_response still receive cleaned HTML bodies."""

    class OverrideStream(type(rest_tap.streams["some_stream"])):
        def validate_response(self, response: requests.Response) -> None:
            if response.status_code >= 400:
                raise FatalAPIError(f"Response: {response.text}")

    stream = OverrideStream(rest_tap, name="override_stream")
    requests_mock.get(
        "https://example.com/dummy",
        status_code=403,
        text=CLOUDFLARE_HTML,
        headers={"Content-Type": "text/html"},
    )

    with pytest.raises(FatalAPIError) as excinfo:
        list(stream.request_records(None))

    message = str(excinfo.value)
    assert "Sorry, you have been blocked" in message
    assert "<html" not in message
    assert "<!DOCTYPE html>" not in message
