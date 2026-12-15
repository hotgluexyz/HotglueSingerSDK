"""Tests for proxy request context CLI and capability metadata."""

import json

from click.testing import CliRunner

from hotglue_singer_sdk import typing as th
from hotglue_singer_sdk.tap_base import Tap


class UnconfiguredTap(Tap):
    """Tap that cannot be constructed without credentials."""

    name = "tap-unconfigured"
    dynamic_catalog = True
    config_jsonschema = th.PropertiesList().to_dict()

    def __init__(self, **kwargs):
        raise AssertionError("Request context must not construct a tap")

    def discover_streams(self):
        raise AssertionError("Request context must not run discovery")


class ProxyTap(UnconfiguredTap):
    """Tap that opts in to proxy request context."""

    @staticmethod
    def get_request_context():
        return {
            "base_url": "{config.instance_url}",
            "headers": {"Authorization": "Bearer {auth.access_token}"},
        }


def test_request_context_uses_tap_template_without_config():
    runner = CliRunner()
    about = runner.invoke(ProxyTap.cli, ["--about", "--format", "json"])
    assert about.exit_code == 0, about.output
    assert "request-context" in json.loads(about.stdout)["capabilities"]

    result = runner.invoke(ProxyTap.cli, ["--request-context"])
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == {
        "context_version": "1",
        "base_url": "{config.instance_url}",
        "headers": {"Authorization": "Bearer {auth.access_token}"},
    }


def test_request_context_requires_tap_opt_in():
    runner = CliRunner()
    about = runner.invoke(UnconfiguredTap.cli, ["--about", "--format", "json"])
    assert about.exit_code == 0, about.output
    assert "request-context" not in json.loads(about.stdout)["capabilities"]

    result = runner.invoke(UnconfiguredTap.cli, ["--request-context"])
    assert result.exit_code == 1
    assert not result.stdout
    assert "does not support --request-context" in result.stderr
