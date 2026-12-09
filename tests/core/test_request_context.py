"""Test request context through the tap CLI."""

import json
import sys
from abc import abstractmethod
from functools import cached_property
from types import ModuleType

from click.testing import CliRunner
import pytest

from hotglue_singer_sdk import RESTStream, Tap
from hotglue_singer_sdk.authenticators import (
    APIKeyAuthenticator,
    BasicAuthenticator,
    BearerTokenAuthenticator,
    OAuthAuthenticator,
)


class TestOAuth(OAuthAuthenticator):
    """OAuth authenticator whose live auth must not be used for a template."""

    __test__ = False

    @property
    def auth_headers(self):
        """Fail instead of loading live auth during context export."""
        pytest.fail('request context must not load live OAuth headers')

    @property
    def request_context_token_header(self):
        """Use a vendor header in custom mode and Bearer otherwise."""
        if self.config.get('mode') == 'custom':
            return 'X-Access-Token', ''
        return super().request_context_token_header


class ContextStream(RESTStream):
    """Client with config-driven auth and a schema that must not be loaded."""

    url_base = 'https://api.example.test/v1/'
    http_headers = {'authorization': 'not-auth', 'User-Agent': 'sample'}

    @cached_property
    def schema(self):
        """Fail if exporting request context tries to load the schema."""
        pytest.fail('request context must not load the stream schema')

    @property
    def authenticator(self):
        """Return the authenticator selected by the test config."""
        mode = self.config.get('mode')
        if mode == 'basic':
            return BasicAuthenticator(self, username='user', password='pass')
        if mode == 'bearer':
            return BearerTokenAuthenticator(self, token='fixed')
        if mode in ('header', 'params'):
            return APIKeyAuthenticator(self, key='Authorization', value='fixed', location=mode)
        auth = TestOAuth(self, auth_endpoint='https://auth.example.test/token')
        if mode == 'signing':
            auth.supports_request_context = False
        return auth


class ChildStream(ContextStream):
    """Concrete stream that shares its parent's HTTP client."""


class ContextTap(Tap):
    """Tap whose request context must work without stream discovery."""

    name = 'context-tap'
    dynamic_catalog = True
    config_jsonschema = {'type': 'object', 'properties': {}}

    def discover_streams(self):
        """Fail if exporting request context runs stream discovery."""
        pytest.fail('request context must not run discovery')


@pytest.fixture(autouse=True)
def tap_package(monkeypatch):
    """Expose the fixture classes from a discoverable tap package."""
    package = ModuleType('request_context_test_tap')
    for cls in (ContextTap, ContextStream, ChildStream):
        monkeypatch.setattr(cls, '__module__', package.__name__)
        setattr(package, cls.__name__, cls)
    monkeypatch.setitem(sys.modules, package.__name__, package)
    return package


def run_context(tmp_path, config, tap=ContextTap):
    """Return the CLI output and the config left on disk."""
    path = tmp_path / 'config.json'
    path.write_text(json.dumps(config))
    result = CliRunner().invoke(tap.cli, ['--config', str(path), '--request-context'])
    assert result.exit_code == 0, result.output
    return json.loads(result.output), json.loads(path.read_text())


@pytest.mark.parametrize(('mode', 'headers', 'params'), [
    ('bearer', {'Authorization': 'Bearer fixed'}, {}),
    ('basic', {'Authorization': 'Basic dXNlcjpwYXNz'}, {}),
    ('header', {'Authorization': 'fixed'}, {}),
    ('params', {}, {'Authorization': 'fixed'}),
])
def test_request_context_static_auth(tmp_path, mode, headers, params):
    """Keep static auth separate from default headers without a token slot."""
    context, _ = run_context(tmp_path, {'mode': mode, 'expires_in': 123})
    assert context == {
        'base_url': 'https://api.example.test/v1/',
        'auth_headers': headers,
        'auth_params': params,
        'default_headers': {'User-Agent': 'sample', **({} if headers else {'authorization': 'not-auth'})},
        'oauth_token_header': None,
    }


@pytest.mark.parametrize(('mode', 'name', 'prefix'), [
    ('oauth', 'Authorization', 'Bearer '),
    ('custom', 'X-Access-Token', ''),
])
def test_oauth_exports_only_a_token_slot(tmp_path, requests_mock, mode, name, prefix):
    """Describe OAuth headers without fetching or exposing expired credentials."""
    config = {'mode': mode, 'access_token': 'old', 'refresh_token': 'previous', 'expires_in': 1}
    context, saved = run_context(tmp_path, config)
    assert requests_mock.call_count == 0
    assert saved == config
    assert context == {
        'base_url': 'https://api.example.test/v1/',
        'auth_headers': {},
        'auth_params': {},
        'default_headers': {'User-Agent': 'sample', **({} if mode == 'oauth' else {'authorization': 'not-auth'})},
        'oauth_token_header': {'name': name, 'prefix': prefix},
    }


def test_cli_support_and_safe_errors(tmp_path, requests_mock):
    """Advertise the capability and keep sensitive details out of CLI errors."""
    runner = CliRunner()
    about = runner.invoke(ContextTap.cli, ['--about', '--format', 'json'])
    assert about.exit_code == 0, about.exception
    assert 'allows-request-context' in json.loads(about.output)['capabilities']
    missing = runner.invoke(ContextTap.cli, ['--request-context'])
    assert missing.exit_code == 0
    assert 'config file' in json.loads(missing.output)['error']
    context, _ = run_context(tmp_path, {'mode': 'signing'})
    assert set(context) == {'error'}
    assert requests_mock.call_count == 0


def test_ambiguous_roots_require_explicit_stream(tmp_path, tap_package, monkeypatch):
    """Require an explicit client when independent stream roots are present."""
    class OtherStream(RESTStream):
        """Second HTTP client with no relationship to the default root."""

        url_base = 'https://other.example.test/'

    OtherStream.__module__ = tap_package.__name__
    tap_package.OtherStream = OtherStream
    assert not ContextTap.supports_request_context()
    context, _ = run_context(tmp_path, {'mode': 'bearer'})
    assert context.pop('error_code') == 'request_context_unsupported'
    assert context == {'error': (
        'Found multiple REST clients for request context: ContextStream, OtherStream. '
        'Set request_context_stream_class to the client the proxy should use.'
    )}

    monkeypatch.setattr(ContextTap, 'request_context_stream_class', ContextStream)
    context, _ = run_context(tmp_path, {'mode': 'bearer'})
    assert context['base_url'] == 'https://api.example.test/v1/'


def test_request_context_with_no_rest_client(tmp_path, tap_package):
    """Explain why inference failed when the tap has no REST client."""
    del tap_package.ContextStream, tap_package.ChildStream
    context, _ = run_context(tmp_path, {})
    assert context.pop('error_code') == 'request_context_unsupported'
    assert context == {'error': (
        'Could not infer a REST client for request context. '
        'Set request_context_stream_class if the tap has a compatible client.'
    )}


def test_request_context_resolves_concrete_client_base_url(tmp_path, tap_package):
    """Skip abstract clients and resolve the base URL without the stream path."""
    class AbstractClient(RESTStream):
        """Shared client that requires concrete streams to supply a path."""

        url_base = 'https://{tenant}.example.test/{workspace}/'

        @property
        @abstractmethod
        def path(self):
            """Return the endpoint path for the concrete stream."""

    class ConcreteClient(AbstractClient):
        """Stream implementing the abstract client contract."""

        path = 'records'

    del tap_package.ContextStream, tap_package.ChildStream
    for cls in (AbstractClient, ConcreteClient):
        cls.__module__ = tap_package.__name__
        setattr(tap_package, cls.__name__, cls)

    context, _ = run_context(tmp_path, {'tenant': 'acme', 'workspace': 'a/b'})
    assert context['base_url'] == 'https://acme.example.test/a%2Fb/'
