"""Test request context through the tap CLI."""

import json
import sys
import time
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
    """OAuth authenticator for a provider that rotates refresh tokens."""

    __test__ = False

    @property
    def oauth_request_body(self):
        """Build the test provider's refresh grant from the saved token."""
        return {'grant_type': 'refresh_token', 'refresh_token': self.config['refresh_token']}

    def update_access_token_locally(self):
        """Persist the refresh without updating the authenticator, as some taps do."""
        state = self.access_token, self.expires_in, self.last_refreshed
        super().update_access_token_locally()
        self.access_token, self.expires_in, self.last_refreshed = state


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
    """Keep static auth separate from default headers and report no expiry."""
    context, _ = run_context(tmp_path, {'mode': mode, 'expires_in': 123})
    assert context == {
        'version': 1,
        'base_url': 'https://api.example.test/v1/',
        'auth_headers': headers,
        'auth_params': params,
        'default_headers': {'User-Agent': 'sample', **({} if headers else {'authorization': 'not-auth'})},
        'expires_in': None,
    }


@pytest.mark.parametrize('expired', [False, True])
def test_oauth_reuses_or_refreshes_once(tmp_path, requests_mock, expired):
    """Reuse valid credentials or refresh and persist rotated credentials once."""
    config = {'access_token': 'old', 'refresh_token': 'previous', 'expires_in': int(time.time()) + (-300 if expired else 600)}
    if expired:
        requests_mock.post('https://auth.example.test/token', json={'access_token': 'new', 'refresh_token': 'rotated', 'expires_in': 900})
    context, saved = run_context(tmp_path, config)
    assert requests_mock.call_count == int(expired)
    assert context['auth_headers'] == {'Authorization': 'Bearer new' if expired else 'Bearer old'}
    assert context['expires_in'] == saved['expires_in']
    if expired:
        assert requests_mock.last_request.text == 'grant_type=refresh_token&refresh_token=previous'
        assert saved['refresh_token'] == 'rotated'
        assert saved['expires_in'] > time.time() + 800
    else:
        assert saved == config


def test_request_context_reuses_rotated_token_from_last_config(tmp_path, requests_mock):
    """Persist rotated credentials where the next CLI invocation loads them."""
    common = tmp_path / 'common.json'
    common.write_text('{}')
    credentials = tmp_path / 'credentials.json'
    credentials.write_text(json.dumps({
        'access_token': 'old', 'refresh_token': 'previous', 'expires_in': 1,
    }))
    requests_mock.post('https://auth.example.test/token', [
        {'json': {'access_token': 'new', 'refresh_token': 'rotated', 'expires_in': 900}},
        {'status_code': 400},
    ])

    args = ['--request-context', '--config', str(common), '--config', str(credentials)]
    for _ in range(2):
        result = CliRunner().invoke(ContextTap.cli, args)
        assert result.exit_code == 0, result.exception
        assert json.loads(result.output)['auth_headers'] == {'Authorization': 'Bearer new'}

    assert requests_mock.call_count == 1
    assert json.loads(credentials.read_text())['refresh_token'] == 'rotated'
    assert common.read_text() == '{}'


def test_request_context_rejects_oauth_token_env_override(tmp_path, monkeypatch, requests_mock):
    """Reject an environment refresh token before spending it at the provider."""
    monkeypatch.setattr(ContextTap, 'config_jsonschema', {
        'type': 'object', 'properties': {'refresh_token': {'type': 'string'}},
    })
    monkeypatch.setenv('CONTEXT_TAP_REFRESH_TOKEN', 'env-token')
    config = tmp_path / 'config.json'
    config.write_text('{"refresh_token": "file-token"}')
    requests_mock.post('https://auth.example.test/token', json={
        'access_token': 'new', 'refresh_token': 'rotated', 'expires_in': 900,
    })

    result = CliRunner().invoke(ContextTap.cli, [
        '--request-context', '--config', str(config), '--config', 'ENV',
    ])

    assert result.exit_code == 0
    assert json.loads(result.output) == {'error': 'Set OAuth token fields in the config file, not ENV'}
    assert requests_mock.call_count == 0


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
    requests_mock.post('https://auth.example.test/token', status_code=400, text='private-upstream-message')
    context, _ = run_context(tmp_path, {'refresh_token': 'fake'})
    assert set(context) == {'error'}
    assert 'private-upstream-message' not in context['error']


def test_ambiguous_roots_require_explicit_stream(tmp_path, tap_package, monkeypatch):
    """Require an explicit client when independent stream roots are present."""
    class OtherStream(RESTStream):
        """Second HTTP client with no relationship to the default root."""

        url_base = 'https://other.example.test/'

    OtherStream.__module__ = tap_package.__name__
    tap_package.OtherStream = OtherStream
    assert not ContextTap.supports_request_context()
    context, _ = run_context(tmp_path, {'mode': 'bearer'})
    assert 'request_context_stream_class' in context['error']

    monkeypatch.setattr(ContextTap, 'request_context_stream_class', ContextStream)
    context, _ = run_context(tmp_path, {'mode': 'bearer'})
    assert context['base_url'] == 'https://api.example.test/v1/'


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
