# Hotglue SDK for Taps

This is a fork of Melanto's SingerSDK for special use in [hotglue](https://hotglue.com), an embedded integration platform for running Singer Taps and Targets.

Taps and targets built on the SDK are automatically compliant with the
[Singer Spec](https://hub.meltano.com/singer/spec), the
de-facto open source standard for extract and load pipelines.

## Target Relation Fields

`TargetHotglue` targets can resolve relationship fields from the target
configuration instead of requiring every sink to declare them in code. Add
`relation_fields` to the target configuration, keyed by sink name:

```json
{
  "relation_fields": {
    "Activities": [
      {
        "field": "related_to",
        "objectName": "Companies"
      }
    ]
  }
}
```

For each mapping, `field` is the record field containing the related object's
external ID and `objectName` is the related sink's name. Before a record is
sent, the SDK resolves that external ID using the target state and then its
snapshot, replacing it with the destination record ID when found.

Sink-defined `relation_fields` remain supported. The SDK applies those mappings
first, then adds configured mappings. Exact duplicates are ignored. If mappings
for the same field point to different objects, the first mapping that resolves
an ID wins, so a successful sink-defined mapping takes precedence over a
configured one.

Use `"valueType": "list"` for a field that contains a list of external IDs:

```json
{
  "relation_fields": {
    "Deals": [
      {
        "field": "contact_ids",
        "objectName": "Contacts",
        "valueType": "list"
      }
    ]
  }
}
```

For nested fields, add an optional `path` containing a JSONPath expression that
selects the object containing `field`. Use `[*]` to select each object in an array:

```json
{
  "relation_fields": {
    "receive_payment": [
      {
        "path": "$.AppliedToTxnAdd[*].SetCredit",
        "field": "CreditTxnID",
        "objectName": "credit_memo"
      }
    ]
  }
}
```

This replaces each matching `SetCredit.CreditTxnID` with the related credit memo's
remote ID, using job state first and then snapshots. Supply `path` in the target
configuration or in a sink-defined relation mapping. Without `path`, the SDK
continues to resolve `field` at the record's top level. Nested fields also support
`"valueType": "list"` when the field itself contains a list of external IDs.
Missing or null parent objects are skipped, and unresolved IDs remain unchanged.

## OAuth Access Token Support

Taps can implement the `--access-token` CLI flag to refresh OAuth access tokens without running the tap directly.

### Implementing Access Token Support

To enable this feature in your tap, override the `access_token_support` class method to return a tuple of `(authenticator_class, auth_endpoint)`:

```python
from hotglue_singer_sdk import Tap
from my_tap.auth import MyOAuthAuthenticator

class MyTap(Tap):
    name = "tap-myservice"

    @classmethod
    def access_token_support(cls, connector=None):
        """Return the authenticator class and auth endpoint for token refresh.

        Returns:
            A tuple of (authenticator_class, auth_endpoint).
        """
        default_url = "https://api.myservice.com/oauth/token"
        # ommit if token url is not dynamic
        dynamic_url = connector.config.get("auth_url")
        url = dynamic_url or default_url
        return (MyOAuthAuthenticator, url)
```

### Authenticator Requirements

The authenticator class must implement the following methods:

- `is_token_valid()` - Returns `True` if the current access token is still valid
- `update_access_token()` - Refreshes the access token and updates the config file

The authenticator will be instantiated with these parameters:
- `stream` - A dummy stream object with `logger`, `tap_name`, and `config` attributes
- `config_file` - Path to the config file for writing updated tokens
- `auth_endpoint` - The OAuth token endpoint URL

### Usage

Once implemented, users can refresh the access token using:

```bash
tap-myservice --config config.json --access-token
```

This will output the new access token as JSON:

```json
{
  "access_token": "new_token_value"
}
```

**Note:** The `--access-token` flag requires a config file path. It will not work with `--config ENV` or when omitting the config.

## Proxy Request Context

To let Hotglue proxy requests for your tap, add this static method to your tap class. Use placeholders for values that vary by connection:

```python
@staticmethod
def get_request_context():
    return {
        "base_url": "https://{config.subdomain}.example.com/api/v2",
        "headers": {"Authorization": "Bearer {auth.access_token}"},
    }
```

Check the template and confirm the tap advertises `request-context`:

```bash
tap-myservice --request-context
tap-myservice --about --format json
```

Neither command needs a config file. See the [`get_request_context` docstring](hotglue_singer_sdk/tap_base.py) for the full format, including HTTP Basic auth.
