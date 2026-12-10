"""Tests for configurable target relation-field resolution."""

from copy import deepcopy
from types import SimpleNamespace

import pandas as pd
import pytest

from hotglue_singer_sdk.sinks import Sink
from hotglue_singer_sdk.target_sdk.target import TargetHotglue


class FallbackRelationSink(Sink):
    name = "Fallback"

    def __init__(self, *args, **kwargs):
        self.processed_records = []
        super().__init__(*args, **kwargs)

    def process_record(self, record: dict, context: dict) -> None:
        self.processed_records.append(record)

    def process_batch(self, context: dict) -> None:
        pass


class RelationTarget(TargetHotglue):
    name = "relation-target"
    SINK_TYPES = []
    default_sink_class = FallbackRelationSink


def _target(config=None, state=None):
    target = RelationTarget.__new__(RelationTarget)
    target._config = config or {}
    target._latest_state = state or {}
    target._sinks_active = {}
    target._sinks_to_clear = []
    target.read_snapshot = lambda object_name: None
    return target


def test_configured_relation_fields_resolve_from_state_and_snapshot():
    target = _target(
        config={
            "relation_fields": {
                "Activities": [{"field": "contact_id", "objectName": "Contacts"}],
            }
        },
        state={
            "bookmarks": {
                "Contacts": [{"externalId": "contact-1", "id": "remote-contact-1"}],
            }
        },
    )
    sink = SimpleNamespace(name="Activities", stream_name="activities")

    resolved = target.get_record_id(
        sink.name,
        {"contact_id": "contact-1"},
        target.get_relation_fields(sink),
    )

    assert resolved["contact_id"] == "remote-contact-1"

    target._latest_state = {}
    target.read_snapshot = lambda object_name: pd.DataFrame(
        [{"InputId": "contact-2", "RemoteId": "remote-contact-2"}]
    )
    resolved = target.get_record_id(
        sink.name,
        {"contact_id": "contact-2"},
        target.get_relation_fields(sink),
    )

    assert resolved["contact_id"] == "remote-contact-2"


def test_hardcoded_relation_fields_are_preserved_and_take_precedence():
    target = _target(
        config={
            "relation_fields": {
                "Deals": [
                    {"field": "contact_id", "objectName": "Contacts"},
                    {"field": "company_id", "objectName": "Companies"},
                ]
            }
        }
    )
    sink = SimpleNamespace(
        name="Deals",
        stream_name="deals",
        relation_fields=[{"field": "contact_id", "objectName": "Contacts"}],
    )

    assert target.get_relation_fields(sink) == [
        {"field": "contact_id", "objectName": "Contacts"},
        {"field": "company_id", "objectName": "Companies"},
    ]


def test_scalar_value_type_variants_are_not_processed_twice():
    target = _target(
        config={
            "relation_fields": {
                "Deals": [
                    {"field": "contact_id", "objectName": "Contacts"},
                    {
                        "field": "contact_id",
                        "objectName": "Contacts",
                        "valueType": "scalar",
                    },
                ]
            }
        }
    )
    sink = SimpleNamespace(name="Deals", stream_name="deals")
    resolved = []
    target._resolve_relation_external_id = lambda object_name, external_id: (
        resolved.append((object_name, external_id)) or "remote-contact-1"
    )

    target.get_record_id(
        sink.name,
        {"contact_id": "contact-1"},
        target.get_relation_fields(sink),
    )

    assert resolved == [("Contacts", "contact-1")]


def test_stream_named_fallback_and_passthrough_sinks_use_configuration():
    target = _target(
        config={
            "relation_fields": {
                "Activities": [{"field": "contact_id", "objectName": "Contacts"}],
            }
        },
        state={
            "bookmarks": {
                "Contacts": [{"externalId": "contact-1", "id": "remote-contact-1"}],
            }
        },
    )
    sink = SimpleNamespace(name="Fallback", stream_name="Activities")

    resolved = target.get_record_id(
        sink.name,
        {"contact_id": "contact-1"},
        target.get_relation_fields(sink),
    )

    assert resolved["contact_id"] == "remote-contact-1"


@pytest.mark.parametrize(
    "path, record, expected",
    [
        (None, {"contact_id": "contact-1"}, {"contact_id": "remote-contact-1"}),
        (
            "$.owner",
            {"owner": {"contact_id": "contact-1"}},
            {"owner": {"contact_id": "remote-contact-1"}},
        ),
    ],
)
def test_record_processing_resolves_stream_named_fallback_configuration(path, record, expected):
    target = RelationTarget(
        config={
            "relation_fields": {
                "Activities": [{"field": "contact_id", "objectName": "Contacts", "path": path}],
            }
        }
    )
    target._latest_state = {
        "bookmarks": {
            "Contacts": [{"externalId": "contact-1", "id": "remote-contact-1"}],
        }
    }
    target._process_schema_message(
        {
            "type": "SCHEMA",
            "stream": "Activities",
            "schema": {
                "type": "object",
                "properties": {
                    "contact_id": {"type": "string"},
                    "owner": {
                        "type": "object",
                        "properties": {"contact_id": {"type": "string"}},
                    },
                },
            },
            "key_properties": [],
        }
    )

    target._process_record_message(
        {
            "type": "RECORD",
            "stream": "Activities",
            "record": record,
        }
    )

    sink = target.get_sink("Activities")
    assert sink.processed_records == [expected]


def test_multiple_relation_types_use_existing_order_as_fallbacks():
    target = _target(
        config={
            "relation_fields": {
                "Tasks": [
                    {"field": "who_id", "objectName": "Contacts"},
                    {"field": "who_id", "objectName": "Leads"},
                ]
            }
        },
        state={
            "bookmarks": {
                "Leads": [{"externalId": "person-1", "id": "remote-lead-1"}],
            }
        },
    )
    sink = SimpleNamespace(name="Tasks", stream_name="tasks")

    resolved = target.get_record_id(
        sink.name,
        {"who_id": "person-1"},
        target.get_relation_fields(sink),
    )

    assert resolved["who_id"] == "remote-lead-1"


def test_first_scalar_relation_resolution_wins():
    target = _target()
    calls = []

    def resolve_relation(object_name, external_id):
        calls.append((object_name, external_id))
        return f"remote-{object_name.lower()}"

    target._resolve_relation_external_id = resolve_relation

    resolved = target.get_record_id(
        "Tasks",
        {"who_id": "person-1"},
        [
            {"field": "who_id", "objectName": "Contacts"},
            {"field": "who_id", "objectName": "Leads"},
        ],
    )

    assert resolved["who_id"] == "remote-contacts"
    assert calls == [("Contacts", "person-1")]


def test_list_values_skip_scalar_mappings_and_resolve_independently():
    target = _target()
    calls = []

    def resolve_relation(object_name, external_id):
        calls.append((object_name, external_id))
        remote_ids = {
            ("Contacts", "contact-1"): "remote-contact-1",
            ("Leads", "contact-2"): "remote-lead-2",
        }
        return remote_ids.get((object_name, external_id), external_id)

    target._resolve_relation_external_id = resolve_relation

    resolved = target.get_record_id(
        "Tasks",
        {"contact_ids": ["contact-1", "contact-2"]},
        [
            {"field": "contact_ids", "objectName": "Contacts", "valueType": "list"},
            {"field": "contact_ids", "objectName": "Companies"},
            {"field": "contact_ids", "objectName": "Leads", "valueType": "list"},
        ],
    )

    assert resolved["contact_ids"] == ["remote-contact-1", "remote-lead-2"]
    assert calls == [
        ("Contacts", "contact-1"),
        ("Contacts", "contact-2"),
        ("Leads", "contact-2"),
    ]


def test_scalar_mapping_does_not_pass_list_to_snapshot_resolver():
    target = _target()
    target.read_snapshot = lambda object_name: pd.DataFrame(
        [
            {"InputId": "contact-1", "RemoteId": "remote-contact-1"},
            {"InputId": "contact-2", "RemoteId": "remote-contact-2"},
            {"InputId": "contact-3", "RemoteId": "remote-contact-3"},
        ]
    )

    resolved = target.get_record_id(
        "Tasks",
        {"contact_ids": ["contact-1", "contact-2"]},
        [
            {"field": "contact_ids", "objectName": "Contacts", "valueType": "list"},
            {"field": "contact_ids", "objectName": "Companies"},
        ],
    )

    assert resolved["contact_ids"] == ["remote-contact-1", "remote-contact-2"]


def test_missing_or_invalid_configuration_keeps_hardcoded_behavior():
    hardcoded_relation = {"field": "company_id", "objectName": "Companies"}
    target = _target(
        config={"relation_fields": {"Companies": "not-a-list", "Deals": [None, {}]}},
        state={
            "bookmarks": {
                "Companies": [{"externalId": "company-1", "id": "remote-company-1"}],
            }
        },
    )
    sink = SimpleNamespace(
        name="Deals",
        stream_name="deals",
        relation_fields=[hardcoded_relation],
    )

    assert target.get_relation_fields(sink) == [hardcoded_relation]
    resolved = target.get_record_id(
        sink.name,
        {"company_id": "company-1"},
        target.get_relation_fields(sink),
    )

    assert resolved["company_id"] == "remote-company-1"


@pytest.mark.parametrize("source", ["state", "snapshot", "both"])
def test_nested_credit_allocations_resolve_from_state_and_snapshot(source):
    target = _target(
        config={
            "relation_fields": {
                "receive_payment": [
                    {
                        "field": "CreditTxnID",
                        "objectName": "credit_memo",
                        "path": "$.AppliedToTxnAdd[*].SetCredit",
                    }
                ],
            }
        },
    )
    if source in ("state", "both"):
        target._latest_state = {
            "bookmarks": {
                "credit_memo": [
                    {"externalId": "credit-1", "id": "QBD-CREDIT-1"},
                    {"externalId": "credit-2", "id": "QBD-CREDIT-2"},
                ]
            }
        }
    if source in ("snapshot", "both"):
        target.read_snapshot = lambda name: (
            pd.DataFrame(
                [
                    {
                        "InputId": "credit-1",
                        "RemoteId": "stale-id" if source == "both" else "QBD-CREDIT-1",
                    },
                    {"InputId": "credit-2", "RemoteId": "QBD-CREDIT-2"},
                ]
            )
            if name.startswith("credit_memo_")
            else None
        )

    record = {
        "externalId": "cn-id:inv-id",
        "TotalAmount": "0.00",
        "CustomerRef": {"FullName": "Tenant Co"},
        "TxnDate": "2026-07-01",
        "AppliedToTxnAdd": [
            {
                "TxnID": "QBD-INV-1",
                "SetCredit": {"CreditTxnID": "credit-1", "AppliedAmount": "25.50"},
            },
            {
                "TxnID": "QBD-INV-2",
                "SetCredit": {"CreditTxnID": "credit-2", "AppliedAmount": "12.00"},
            },
            {
                "TxnID": "QBD-INV-3",
                "SetCredit": {"CreditTxnID": "unknown-credit", "AppliedAmount": "3.00"},
            },
            {"TxnID": "QBD-INV-4"},
            {"TxnID": "QBD-INV-5", "SetCredit": None},
        ],
    }
    expected = deepcopy(record)
    expected["AppliedToTxnAdd"][0]["SetCredit"]["CreditTxnID"] = "QBD-CREDIT-1"
    expected["AppliedToTxnAdd"][1]["SetCredit"]["CreditTxnID"] = "QBD-CREDIT-2"
    sink = SimpleNamespace(name="receive_payment", stream_name="receive_payment")

    assert target.get_record_id(sink.name, record, target.get_relation_fields(sink)) == expected


@pytest.mark.parametrize("value_type", ["scalar", "list"])
def test_nested_paths_resolve_independently_and_preserve_mapping_precedence(value_type):
    def value(external_id):
        return [external_id] if value_type == "list" else external_id

    target = _target(
        state={
            "bookmarks": {
                "Contacts": [
                    {"externalId": "person-1", "id": "contact-1"},
                    {"externalId": "person-2", "id": "contact-2"},
                    {"externalId": "contact-1", "id": "must-not-resolve-twice"},
                ],
                "Leads": [
                    {"externalId": "person-3", "id": "lead-3"},
                    {"externalId": "contact-1", "id": "must-not-use-fallback"},
                ],
            }
        }
    )
    mapping = {"field": "who_id", "objectName": "Contacts", "valueType": value_type}
    target._config = {
        "relation_fields": {
            "Tasks": [
                mapping,
                {**mapping, "path": "$.owner"},
                {**mapping, "path": "$.items[*]"},
                {**mapping, "path": "$.items[0]"},
                {**mapping, "path": "$.items[*]", "objectName": "Leads"},
            ]
        }
    }
    sink = SimpleNamespace(name="Tasks", stream_name="Tasks")
    record = {
        "who_id": value("person-1"),
        "owner": {"who_id": value("person-2")},
        "items": [{"who_id": value("person-1")}, {"who_id": value("person-3")}],
    }

    assert target.get_record_id(sink.name, record, target.get_relation_fields(sink)) == {
        "who_id": value("contact-1"),
        "owner": {"who_id": value("contact-2")},
        "items": [{"who_id": value("contact-1")}, {"who_id": value("lead-3")}],
    }
