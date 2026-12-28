from __future__ import annotations

import io
import json
from contextlib import redirect_stdout

import pytest

from hotglue_singer_sdk import Stream, Tap
from hotglue_singer_sdk.io_base import SingerMessageType


class Parent(Stream):
    """A parent stream."""

    name = "parent"
    schema = {
        "type": "object",
        "properties": {
            "id": {"type": "integer"},
        },
    }

    def get_child_context(self, record: dict, context: dict | None) -> dict:
        """Create context for children streams."""
        return {
            "pid": record["id"],
        }

    def get_records(self, context: dict | None):
        """Get dummy records."""
        yield {"id": 1}
        yield {"id": 2}
        yield {"id": 3}


class Child(Stream):
    """A child stream."""

    name = "child"
    schema = {
        "type": "object",
        "properties": {
            "id": {"type": "integer"},
            "pid": {"type": "integer"},
        },
    }
    parent_stream_type = Parent

    def get_records(self, context: dict | None):
        """Get dummy records."""
        yield {"id": 1}
        yield {"id": 2}
        yield {"id": 3}


class MyTap(Tap):
    """A tap with streams having a parent-child relationship."""

    name = "my-tap"

    def discover_streams(self):
        """Discover streams."""
        return [
            Parent(self),
            Child(self),
        ]


@pytest.fixture
def tap():
    """A tap with streams having a parent-child relationship."""
    return MyTap()


@pytest.fixture
def tap_with_deselected_parent(tap: MyTap):
    """A tap with a parent stream deselected."""
    original = tap.catalog["parent"].metadata[()].selected
    tap.catalog["parent"].metadata[()].selected = False
    yield tap
    tap.catalog["parent"].metadata[()].selected = original


def test_parent_context_fields_in_child(tap: MyTap):
    """Test that parent context fields are available in child streams."""
    parent_stream = tap.streams["parent"]
    child_stream = tap.streams["child"]

    buf = io.StringIO()
    with redirect_stdout(buf):
        tap.sync_all()

    buf.seek(0)
    lines = buf.read().splitlines()
    messages = [json.loads(line) for line in lines]

    # Parent schema is emitted
    assert messages[0]
    assert messages[0]["type"] == SingerMessageType.SCHEMA
    assert messages[0]["stream"] == parent_stream.name
    assert messages[0]["schema"] == parent_stream.schema

    # Child schema is emitted
    assert messages[1]
    assert messages[1]["type"] == SingerMessageType.SCHEMA
    assert messages[1]["stream"] == child_stream.name
    assert messages[1]["schema"] == child_stream.schema

    child_record_messages = [
        msg
        for msg in messages
        if msg["type"] == SingerMessageType.RECORD and msg["stream"] == child_stream.name
    ]
    assert len(child_record_messages) == 9
    assert all("pid" in msg["record"] for msg in child_record_messages)


def test_discover_catalog_includes_parent_stream(tap: MyTap):
    catalog = tap.catalog_dict
    streams = {entry["tap_stream_id"]: entry for entry in catalog["streams"]}

    def root_metadata(entry: dict) -> dict:
        for item in entry["metadata"]:
            if item["breadcrumb"] == []:
                return item["metadata"]
        raise AssertionError("missing stream metadata")

    assert "parent-stream" not in root_metadata(streams["parent"])
    assert root_metadata(streams["child"])["parent-stream"] == "parent"


def test_child_deselected_parent(tap_with_deselected_parent: MyTap):
    """Test tap output with parent stream deselected."""
    parent_stream = tap_with_deselected_parent.streams["parent"]
    child_stream = tap_with_deselected_parent.streams["child"]

    assert not parent_stream.selected
    assert parent_stream.has_selected_descendents

    buf = io.StringIO()
    with redirect_stdout(buf):
        tap_with_deselected_parent.sync_all()

    buf.seek(0)
    lines = buf.read().splitlines()
    messages = [json.loads(line) for line in lines]

    # First message is a schema for the child stream, not the parent
    assert messages[0]
    assert messages[0]["type"] == SingerMessageType.SCHEMA
    assert messages[0]["stream"] == child_stream.name
    assert messages[0]["schema"] == child_stream.schema

    child_record_messages = [
        msg
        for msg in messages
        if msg["type"] == SingerMessageType.RECORD and msg["stream"] == child_stream.name
    ]
    assert len(child_record_messages) == 9
    assert all("pid" in msg["record"] for msg in child_record_messages)


class RecoveryGrandparent(Stream):
    name = "grandparent"
    schema = {"type": "object", "properties": {"id": {"type": "integer"}}}

    def get_child_context(self, record: dict, context: dict | None) -> dict:
        return {"gid": record["id"]}

    def get_records(self, context: dict | None):
        yield {"id": 1}


class RecoveryParent(Stream):
    name = "parent"
    schema = {
        "type": "object",
        "properties": {
            "id": {"type": "integer"},
            "gid": {"type": "integer"},
        },
    }
    parent_stream_type = RecoveryGrandparent

    def get_child_context(self, record: dict, context: dict | None) -> dict:
        return {"pid": record["id"]}

    def get_records(self, context: dict | None):
        yield {"id": 1, "gid": context["gid"]}


class RecoveryChild(Stream):
    name = "child"
    schema = {
        "type": "object",
        "properties": {
            "id": {"type": "integer"},
            "pid": {"type": "integer"},
        },
    }
    parent_stream_type = RecoveryParent

    def get_records(self, context: dict | None):
        yield {"id": 1, "pid": context["pid"]}


class RecoveryTap(Tap):
    name = "recovery-tap"
    config_jsonschema = {"type": "object", "properties": {}}

    def discover_streams(self):
        return [
            RecoveryGrandparent(self),
            RecoveryParent(self),
            RecoveryChild(self),
        ]


def test_about_lists_sync_recovery_capability(capsys):
    RecoveryTap.print_about(format="json")
    assert "sync-recovery" in json.loads(capsys.readouterr().out)["capabilities"]


def test_should_recovery_sync_walks_ancestor_chain():
    tap = RecoveryTap()
    child = tap.streams["child"]
    parent = tap.streams["parent"]
    grandparent = tap.streams["grandparent"]

    tap.completed_streams = ["child", "parent"]
    assert child.should_recovery_sync() is True
    assert parent.should_recovery_sync() is True
    assert grandparent.should_recovery_sync() is True

    tap.completed_streams = ["child", "parent", "grandparent"]
    assert child.should_recovery_sync() is False
    assert parent.should_recovery_sync() is False
    assert grandparent.should_recovery_sync() is False

