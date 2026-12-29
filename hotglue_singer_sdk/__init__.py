"""SDK for building singer-compliant Singer taps."""

from hotglue_singer_sdk.logging_conf import ensure_default_logging_conf_env
ensure_default_logging_conf_env()

from hotglue_singer_sdk.helpers._html import install_html_response_sanitizer
install_html_response_sanitizer()

from hotglue_singer_sdk import streams
from hotglue_singer_sdk.mapper_base import InlineMapper
from hotglue_singer_sdk.plugin_base import PluginBase
from hotglue_singer_sdk.sinks import BatchSink, RecordSink, Sink, SQLSink
from hotglue_singer_sdk.streams import (
    GraphQLStream,
    RESTStream,
    SQLConnector,
    SQLStream,
    Stream,
)
from hotglue_singer_sdk.tap_base import SQLTap, Tap
from hotglue_singer_sdk.target_base import SQLTarget, Target


__all__ = [
    "BatchSink",
    "GraphQLStream",
    "InlineMapper",
    "PluginBase",
    "RecordSink",
    "RESTStream",
    "Sink",
    "SQLConnector",
    "SQLSink",
    "SQLStream",
    "SQLTap",
    "SQLTarget",
    "Stream",
    "streams",
    "Tap",
    "Target",
]
