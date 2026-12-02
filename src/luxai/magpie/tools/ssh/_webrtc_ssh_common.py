"""Shared protocol and connection helpers for SSH over WebRTC."""

import argparse
import json
from dataclasses import replace

from luxai.magpie.tools._webrtc_tools_common import (
    add_http_ice_arguments,
    build_ice_servers_provider,
    build_signaler,
    build_webrtc_options,
    http_headers_type,
    merge_http_headers,
    webrtc_options_type,
)
from luxai.magpie.transport.webrtc import WebRTCConnection, WebRTCOptions

SSH_WEBRTC_TOPIC = "magpie/ssh/tunnel"
MAX_TUNNEL_ID_LENGTH = 128


def _mqtt_params_type(raw: str) -> dict:
    """Parse optional MQTT signaling settings without requiring paho-mqtt."""
    try:
        if raw.startswith("@"):
            with open(raw[1:], encoding="utf-8") as handle:
                value = json.load(handle)
        else:
            value = json.loads(raw)
    except (OSError, json.JSONDecodeError) as exc:
        raise argparse.ArgumentTypeError(f"invalid --mqtt-params: {exc}") from exc
    if not isinstance(value, dict):
        raise argparse.ArgumentTypeError("--mqtt-params must be a JSON object")
    return value


def add_webrtc_transport_arguments(parser) -> None:
    parser.add_argument(
        "--signaling",
        default="mqtt://127.0.0.1:1883",
        metavar="URL",
        help=(
            "Signaling URL: mqtt://, http(s)://, or tcp:// (ZMQ). "
            "Default: mqtt://127.0.0.1:1883"
        ),
    )
    parser.add_argument(
        "--bind",
        action="store_true",
        help="Bind the ZMQ signaling socket (tcp:// only).",
    )
    parser.add_argument(
        "--zmq-multiplex",
        action="store_true",
        help="Use ROUTER/DEALER ZMQ signaling for multiple peers.",
    )
    parser.add_argument(
        "--mqtt-params",
        type=_mqtt_params_type,
        default=None,
        metavar="JSON|@FILE",
        help="MQTT signaling options as JSON or @file.json.",
    )
    parser.add_argument(
        "--http-headers",
        type=http_headers_type,
        default=None,
        metavar="JSON|@FILE",
        help="HTTP signaling and ICE headers as JSON or @file.json.",
    )
    add_http_ice_arguments(parser)
    parser.add_argument(
        "--webrtc-options",
        type=webrtc_options_type,
        default=None,
        metavar="JSON|@FILE",
        help="WebRTC options as JSON or @file.json.",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=10.0,
        help="Connection and request timeout in seconds (default: 10).",
    )


def build_ssh_webrtc_connection(args, session_id: str, role: str, client_id: str):
    headers = merge_http_headers(args.http_headers, args.http_header)
    ice_provider = build_ice_servers_provider(
        args.ice_config,
        args.signaling,
        session_id,
        headers,
        args.timeout,
        args.webrtc_options,
    )
    options = build_webrtc_options(args.webrtc_options, args.signaling)
    options = options or WebRTCOptions()
    options = replace(
        options,
        use_media_channels=False,
        data_channel_ordered=True,
        data_channel_max_retransmits=None,
        audio_topics=[],
        video_topics=[],
    )
    signaler = build_signaler(
        args.signaling,
        session_id,
        client_id=client_id,
        timeout=args.timeout,
        bind=args.bind,
        multiplex=args.zmq_multiplex,
        mqtt_params=args.mqtt_params,
        http_headers=headers,
    )
    return WebRTCConnection(
        signaler=signaler,
        reconnect=False,
        role=role,
        options=options,
        ice_servers_provider=ice_provider,
    )


def tunnel_message(operation: str, tunnel_id: str, data=None) -> dict:
    payload = {"op": operation, "tunnel_id": tunnel_id}
    if data is not None:
        payload["data"] = data
    return {"type": "pub", "topic": SSH_WEBRTC_TOPIC, "payload": payload}


def valid_tunnel_id(value) -> bool:
    return isinstance(value, str) and 0 < len(value) <= MAX_TUNNEL_ID_LENGTH
