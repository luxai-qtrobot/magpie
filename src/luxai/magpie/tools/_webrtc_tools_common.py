#!/usr/bin/env python3
"""Shared helpers for WebRTC CLI tools."""
import argparse
import json
import sys
from typing import Optional
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlsplit, urlunsplit
from urllib.request import Request, urlopen

from luxai.magpie.utils.logger import Logger


# ---------------------------------------------------------------------------
# --webrtc-options parser
# ---------------------------------------------------------------------------

def webrtc_options_type(raw: str) -> dict:
    """
    argparse type for ``--webrtc-options``.

    Accepts either:
      - A path prefixed with ``@``: ``@opts.json``
      - An inline JSON object: ``{"video_bitrate": 4000}``
    """
    raw = raw.strip()
    if raw.startswith("@"):
        path = raw[1:].strip()
        try:
            with open(path, "r", encoding="utf-8") as f:
                data = json.load(f)
        except FileNotFoundError:
            raise argparse.ArgumentTypeError(f"webrtc-options file not found: {path}")
        except json.JSONDecodeError as e:
            raise argparse.ArgumentTypeError(
                f"invalid JSON in webrtc-options file '{path}': {e}"
            )
    else:
        try:
            data = json.loads(raw)
        except json.JSONDecodeError as e:
            raise argparse.ArgumentTypeError(
                f"invalid JSON for --webrtc-options: {e}. "
                "Use an inline JSON object or @path/to/file.json"
            )
    if not isinstance(data, dict):
        raise argparse.ArgumentTypeError("--webrtc-options must be a JSON object")
    return data


def http_headers_type(raw: str) -> dict:
    """Parse fixed HTTP signaling headers from JSON or an ``@file``."""
    raw = raw.strip()
    try:
        if raw.startswith("@"):
            with open(raw[1:].strip(), "r", encoding="utf-8") as f:
                headers = json.load(f)
        else:
            headers = json.loads(raw)
    except (OSError, json.JSONDecodeError) as e:
        raise argparse.ArgumentTypeError(f"invalid --http-headers: {e}") from e
    if not isinstance(headers, dict) or not all(
        isinstance(key, str) and isinstance(value, str)
        for key, value in headers.items()
    ):
        raise argparse.ArgumentTypeError(
            "--http-headers must be a JSON object of string header names and values"
        )
    return headers


def http_header_type(raw: str) -> tuple[str, str]:
    """Parse one curl-style ``Name: value`` HTTP header."""
    if "\r" in raw or "\n" in raw or ":" not in raw:
        raise argparse.ArgumentTypeError(
            "--http-header must use the form 'Name: value'"
        )
    name, value = raw.split(":", 1)
    name = name.strip()
    value = value.strip()
    if not name:
        raise argparse.ArgumentTypeError("--http-header name cannot be empty")
    return name, value


def merge_http_headers(
    headers: Optional[dict], direct_headers: Optional[list[tuple[str, str]]]
) -> dict:
    """Merge HTTP headers case-insensitively; direct values take precedence."""
    result = dict(headers or {})
    for name, value in direct_headers or []:
        existing = next(
            (known for known in result if known.lower() == name.lower()), None
        )
        if existing is not None:
            del result[existing]
        result[name] = value
    return result


def ice_config_type(raw: str) -> str:
    """Accept ``auto`` or an explicit HTTP(S) ICE-configuration URL."""
    raw = raw.strip()
    if raw.lower() == "auto":
        return "auto"
    parsed = urlsplit(raw)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        raise argparse.ArgumentTypeError(
            "--ice-config must be 'auto' or an http(s) URL"
        )
    return raw


def add_http_ice_arguments(parser: argparse.ArgumentParser) -> None:
    """Add the shared direct-header and dynamic-ICE CLI arguments."""
    parser.add_argument(
        "--http-header",
        action="append",
        type=http_header_type,
        default=[],
        metavar="NAME:VALUE",
        help="HTTP header for signaling and ICE requests; repeat as needed.",
    )
    parser.add_argument(
        "--ice-config",
        type=ice_config_type,
        default=None,
        metavar="AUTO|URL",
        help=(
            "Fetch STUN/TURN settings from an ICE endpoint. 'auto' derives "
            "the endpoint from HTTP signaling; an explicit URL supports "
            "separate services."
        ),
    )


def _ice_config_url(value: str, signaling_url: str, session_id: str) -> str:
    encoded_session = quote(session_id, safe="")
    if value != "auto":
        return value.replace("{session_id}", encoded_session)

    parsed = urlsplit(signaling_url)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        raise ValueError("--ice-config auto requires HTTP(S) signaling")
    path = parsed.path.rstrip("/")
    if path.endswith("/private/signal"):
        path = path[: -len("/private/signal")] + "/private/ice"
    elif path.endswith("/signal"):
        path = path[: -len("/signal")] + "/ice"
    else:
        raise ValueError(
            "cannot derive ICE endpoint: signaling URL must end with "
            "/signal or /private/signal; provide an explicit URL instead"
        )
    return urlunsplit(
        (parsed.scheme, parsed.netloc, f"{path}/{encoded_session}", "", "")
    )


def build_ice_servers_provider(
    ice_config: Optional[str],
    signaling_url: str,
    session_id: str,
    http_headers: Optional[dict],
    timeout: float,
    webrtc_options: Optional[dict] = None,
):
    """Build a callback that obtains fresh ICE servers for every peer link."""
    if not ice_config:
        return None
    url = _ice_config_url(ice_config, signaling_url, session_id)
    local = webrtc_options or {}

    def load():
        request = Request(
            url,
            headers={"Accept": "application/json", **(http_headers or {})},
        )
        try:
            with urlopen(request, timeout=timeout) as response:  # noqa: S310
                payload = json.load(response)
        except HTTPError as exc:
            raise RuntimeError(
                f"ICE configuration request failed with HTTP {exc.code}"
            ) from exc
        except (URLError, TimeoutError, json.JSONDecodeError) as exc:
            raise RuntimeError(f"ICE configuration request failed: {exc}") from exc

        if not isinstance(payload, dict):
            raise RuntimeError("ICE configuration response must be a JSON object")
        stun_servers = payload.get("stunServers", payload.get("stun_servers", []))
        turn_servers = payload.get("turnServers", payload.get("turn_servers", []))
        if "stun_servers" in local:
            stun_servers = local["stun_servers"]
        if "turn_servers" in local:
            turn_servers = local["turn_servers"]
        if not isinstance(stun_servers, list) or not all(
            isinstance(value, str) and value for value in stun_servers
        ):
            raise RuntimeError("ICE configuration contains invalid STUN servers")
        if not isinstance(turn_servers, list) or not all(
            isinstance(value, dict) and isinstance(value.get("url"), str)
            for value in turn_servers
        ):
            raise RuntimeError("ICE configuration contains invalid TURN servers")

        parsed = build_webrtc_options(
            {"stun_servers": stun_servers, "turn_servers": turn_servers}
        )
        return parsed.stun_servers, parsed.turn_servers

    return load


def prepare_http_ice(args):
    """Resolve HTTP headers and a provider that refreshes ICE per peer link."""
    headers = merge_http_headers(args.http_headers, args.http_header)
    provider = build_ice_servers_provider(
        args.ice_config,
        args.signaling,
        args.session_id,
        headers,
        args.timeout,
        args.webrtc_options,
    )
    return headers, provider


def build_webrtc_options(d: Optional[dict], signaling_url: str = ""):
    """
    Convert a parsed ``--webrtc-options`` dict into a ``WebRTCOptions`` instance.

    Supported keys (all optional)::

        {
            "stun_servers":                ["stun:stun.l.google.com:19302"],
            "turn_servers": [
                {"url": "turn:host:3478", "username": "u", "credential": "p"}
            ],
            "ice_transport_policy":        "all",
            "data_channel_ordered":        true,
            "data_channel_max_retransmits": null,
            "video_codec":                 "H264",
            "audio_codec":                 "opus",
            "video_bitrate":               2000,
            "audio_bitrate":               96,
            "use_media_channels":          false
        }
    """
    from luxai.magpie.transport.webrtc import WebRTCOptions, WebRTCTurnServer  # noqa: PLC0415

    if not d:
        # ZMQ signaling is local/LAN — no need for STUN
        scheme = signaling_url.split("://")[0].lower() if "://" in signaling_url else ""
        if scheme == "tcp":
            from luxai.magpie.transport.webrtc import WebRTCOptions  # noqa: PLC0415
            return WebRTCOptions(stun_servers=[])
        return None

    turn_servers = []
    for t in d.get("turn_servers", []):
        turn_servers.append(WebRTCTurnServer(
            url=t["url"],
            username=t.get("username"),
            credential=t.get("credential"),
        ))

    kwargs = {}
    if "stun_servers" in d:
        kwargs["stun_servers"] = d["stun_servers"]
    if turn_servers:
        kwargs["turn_servers"] = turn_servers
    if "ice_transport_policy" in d:
        kwargs["ice_transport_policy"] = d["ice_transport_policy"]
    if "data_channel_ordered" in d:
        kwargs["data_channel_ordered"] = d["data_channel_ordered"]
    if "data_channel_max_retransmits" in d:
        kwargs["data_channel_max_retransmits"] = d["data_channel_max_retransmits"]
    if "video_codec" in d:
        kwargs["video_codec"] = d["video_codec"]
    if "audio_codec" in d:
        kwargs["audio_codec"] = d["audio_codec"]
    if "video_bitrate" in d:
        kwargs["video_bitrate"] = d["video_bitrate"]
    if "audio_bitrate" in d:
        kwargs["audio_bitrate"] = d["audio_bitrate"]
    if "use_media_channels" in d:
        kwargs["use_media_channels"] = d["use_media_channels"]

    return WebRTCOptions(**kwargs)


# ---------------------------------------------------------------------------
# Signaler factory
# ---------------------------------------------------------------------------

def build_signaler(signaling_url: str, session_id: str,
                   client_id: str = None, timeout: float = 10.0,
                   bind: bool = False, mqtt_params: dict = None,
                   http_headers: dict = None, multiplex: bool = False):
    """
    Parse *signaling_url* and return a connected :class:`WebRtcSignaler`.

    Supported schemes:
      ``mqtt://``  ``mqtts://``  — MQTT broker  (requires ``luxai-magpie[mqtt]``)
      ``http://`` ``https://``   — HTTP signaling relay
      ``tcp://``                 — ZMQ PAIR socket  (included in base install)

    Args:
        signaling_url: Signaling URL, e.g. ``mqtt://127.0.0.1:1883``
                       ``https://signal.example.com/signal``, or
                       ``tcp://192.168.1.10:5555``.
        session_id:    Shared rendezvous name.
        client_id:     Optional MQTT client ID (ignored for HTTP and ZMQ).
        timeout:       MQTT connection or HTTP request timeout (ignored for ZMQ).
        bind:          For ZMQ: ``True`` to bind the socket (server side).
        multiplex:     For ZMQ: allow multiple peers via ROUTER/DEALER.
        mqtt_params:   Parsed ``--mqtt-params`` dict for auth/TLS options (MQTT only).
        http_headers:  Fixed request headers for HTTP signaling (HTTP only).

    Returns the connected signaler.  Calls ``sys.exit(1)`` on failure.
    """
    from luxai.magpie.transport.webrtc import MqttSignaler, ZmqSignaler  # noqa: PLC0415

    scheme = signaling_url.split("://")[0].lower() if "://" in signaling_url else ""

    if scheme in ("mqtt", "mqtts", "ws", "wss"):
        try:
            from luxai.magpie.tools._mqtt_tools_common import build_mqtt_options, get_mqtt_protocol_version  # noqa: PLC0415
            mqtt_options = build_mqtt_options(mqtt_params)
            signaler = MqttSignaler(
                signaling_url, session_id,
                client_id=client_id,
                timeout=timeout,
                options=mqtt_options,
                protocol_version=get_mqtt_protocol_version(mqtt_params),
            )
        except ImportError:
            Logger.error(
                "MQTT signaling requires paho-mqtt. Install with:\n"
                "  pip install \"luxai-magpie[mqtt]\""
            )
            sys.exit(1)
        except ConnectionError as e:
            Logger.error(str(e))
            sys.exit(1)
        return signaler

    elif scheme in ("http", "https"):
        try:
            from luxai.magpie.transport.webrtc import HttpSignaler  # noqa: PLC0415
            return HttpSignaler(signaling_url, session_id,
                                headers=http_headers, request_timeout=timeout)
        except Exception as e:
            Logger.error(f"HTTP signaling failed: {e}")
            sys.exit(1)

    elif scheme == "tcp":
        try:
            signaler = ZmqSignaler(signaling_url, session_id, bind=bind,
                                   multiplex=multiplex)
        except ImportError as e:
            Logger.error(str(e))
            sys.exit(1)
        return signaler

    else:
        Logger.error(
            f"Unsupported signaling scheme '{scheme}://'. "
            "Supported: mqtt://, mqtts://, ws://, wss:// (MQTT), "
            "http://, https://, tcp:// (ZMQ)"
        )
        sys.exit(1)
