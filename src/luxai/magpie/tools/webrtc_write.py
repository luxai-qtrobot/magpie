#!/usr/bin/env python3
"""
magpie-write-webrtc — write messages over a WebRTC data channel.

Usage:
    magpie-write-webrtc <session_id> <topic> <data> [options]
    magpie-write-webrtc my-session /robot/state '{"x":1.0}' --signaling mqtt://127.0.0.1:1883
"""
import argparse
import ast
import json
import sys
import time
from typing import Any, Optional

try:
    from luxai.magpie.transport.webrtc import WebRTCConnection, WebRtcStreamWriter  # noqa: F401
except ImportError:
    from luxai.magpie.utils.logger import Logger
    Logger.error(
        "WebRTC transport is not installed. Please install it with:\n"
        "  pip install \"luxai-magpie[webrtc]\""
    )
    sys.exit(1)

from luxai.magpie.utils.logger import Logger
from luxai.magpie.utils.common import get_uinque_id
from luxai.magpie.frames import DictFrame
from luxai.magpie.tools._webrtc_tools_common import (
    add_http_ice_arguments,
    build_signaler,
    build_webrtc_options,
    http_headers_type,
    prepare_http_ice,
    webrtc_options_type,
)
from luxai.magpie.tools._mqtt_tools_common import mqtt_params_type


def _parse_payload(raw: str) -> Any:
    raw = raw.strip()
    if raw.startswith("@"):
        path = raw[1:].strip()
        try:
            with open(path, "r", encoding="utf-8") as f:
                return json.load(f)
        except FileNotFoundError:
            raise argparse.ArgumentTypeError(f"payload file not found: {path}")
        except json.JSONDecodeError as e:
            raise argparse.ArgumentTypeError(f"invalid JSON in {path}: {e}")
    try:
        return ast.literal_eval(raw)
    except Exception:
        try:
            return json.loads(raw)
        except json.JSONDecodeError:
            return raw


def main():
    parser = argparse.ArgumentParser(
        prog="magpie-write-webrtc",
        description="Write messages to a Magpie WebRTC topic",
    )
    parser.add_argument("session_id", type=str,
                        help="Shared session name — must match the reader (e.g. my-robot)")
    parser.add_argument("topic", type=str,
                        help="Topic to write to (e.g. /robot/state)")
    parser.add_argument("data", type=_parse_payload,
                        help="Payload as JSON/Python literal or @file.json. Must be a dict unless --raw.")
    parser.add_argument("--signaling", type=str, default="mqtt://127.0.0.1:1883",
                        metavar="URL",
                        help="Signaling URL: mqtt://host:port, http(s)://host/path, or tcp://host:port (ZMQ). "
                             "(default: mqtt://127.0.0.1:1883)")
    parser.add_argument("--bind", action="store_true",
                        help="Bind the ZMQ signaling socket (tcp:// only). "
                             "One peer must bind, the other connects.")
    parser.add_argument("--role", choices=("mesh", "host", "client"), default="mesh",
                        help="Peer topology: mesh, host, or client (default: mesh).")
    parser.add_argument("--zmq-multiplex", action="store_true",
                        help="Use ROUTER/DEALER ZMQ signaling for multiple peers (tcp:// only).")
    parser.add_argument("--rate", type=float, default=None,
                        help="Write rate in Hz. If omitted, writes once and exits.")
    parser.add_argument("--count", type=int, default=None,
                        help="Number of messages to write (requires --rate).")
    parser.add_argument("--raw", action="store_true",
                        help="Write payload as-is without DictFrame wrapping.")
    parser.add_argument("--timeout", type=float, default=10.0,
                        help="MQTT connection or HTTP request timeout in seconds (default: 10).")
    parser.add_argument("--mqtt-params", type=mqtt_params_type, default=None,
                        metavar="JSON|@FILE",
                        help="MQTT signaling options (auth, TLS, …) as JSON or @file.json.")
    parser.add_argument("--http-headers", type=http_headers_type, default=None,
                        metavar="JSON|@FILE",
                        help="HTTP signaling request headers as JSON or @file.json.")
    add_http_ice_arguments(parser)
    parser.add_argument("--webrtc-options", type=webrtc_options_type, default=None,
                        metavar="JSON|@FILE",
                        help="WebRTC options (TURN servers, codecs, …) as JSON or @file.json.")
    parser.add_argument("-v", "--verbose", action="store_true",
                        help="Enable DEBUG logging.")

    args = parser.parse_args()
    Logger.set_level("DEBUG" if args.verbose else "INFO")
    http_headers, ice_servers_provider = prepare_http_ice(args)

    if not args.raw and not isinstance(args.data, dict):
        Logger.error("magpie-write-webrtc: payload must be a dict when not using --raw")
        sys.exit(2)
    if args.rate is not None and args.rate <= 0:
        Logger.error("magpie-write-webrtc: --rate must be > 0")
        sys.exit(2)

    signaler = build_signaler(args.signaling, args.session_id,
                              client_id="magpie-webrtc-pub",
                              timeout=args.timeout, bind=args.bind, multiplex=args.zmq_multiplex,
                              mqtt_params=args.mqtt_params,
                              http_headers=http_headers)
    conn = WebRTCConnection(signaler=signaler, reconnect=True, role=args.role,
                            options=build_webrtc_options(args.webrtc_options, args.signaling),
                            ice_servers_provider=ice_servers_provider)

    pub = WebRtcStreamWriter(conn)

    published = 0
    frame_gid = get_uinque_id() if not args.raw else None
    try:
        conn.connect()
        if args.rate is None:
            payload = args.data if args.raw else DictFrame(
                value=args.data, gid=frame_gid, id=published
            ).to_dict()
            pub.write(payload, topic=args.topic)
            published += 1
            Logger.info(f"magpie-write-webrtc: published 1 message")
        else:
            frame_period = 1.0 / args.rate
            while True:
                t = time.time()
                payload = args.data if args.raw else DictFrame(
                    value=args.data, gid=frame_gid, id=published
                ).to_dict()
                pub.write(payload, topic=args.topic)
                published += 1
                if args.count is not None and published >= args.count:
                    Logger.info(f"magpie-write-webrtc: published {published} messages")
                    break
                elapsed = time.time() - t
                if elapsed < frame_period:
                    time.sleep(frame_period - elapsed)
    except KeyboardInterrupt:
        Logger.info(f"magpie-write-webrtc: interrupted ({published} messages sent)")

    pub.close()
    conn.disconnect()


if __name__ == "__main__":
    main()
