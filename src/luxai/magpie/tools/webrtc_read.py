#!/usr/bin/env python3
"""
magpie-read-webrtc — subscribe to a WebRTC data channel topic.

Usage:
    magpie-read-webrtc <session_id> <topic> [options]
    magpie-read-webrtc my-session /robot/state --signaling mqtt://127.0.0.1:1883
"""
import argparse
import json
import sys
import time
from collections import deque
from time import perf_counter

try:
    from luxai.magpie.transport.webrtc import WebRTCConnection, WebRtcStreamReader  # noqa: F401
except ImportError:
    from luxai.magpie.utils.logger import Logger
    Logger.error(
        "WebRTC transport is not installed. Please install it with:\n"
        "  pip install \"luxai-magpie[webrtc]\""
    )
    sys.exit(1)

from luxai.magpie.utils.logger import Logger
from luxai.magpie.tools._webrtc_tools_common import (
    add_http_ice_arguments,
    build_signaler,
    build_webrtc_options,
    http_headers_type,
    prepare_http_ice,
    webrtc_options_type,
)
from luxai.magpie.tools._mqtt_tools_common import mqtt_params_type


def main():
    parser = argparse.ArgumentParser(
        prog="magpie-read-webrtc",
        description="Subscribe to a Magpie WebRTC topic and print received messages",
    )
    parser.add_argument("session_id", type=str,
                        help="Shared session name — must match the writer (e.g. my-robot)")
    parser.add_argument("topic", type=str,
                        help="Topic to subscribe to (e.g. /robot/state)")
    parser.add_argument("--signaling", type=str, default="mqtt://127.0.0.1:1883",
                        metavar="URL",
                        help="Signaling URL: mqtt://host:port, http(s)://host/path, or tcp://host:port (ZMQ). "
                             "(default: mqtt://127.0.0.1:1883)")
    parser.add_argument("--bind", action="store_true",
                        help="Bind the ZMQ signaling socket (tcp:// only).")
    parser.add_argument("--role", choices=("mesh", "host", "client"), default="mesh",
                        help="Peer topology: mesh, host, or client (default: mesh).")
    parser.add_argument("--zmq-multiplex", action="store_true",
                        help="Use ROUTER/DEALER ZMQ signaling for multiple peers (tcp:// only).")
    parser.add_argument("--pretty", action="store_true",
                        help="Pretty-print JSON messages.")
    parser.add_argument("--once", action="store_true",
                        help="Receive one message and exit.")
    parser.add_argument("--hz", action="store_true",
                        help="Show message frequency (Hz) instead of message content.")
    parser.add_argument("--hz-window", type=int, default=100,
                        help="Sliding window size for Hz estimation (default: 100).")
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

    signaler = build_signaler(args.signaling, args.session_id,
                              client_id="magpie-webrtc-sub",
                              timeout=args.timeout, bind=args.bind, multiplex=args.zmq_multiplex,
                              mqtt_params=args.mqtt_params,
                              http_headers=http_headers)
    conn = WebRTCConnection(signaler=signaler, reconnect=True, role=args.role,
                            options=build_webrtc_options(args.webrtc_options, args.signaling),
                            ice_servers_provider=ice_servers_provider)
    sub = WebRtcStreamReader(conn, topic=args.topic)

    msg_count = 0
    ts_window = deque(maxlen=max(2, args.hz_window))
    last_hz_print = perf_counter()

    Logger.info(f"magpie-read-webrtc: subscribed to '{args.topic}' on session '{args.session_id}'")

    try:
        conn.connect()
        while True:
            try:
                data, _ = sub.read(timeout=1.0)
            except TimeoutError:
                continue

            msg_count += 1

            if args.hz:
                now = perf_counter()
                ts_window.append(now)
                if (now - last_hz_print) >= 1.0:
                    hz = (len(ts_window) - 1) / (ts_window[-1] - ts_window[0]) if len(ts_window) >= 2 else 0.0
                    Logger.info(f"rate: {hz:.2f} Hz (msgs={msg_count})")
                    last_hz_print = now
            else:
                try:
                    if args.pretty:
                        print(json.dumps(data, indent=2, ensure_ascii=False))
                    else:
                        print(json.dumps(data, separators=(",", ":"), ensure_ascii=False))
                except (TypeError, ValueError):
                    print(data)

            if args.once:
                Logger.info("magpie-read-webrtc: received one message (--once). Exiting.")
                break

    except KeyboardInterrupt:
        Logger.info("magpie-read-webrtc: interrupted.")

    sub.close()
    conn.disconnect()


if __name__ == "__main__":
    main()
