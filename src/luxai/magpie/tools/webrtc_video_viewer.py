#!/usr/bin/env python3
"""
magpie-video-viewer-webrtc — receive and display a WebRTC video stream.

Usage:
    magpie-video-viewer-webrtc <session_id> [options]
    magpie-video-viewer-webrtc my-session --signaling mqtt://127.0.0.1:1883
"""
import sys
import time
import argparse
from collections import deque
from time import perf_counter

try:
    import cv2
    import numpy as np
except ImportError:
    from luxai.magpie.utils.logger import Logger
    Logger.error(
        "Video viewer requires OpenCV. Please install it with:\n"
        "  pip install \"luxai-magpie[video]\""
    )
    sys.exit(1)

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
from luxai.magpie.frames.image import ImageFrameRaw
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
        prog="magpie-video-viewer-webrtc",
        description="Receive and display a WebRTC video stream",
    )
    parser.add_argument("session_id", type=str,
                        help="Shared session name — must match the capture side (e.g. my-robot)")
    parser.add_argument("topic", type=str, nargs="?", default="video",
                        help="Video topic path to subscribe to (default: video)")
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
                        help="Enable DEBUG logging / show FPS overlay.")

    args = parser.parse_args()
    Logger.set_level("DEBUG" if args.verbose else "INFO")
    http_headers, ice_servers_provider = prepare_http_ice(args)

    from dataclasses import replace as _dc_replace
    from luxai.magpie.transport.webrtc import WebRTCOptions
    base_opts = build_webrtc_options(args.webrtc_options, args.signaling) or WebRTCOptions()
    if not base_opts.video_topics:
        base_opts = _dc_replace(base_opts, video_topics=[args.topic])

    signaler = build_signaler(args.signaling, args.session_id,
                              client_id="magpie-webrtc-vview",
                              timeout=args.timeout, bind=args.bind, multiplex=args.zmq_multiplex,
                              mqtt_params=args.mqtt_params,
                              http_headers=http_headers)
    conn = WebRTCConnection(
        signaler=signaler, reconnect=True, role=args.role, options=base_opts,
        ice_servers_provider=ice_servers_provider,
    )
    sub = WebRtcStreamReader(conn, topic=args.topic)
    Logger.info(f"magpie-video-viewer-webrtc: waiting for '{args.topic}' on session '{args.session_id}'")

    fps_window = deque(maxlen=30)
    prev_t = None
    window_created = False
    window_name = f"WebRTC — {args.session_id}"

    try:
        conn.connect()
        while True:
            try:
                frame, _ = sub.read(timeout=2.0)
            except TimeoutError:
                # Before the first frame there is no OpenCV window yet, so a
                # missing window must not be mistaken for a user closing it.
                if (
                    window_created
                    and cv2.getWindowProperty(window_name, cv2.WND_PROP_VISIBLE) < 1
                ):
                    break
                continue

            if not isinstance(frame, ImageFrameRaw) or not frame.width:
                continue

            image = np.frombuffer(frame.data, dtype=np.uint8).reshape(
                frame.height, frame.width, frame.channels
            ).copy()

            if args.verbose and prev_t is not None:
                fps_window.append(1.0 / max(perf_counter() - prev_t, 1e-9))
                avg_fps = int(sum(fps_window) / len(fps_window))
                cv2.putText(
                    image,
                    f"{frame.width}x{frame.height}  {avg_fps} fps",
                    (10, frame.height - 10),
                    cv2.FONT_HERSHEY_SIMPLEX, 0.5, (112, 82, 204), 1, cv2.LINE_AA,
                )
            prev_t = perf_counter()

            cv2.imshow(window_name, image)
            window_created = True
            if cv2.waitKey(1) & 0xFF == ord("q"):
                break

    except KeyboardInterrupt:
        Logger.info("magpie-video-viewer-webrtc: interrupted.")

    cv2.destroyAllWindows()
    sub.close()
    conn.disconnect()


if __name__ == "__main__":
    main()
