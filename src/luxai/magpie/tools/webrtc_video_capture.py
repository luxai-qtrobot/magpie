#!/usr/bin/env python3
"""
magpie-video-capture-webrtc — capture from a camera and stream over WebRTC.

Usage:
    magpie-video-capture-webrtc <session_id> [options]
    magpie-video-capture-webrtc my-session --signaling mqtt://127.0.0.1:1883 -c 0 -f 30
"""
import sys
import time
import argparse

try:
    import cv2
    import numpy as np  # noqa: F401
except ImportError:
    from luxai.magpie.utils.logger import Logger
    Logger.error(
        "Video capture requires OpenCV. Please install it with:\n"
        "  pip install \"luxai-magpie[video]\""
    )
    sys.exit(1)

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
        prog="magpie-video-capture-webrtc",
        description="Capture from a camera and stream video over a WebRTC media track",
    )
    parser.add_argument("session_id", type=str,
                        help="Shared session name — must match the viewer (e.g. my-robot)")
    parser.add_argument("topic", type=str, nargs="?", default="video",
                        help="Video topic path to publish to (default: video)")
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
    parser.add_argument("-c", "--camera", type=int, default=0,
                        help="OpenCV camera device index (default: 0)")
    parser.add_argument("-f", "--framerate", type=int, default=30,
                        help="Target capture frame rate (default: 30)")
    parser.add_argument("-s", "--size", nargs=2, type=int, default=[1280, 720],
                        metavar=("W", "H"),
                        help="Capture resolution width height (default: 1280 720)")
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

    cap = cv2.VideoCapture(args.camera)
    if not cap.isOpened():
        Logger.error(f"magpie-video-capture-webrtc: could not open camera {args.camera}")
        sys.exit(1)

    w, h = args.size
    cap.set(cv2.CAP_PROP_FRAME_WIDTH, w)
    cap.set(cv2.CAP_PROP_FRAME_HEIGHT, h)
    cap.set(cv2.CAP_PROP_FPS, args.framerate)
    actual_w = int(cap.get(cv2.CAP_PROP_FRAME_WIDTH))
    actual_h = int(cap.get(cv2.CAP_PROP_FRAME_HEIGHT))
    Logger.info(f"magpie-video-capture-webrtc: camera {args.camera} @ {actual_w}x{actual_h} {args.framerate}fps")

    from dataclasses import replace as _dc_replace
    from luxai.magpie.transport.webrtc import WebRTCOptions
    base_opts = build_webrtc_options(args.webrtc_options, args.signaling) or WebRTCOptions()
    if not base_opts.video_topics:
        base_opts = _dc_replace(base_opts, video_topics=[args.topic])

    signaler = build_signaler(args.signaling, args.session_id,
                              client_id="magpie-webrtc-vcap",
                              timeout=args.timeout, bind=args.bind, multiplex=args.zmq_multiplex,
                              mqtt_params=args.mqtt_params,
                              http_headers=http_headers)
    conn = WebRTCConnection(
        signaler=signaler, reconnect=True, role=args.role, options=base_opts,
        ice_servers_provider=ice_servers_provider,
    )
    pub = WebRtcStreamWriter(conn)
    Logger.info(f"magpie-video-capture-webrtc: streaming '{args.topic}' on session '{args.session_id}'")

    frame_period = 1.0 / max(1, args.framerate)
    frame_gid = get_uinque_id()
    frame_id = 0
    try:
        conn.connect()
        while True:
            t = time.time()
            ret, cv_image = cap.read()
            if ret:
                fh, fw, fc = cv_image.shape
                frame = ImageFrameRaw(
                    gid=frame_gid, id=frame_id,
                    data=cv_image.tobytes(), format="raw",
                    width=fw, height=fh, channels=fc, pixel_format="BGR",
                )
                pub.write(frame, topic=args.topic)
                frame_id += 1
            elapsed = time.time() - t
            if elapsed < frame_period:
                time.sleep(frame_period - elapsed)
    except KeyboardInterrupt:
        Logger.info("magpie-video-capture-webrtc: interrupted.")

    cap.release()
    pub.close()
    conn.disconnect()


if __name__ == "__main__":
    main()
