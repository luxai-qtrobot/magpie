#!/usr/bin/env python3
"""OpenSSH ProxyCommand tunnel over MAGPIE WebRTC."""

import argparse
import json
import os
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from queue import Empty, Full, Queue

from luxai.magpie.tools._webrtc_tools_common import merge_http_headers
from luxai.magpie.tools.ssh._ssh_tools_common import (
    CHUNK_SIZE,
    build_proxy_command,
    build_ssh_invocation,
)
from luxai.magpie.tools.ssh._webrtc_ssh_common import (
    SSH_WEBRTC_TOPIC,
    add_webrtc_transport_arguments,
    build_ssh_webrtc_connection,
    tunnel_message,
)
from luxai.magpie.utils.common import get_uinque_id
from luxai.magpie.utils.logger import Logger


def _temporary_json(value: dict) -> str:
    with tempfile.NamedTemporaryFile(
        mode="w", suffix=".json", delete=False, encoding="utf-8"
    ) as handle:
        json.dump(value, handle)
        path = handle.name
    try:
        os.chmod(path, 0o600)
    except OSError:
        pass
    return path


def _run_proxy(args) -> None:
    # ProxyCommand stdout is the SSH byte stream. Every diagnostic, including
    # messages from the WebRTC core, must therefore go to stderr.
    Logger.set_output_stream(sys.stderr)
    connection = build_ssh_webrtc_connection(
        args, args.node_id, "client", "magpie-ssh-webrtc"
    )
    tunnel_id = get_uinque_id()
    events = Queue(maxsize=256)
    stop = threading.Event()

    def on_message(payload, _topic, peer_id):
        try:
            events.put_nowait((peer_id, payload))
        except Full:
            Logger.error("magpie-ssh-webrtc: receive queue full")
            stop.set()

    connection.add_peer_pub_callback(SSH_WEBRTC_TOPIC, on_message)
    try:
        if not connection.connect(timeout=args.timeout):
            Logger.error(
                f"magpie-ssh-webrtc: no SSH host found in session '{args.node_id}'"
            )
            raise SystemExit(1)
        peer_ids = connection.peer_ids
        if not peer_ids:
            Logger.error("magpie-ssh-webrtc: WebRTC link closed before tunnel setup")
            raise SystemExit(1)
        host_peer = peer_ids[0]
        if not connection.send_data_to_peer(
            host_peer,
            tunnel_message("open", tunnel_id),
            timeout=args.timeout,
        ):
            Logger.error("magpie-ssh-webrtc: could not request an SSH tunnel")
            raise SystemExit(1)

        deadline = time.monotonic() + args.timeout
        pending = []
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                Logger.error("magpie-ssh-webrtc: SSH tunnel setup timed out")
                raise SystemExit(1)
            try:
                peer_id, payload = events.get(timeout=remaining)
            except Empty:
                Logger.error("magpie-ssh-webrtc: SSH tunnel setup timed out")
                raise SystemExit(1)
            if peer_id != host_peer or not isinstance(payload, dict):
                continue
            if payload.get("tunnel_id") != tunnel_id:
                continue
            operation = payload.get("op")
            if operation == "ready":
                break
            if operation == "error":
                Logger.error(
                    f"magpie-ssh-webrtc: server rejected tunnel: "
                    f"{payload.get('data', 'unknown error')}"
                )
                raise SystemExit(1)
            pending.append((peer_id, payload))

        for item in pending:
            events.put_nowait(item)
        Logger.debug(
            f"magpie-ssh-webrtc: tunnel {tunnel_id} ready; bridging OpenSSH"
        )

        def stdin_to_webrtc():
            stream = sys.stdin.buffer
            read = getattr(stream, "read1", None) or stream.read
            try:
                while not stop.is_set():
                    data = read(CHUNK_SIZE)
                    if not data:
                        break
                    if not connection.send_data_to_peer(
                        host_peer,
                        tunnel_message("data", tunnel_id, data),
                        timeout=args.timeout,
                    ):
                        break
            except OSError:
                pass
            finally:
                connection.send_data_to_peer(
                    host_peer, tunnel_message("close", tunnel_id)
                )
                stop.set()

        def webrtc_to_stdout():
            try:
                while not stop.is_set():
                    try:
                        peer_id, payload = events.get(timeout=1.0)
                    except Empty:
                        if host_peer not in connection.peer_ids:
                            break
                        continue
                    if peer_id != host_peer or not isinstance(payload, dict):
                        continue
                    if payload.get("tunnel_id") != tunnel_id:
                        continue
                    operation = payload.get("op")
                    if operation == "data":
                        data = payload.get("data")
                        if isinstance(data, bytes):
                            sys.stdout.buffer.write(data)
                            sys.stdout.buffer.flush()
                    elif operation in ("close", "error"):
                        if operation == "error":
                            Logger.error(
                                f"magpie-ssh-webrtc: {payload.get('data', 'tunnel error')}"
                            )
                        break
            except OSError:
                pass
            finally:
                stop.set()

        input_thread = threading.Thread(
            target=stdin_to_webrtc,
            daemon=True,
            name="ssh-webrtc-stdin",
        )
        output_thread = threading.Thread(
            target=webrtc_to_stdout,
            daemon=True,
            name="ssh-webrtc-stdout",
        )
        input_thread.start()
        output_thread.start()
        stop.wait()
    finally:
        connection.remove_peer_pub_callback(SSH_WEBRTC_TOPIC, on_message)
        connection.disconnect()


def _run_client(args) -> None:
    temporary_files = []
    extra_args = ["--signaling", args.signaling]
    try:
        headers = merge_http_headers(args.http_headers, args.http_header)
        if headers:
            path = _temporary_json(headers)
            temporary_files.append(path)
            extra_args += ["--http-headers", f"@{Path(path).as_posix()}"]
        if args.mqtt_params:
            path = _temporary_json(args.mqtt_params)
            temporary_files.append(path)
            extra_args += ["--mqtt-params", f"@{Path(path).as_posix()}"]
        if args.webrtc_options:
            path = _temporary_json(args.webrtc_options)
            temporary_files.append(path)
            extra_args += ["--webrtc-options", f"@{Path(path).as_posix()}"]
        if args.ice_config:
            extra_args += ["--ice-config", args.ice_config]
        if args.bind:
            extra_args.append("--bind")
        if args.zmq_multiplex:
            extra_args.append("--zmq-multiplex")
        if args.timeout != 10.0:
            extra_args += ["--timeout", str(args.timeout)]
        if args.verbose:
            extra_args.append("--verbose")

        proxy = build_proxy_command(
            "magpie-ssh-webrtc", args.node_id, extra_args
        )
        try:
            command = build_ssh_invocation(proxy, args.node_id, args.ssh_args)
        except ValueError as exc:
            Logger.error(f"magpie-ssh-webrtc: {exc}")
            raise SystemExit(2) from exc
        Logger.debug(f"magpie-ssh-webrtc: running: {command}")
        raise SystemExit(subprocess.run(command, check=False).returncode)
    finally:
        for path in temporary_files:
            try:
                os.unlink(path)
            except OSError:
                pass


def main():
    parser = argparse.ArgumentParser(
        prog="magpie-ssh-webrtc",
        description=(
            "SSH tunnel over WebRTC. Without --proxy, wraps OpenSSH "
            "automatically."
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
MAGPIE options must come before node_id. OpenSSH options follow node_id; use
-- before a remote command.

Examples:
  magpie-ssh-webrtc --signaling https://cloud.example/private/signal \\
    --http-header "Authorization: Bearer PEER_API_KEY" --ice-config auto my-robot

  magpie-ssh-webrtc --signaling https://cloud.example/private/signal \\
    --http-headers @headers.json --ice-config auto my-robot -L 8080:localhost:80 -N

  magpie-ssh-webrtc --signaling https://cloud.example/private/signal \\
    --http-headers @headers.json --ice-config auto my-robot -- uname -a

ProxyCommand mode supports ssh, scp, rsync, and VS Code Remote SSH.
""",
    )
    parser.add_argument("--proxy", action="store_true")
    add_webrtc_transport_arguments(parser)
    parser.add_argument("-v", "--verbose", action="store_true")
    parser.add_argument("node_id", help="Target WebRTC/SSH node session.")
    parser.add_argument(
        "ssh_args",
        nargs=argparse.REMAINDER,
        help="OpenSSH options, destination, and/or remote command.",
    )
    args = parser.parse_args()
    Logger.set_level("DEBUG" if args.verbose else "INFO")
    if args.proxy:
        _run_proxy(args)
    else:
        _run_client(args)


if __name__ == "__main__":
    main()
