#!/usr/bin/env python3
"""Accept peer-isolated SSH tunnels over MAGPIE WebRTC."""

import argparse
import socket
import threading
import time
from queue import Empty, Full, Queue

from luxai.magpie.tools.ssh._ssh_tools_common import CHUNK_SIZE, connect_sshd
from luxai.magpie.tools.ssh._webrtc_ssh_common import (
    SSH_WEBRTC_TOPIC,
    add_webrtc_transport_arguments,
    build_ssh_webrtc_connection,
    tunnel_message,
    valid_tunnel_id,
)
from luxai.magpie.utils.logger import Logger


class _WebRtcSshSession:
    """One peer-scoped WebRTC byte stream connected to local sshd."""

    def __init__(
        self,
        connection,
        peer_id: str,
        tunnel_id: str,
        sshd_host: str,
        sshd_port: int,
        send_timeout: float,
        on_closed,
    ):
        self.peer_id = peer_id
        self.tunnel_id = tunnel_id
        self._connection = connection
        self._sshd_host = sshd_host
        self._sshd_port = sshd_port
        self._send_timeout = send_timeout
        self._on_closed = on_closed
        self._incoming = Queue(maxsize=256)
        self._stop = threading.Event()
        self._finish_lock = threading.Lock()
        self._finished = False
        self._socket = None

    def start(self) -> bool:
        try:
            self._socket = connect_sshd(self._sshd_host, self._sshd_port)
        except OSError as exc:
            Logger.error(
                f"[ssh-server-webrtc] tunnel {self.tunnel_id}: "
                f"cannot reach sshd: {exc}"
            )
            return False

        threading.Thread(
            target=self._client_to_sshd,
            daemon=True,
            name=f"ssh-webrtc-up-{self.tunnel_id[:8]}",
        ).start()
        threading.Thread(
            target=self._sshd_to_client,
            daemon=True,
            name=f"ssh-webrtc-down-{self.tunnel_id[:8]}",
        ).start()
        Logger.info(
            f"[ssh-server-webrtc] tunnel {self.tunnel_id}: "
            f"started -> sshd {self._sshd_host}:{self._sshd_port}"
        )
        return True

    def feed(self, data: bytes) -> bool:
        if self._stop.is_set() or not isinstance(data, bytes):
            return False
        try:
            self._incoming.put(data, timeout=1.0)
            return True
        except Full:
            Logger.warning(
                f"[ssh-server-webrtc] tunnel {self.tunnel_id}: input queue full"
            )
            self.stop()
            return False

    def _client_to_sshd(self) -> None:
        try:
            while not self._stop.is_set():
                try:
                    data = self._incoming.get(timeout=1.0)
                except Empty:
                    continue
                if not data:
                    continue
                self._socket.sendall(data)
        except OSError:
            pass
        finally:
            self._finish()

    def _sshd_to_client(self) -> None:
        try:
            while not self._stop.is_set():
                data = self._socket.recv(CHUNK_SIZE)
                if not data:
                    break
                if not self._connection.send_data_to_peer(
                    self.peer_id,
                    tunnel_message("data", self.tunnel_id, data),
                    timeout=self._send_timeout,
                ):
                    break
        except OSError:
            pass
        finally:
            self._finish()

    def _finish(self) -> None:
        with self._finish_lock:
            if self._finished:
                return
            self._finished = True
            self._stop.set()
            try:
                self._socket.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                self._socket.close()
            except OSError:
                pass
            self._connection.send_data_to_peer(
                self.peer_id,
                tunnel_message("close", self.tunnel_id),
            )
            self._on_closed(self.peer_id, self.tunnel_id)
            Logger.info(f"[ssh-server-webrtc] tunnel {self.tunnel_id}: closed")

    def stop(self) -> None:
        self._finish()


class WebRtcSshServer:
    """Manage isolated SSH tunnels for all clients on one WebRTC host."""

    def __init__(
        self,
        connection,
        sshd_host: str = "127.0.0.1",
        sshd_port: int = 22,
        send_timeout: float = 10.0,
        max_sessions: int = 16,
    ):
        self._connection = connection
        self._sshd_host = sshd_host
        self._sshd_port = sshd_port
        self._send_timeout = send_timeout
        self._max_sessions = max_sessions
        self._sessions = {}
        self._lock = threading.RLock()
        self._events = Queue(maxsize=1024)
        self._stop = threading.Event()
        self._connection.add_peer_pub_callback(
            SSH_WEBRTC_TOPIC, self._on_tunnel_message
        )
        self._worker = threading.Thread(
            target=self._event_loop,
            daemon=True,
            name="ssh-webrtc-server-events",
        )
        self._worker.start()

    def _on_tunnel_message(self, payload, _topic, peer_id: str) -> None:
        try:
            self._events.put_nowait((peer_id, payload))
        except Full:
            Logger.warning("[ssh-server-webrtc] event queue full; dropping message")

    def _event_loop(self) -> None:
        while not self._stop.is_set():
            try:
                peer_id, payload = self._events.get(timeout=1.0)
            except Empty:
                self.reap_disconnected_peers()
                continue
            self._handle_message(peer_id, payload)

    def _send(self, peer_id: str, operation: str, tunnel_id: str, data=None):
        return self._connection.send_data_to_peer(
            peer_id,
            tunnel_message(operation, tunnel_id, data),
            timeout=self._send_timeout,
        )

    def _handle_message(self, peer_id: str, payload) -> None:
        if not isinstance(payload, dict):
            return
        operation = payload.get("op")
        tunnel_id = payload.get("tunnel_id")
        if not valid_tunnel_id(tunnel_id):
            return
        key = (peer_id, tunnel_id)

        if operation == "open":
            with self._lock:
                existing = self._sessions.get(key)
                peer_has_session = any(p == peer_id for p, _ in self._sessions)
                at_capacity = len(self._sessions) >= self._max_sessions
            if existing is not None:
                self._send(peer_id, "ready", tunnel_id)
                return
            if peer_has_session or at_capacity:
                reason = "peer already has an active tunnel" if peer_has_session else "server busy"
                self._send(peer_id, "error", tunnel_id, reason)
                return

            session = _WebRtcSshSession(
                self._connection,
                peer_id,
                tunnel_id,
                self._sshd_host,
                self._sshd_port,
                self._send_timeout,
                self._session_closed,
            )
            with self._lock:
                self._sessions[key] = session
            if not session.start():
                with self._lock:
                    self._sessions.pop(key, None)
                self._send(peer_id, "error", tunnel_id, "cannot reach local sshd")
                return
            self._send(peer_id, "ready", tunnel_id)
            return

        with self._lock:
            session = self._sessions.get(key)
        if session is None:
            self._send(peer_id, "error", tunnel_id, "unknown tunnel")
        elif operation == "data":
            data = payload.get("data")
            if not isinstance(data, bytes) or len(data) > CHUNK_SIZE:
                session.stop()
            else:
                session.feed(data)
        elif operation == "close":
            session.stop()

    def _session_closed(self, peer_id: str, tunnel_id: str) -> None:
        with self._lock:
            self._sessions.pop((peer_id, tunnel_id), None)

    def reap_disconnected_peers(self) -> None:
        connected = set(self._connection.peer_ids)
        with self._lock:
            stale = [
                session
                for (peer_id, _), session in self._sessions.items()
                if peer_id not in connected
            ]
        for session in stale:
            session.stop()

    def stop(self) -> None:
        self._stop.set()
        self._connection.remove_peer_pub_callback(
            SSH_WEBRTC_TOPIC, self._on_tunnel_message
        )
        with self._lock:
            sessions = list(self._sessions.values())
        for session in sessions:
            session.stop()
        self._worker.join(timeout=2.0)


def main():
    parser = argparse.ArgumentParser(
        prog="magpie-ssh-server-webrtc",
        description="Accept SSH tunnels over peer-isolated MAGPIE WebRTC links.",
    )
    parser.add_argument("node_id", help="WebRTC session identifying this node.")
    add_webrtc_transport_arguments(parser)
    parser.add_argument("--sshd-host", default="127.0.0.1")
    parser.add_argument("--sshd-port", type=int, default=22)
    parser.add_argument("--max-sessions", type=int, default=16)
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args()
    Logger.set_level("DEBUG" if args.verbose else "INFO")

    connection = build_ssh_webrtc_connection(
        args, args.node_id, "host", "magpie-ssh-server-webrtc"
    )
    server = WebRtcSshServer(
        connection,
        sshd_host=args.sshd_host,
        sshd_port=args.sshd_port,
        send_timeout=args.timeout,
        max_sessions=args.max_sessions,
    )
    Logger.info(
        f"[ssh-server-webrtc] waiting on session '{args.node_id}' "
        f"via {args.signaling}"
    )
    try:
        connection.connect()
        while True:
            time.sleep(1.0)
            server.reap_disconnected_peers()
    except KeyboardInterrupt:
        Logger.info("[ssh-server-webrtc] shutting down...")
    finally:
        server.stop()
        connection.disconnect()


if __name__ == "__main__":
    main()
