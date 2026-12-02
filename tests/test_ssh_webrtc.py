"""Tests for OpenSSH wrapping and the peer-isolated WebRTC tunnel protocol."""

import socket
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from queue import Queue
from types import SimpleNamespace
from unittest.mock import patch

from luxai.magpie.tools.ssh._ssh_tools_common import build_ssh_invocation
from luxai.magpie.tools.ssh._webrtc_ssh_common import (
    SSH_WEBRTC_TOPIC,
    tunnel_message,
)
from luxai.magpie.tools.ssh.ssh_server_webrtc import WebRtcSshServer
from luxai.magpie.transport.webrtc import WebRTCConnection, WebRTCOptions
from luxai.magpie.transport.webrtc import multi_webrtc_connection as multi


class FakeConnection:
    def __init__(self):
        self.peer_ids = ["peer-a"]
        self.sent = []
        self.callback = None
        self.lock = threading.Lock()

    def add_peer_pub_callback(self, _topic, callback):
        self.callback = callback

    def remove_peer_pub_callback(self, _topic, callback):
        if self.callback == callback:
            self.callback = None

    def send_data_to_peer(self, peer_id, message, timeout=None):
        with self.lock:
            self.sent.append((peer_id, message, timeout))
        return peer_id in self.peer_ids

    def payloads(self):
        with self.lock:
            return [message["payload"] for _, message, _ in self.sent]


class SshInvocationTests(unittest.TestCase):
    def test_options_are_passed_without_interpretation(self):
        command = build_ssh_invocation(
            "proxy command",
            "robot",
            ["-FutureOption", "value", "-L", "8080:localhost:80", "-N"],
        )
        self.assertEqual(
            command,
            [
                "ssh",
                "-o",
                "ProxyCommand=proxy command",
                "-FutureOption",
                "value",
                "-L",
                "8080:localhost:80",
                "-N",
                "robot",
            ],
        )

    def test_separator_places_remote_command_after_destination(self):
        command = build_ssh_invocation(
            "proxy",
            "robot",
            ["-p", "2222", "--", "uname", "-a"],
        )
        self.assertEqual(
            command,
            [
                "ssh",
                "-o",
                "ProxyCommand=proxy",
                "-p",
                "2222",
                "robot",
                "uname",
                "-a",
            ],
        )


class WebRtcSshServerTests(unittest.TestCase):
    def test_tunnel_is_bound_to_origin_peer_and_bridges_bytes(self):
        connection = FakeConnection()
        server_socket, sshd_socket = socket.socketpair()
        sshd_socket.settimeout(2.0)
        server = None
        try:
            with patch(
                "luxai.magpie.tools.ssh.ssh_server_webrtc.connect_sshd",
                return_value=server_socket,
            ):
                server = WebRtcSshServer(connection, send_timeout=1.0)
                server._handle_message(
                    "peer-a", {"op": "open", "tunnel_id": "tunnel-1"}
                )

            self.assertTrue(
                any(item.get("op") == "ready" for item in connection.payloads())
            )

            server._handle_message(
                "peer-a",
                {"op": "data", "tunnel_id": "tunnel-1", "data": b"hello"},
            )
            self.assertEqual(sshd_socket.recv(5), b"hello")

            sshd_socket.sendall(b"world")
            deadline = time.monotonic() + 2.0
            received = False
            while time.monotonic() < deadline:
                received = any(
                    item.get("op") == "data" and item.get("data") == b"world"
                    for item in connection.payloads()
                )
                if received:
                    break
                time.sleep(0.01)
            self.assertTrue(received)

            sent_before = len(connection.payloads())
            server._handle_message(
                "peer-b",
                {"op": "data", "tunnel_id": "tunnel-1", "data": b"attack"},
            )
            self.assertGreater(len(connection.payloads()), sent_before)
            self.assertEqual(connection.payloads()[-1]["op"], "error")
        finally:
            if server is not None:
                server.stop()
            try:
                sshd_socket.close()
            except OSError:
                pass

    def test_connection_reports_origin_and_targets_one_peer(self):
        class Signaler:
            session_id = "robot"

            def publish(self, _payload):
                pass

            def subscribe(self, _callback):
                pass

            def unsubscribe(self):
                pass

            def disconnect(self):
                pass

        created = []

        class FakePeer:
            def __init__(self, signaler, **_kwargs):
                self._signaler = signaler
                self._connect_event = threading.Event()
                self._data_channel = SimpleNamespace(readyState="open")
                self.callbacks = {}
                self.sent = []
                created.append(self)

            def add_pub_callback(self, topic, callback):
                self.callbacks[topic] = callback

            def remove_pub_callback(self, topic, _callback):
                self.callbacks.pop(topic, None)

            def start(self):
                pass

            def disconnect(self):
                pass

            def send_data_blocking(self, message, timeout):
                self.sent.append((message, timeout))
                return True

        received = []
        with patch.object(multi, "_AIORTC_AVAILABLE", True), patch.object(
            multi, "_PeerWebRTCConnection", FakePeer
        ):
            connection = multi.WebRTCConnection(Signaler())
            connection.add_peer_pub_callback(
                "magpie/ssh/tunnel",
                lambda payload, topic, peer: received.append(
                    (payload, topic, peer)
                ),
            )
            hello = connection._serializer.serialize(
                {"type": "hello", "peer_id": "remote-a", "role": "client"}
            )
            connection._on_signal_message(hello)
            created[0].callbacks["magpie/ssh/tunnel"](
                {"op": "open"}, "magpie/ssh/tunnel"
            )
            sent = connection.send_data_to_peer(
                "remote-a", {"type": "pub"}, timeout=3.0
            )

        self.assertEqual(
            received,
            [({"op": "open"}, "magpie/ssh/tunnel", "remote-a")],
        )
        self.assertTrue(sent)
        self.assertEqual(created[0].sent, [({"type": "pub"}, 3.0)])

    def test_end_to_end_webrtc_tunnel_to_tcp_service(self):
        listener = socket.socket()
        listener.bind(("127.0.0.1", 0))
        listener.listen(1)
        service_port = listener.getsockname()[1]

        def echo_service():
            client, _ = listener.accept()
            with client:
                while True:
                    data = client.recv(4096)
                    if not data:
                        break
                    client.sendall(data)

        threading.Thread(target=echo_service, daemon=True).start()

        with socket.socket() as reservation:
            reservation.bind(("127.0.0.1", 0))
            signaling_port = reservation.getsockname()[1]
        endpoint = f"tcp://127.0.0.1:{signaling_port}"
        options = WebRTCOptions(stun_servers=[], use_media_channels=False)
        host = WebRTCConnection.with_zmq(
            endpoint,
            "ssh-test",
            bind=True,
            multiplex=True,
            role="host",
            options=options,
        )
        client = WebRTCConnection.with_zmq(
            endpoint,
            "ssh-test",
            multiplex=True,
            role="client",
            options=options,
        )
        server = WebRtcSshServer(host, sshd_port=service_port, send_timeout=2.0)
        events = Queue()

        def receive(payload, _topic, peer_id):
            events.put((peer_id, payload))

        client.add_peer_pub_callback(SSH_WEBRTC_TOPIC, receive)
        try:
            with ThreadPoolExecutor(max_workers=2) as executor:
                results = [
                    executor.submit(connection.connect, 10)
                    for connection in (host, client)
                ]
                self.assertTrue(all(result.result(timeout=12) for result in results))

            peer_id = client.peer_ids[0]
            tunnel_id = "integration-tunnel"
            self.assertTrue(
                client.send_data_to_peer(
                    peer_id,
                    tunnel_message("open", tunnel_id),
                    timeout=2.0,
                )
            )
            _, ready = events.get(timeout=3.0)
            self.assertEqual(ready["op"], "ready")

            self.assertTrue(
                client.send_data_to_peer(
                    peer_id,
                    tunnel_message("data", tunnel_id, b"ssh-bytes"),
                    timeout=2.0,
                )
            )
            _, echoed = events.get(timeout=3.0)
            self.assertEqual(echoed["op"], "data")
            self.assertEqual(echoed["data"], b"ssh-bytes")
        finally:
            server.stop()
            client.remove_peer_pub_callback(SSH_WEBRTC_TOPIC, receive)
            client.disconnect()
            host.disconnect()
            listener.close()


if __name__ == "__main__":
    unittest.main()
