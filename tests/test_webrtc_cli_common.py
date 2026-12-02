"""Tests for shared WebRTC command-line HTTP and ICE helpers."""

import argparse
import io
import json
import threading
import unittest
from unittest.mock import patch

from luxai.magpie.tools._webrtc_tools_common import (
    _ice_config_url,
    build_ice_servers_provider,
    http_header_type,
    merge_http_headers,
)
from luxai.magpie.transport.webrtc import multi_webrtc_connection as multi
from luxai.magpie.transport.webrtc.webrtc_options import (
    WebRTCOptions,
    WebRTCTurnServer,
)


class _JsonResponse(io.BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()


class WebRtcCliCommonTests(unittest.TestCase):
    def test_http_header_parser_accepts_colons_in_value(self):
        self.assertEqual(
            http_header_type("Authorization: Bearer abc:def"),
            ("Authorization", "Bearer abc:def"),
        )

    def test_http_header_parser_rejects_invalid_input(self):
        for value in ("Authorization", ": value", "X-Test: ok\nInjected: yes"):
            with self.subTest(value=value):
                with self.assertRaises(argparse.ArgumentTypeError):
                    http_header_type(value)

    def test_direct_headers_override_json_headers_case_insensitively(self):
        result = merge_http_headers(
            {"authorization": "old", "X-Tenant": "a"},
            [("Authorization", "new"), ("X-Trace", "b")],
        )
        self.assertEqual(
            result,
            {"X-Tenant": "a", "Authorization": "new", "X-Trace": "b"},
        )

    def test_auto_ice_url_for_public_and_private_signaling(self):
        self.assertEqual(
            _ice_config_url(
                "auto", "https://cloud.example/signal", "robot / 1"
            ),
            "https://cloud.example/ice/robot%20%2F%201",
        )
        self.assertEqual(
            _ice_config_url(
                "auto", "https://cloud.example/private/signal/", "QTTP000479"
            ),
            "https://cloud.example/private/ice/QTTP000479",
        )

    def test_explicit_ice_url_can_include_session_placeholder(self):
        self.assertEqual(
            _ice_config_url(
                "https://ice.example/config/{session_id}",
                "mqtt://broker.example",
                "room/a",
            ),
            "https://ice.example/config/room%2Fa",
        )

    def test_provider_fetches_credentials_with_headers(self):
        payload = {
            "stunServers": ["stun:turn.example:3478"],
            "turnServers": [
                {
                    "url": "turn:turn.example:3478?transport=udp",
                    "username": "expires:user",
                    "credential": "secret",
                }
            ],
        }
        response = _JsonResponse(json.dumps(payload).encode())
        provider = build_ice_servers_provider(
            "auto",
            "https://cloud.example/private/signal",
            "robot-1",
            {"Authorization": "Bearer key"},
            5,
        )

        with patch(
            "luxai.magpie.tools._webrtc_tools_common.urlopen",
            return_value=response,
        ) as request:
            stun_servers, turn_servers = provider()

        sent_request = request.call_args.args[0]
        self.assertEqual(
            sent_request.full_url,
            "https://cloud.example/private/ice/robot-1",
        )
        self.assertEqual(sent_request.get_header("Authorization"), "Bearer key")
        self.assertEqual(stun_servers, ["stun:turn.example:3478"])
        self.assertEqual(turn_servers[0].username, "expires:user")
        self.assertEqual(turn_servers[0].credential, "secret")

    def test_explicit_webrtc_ice_values_override_fetched_values(self):
        payload = {
            "stunServers": ["stun:fetched.example"],
            "turnServers": [{"url": "turn:fetched.example"}],
        }
        provider = build_ice_servers_provider(
            "https://ice.example/{session_id}",
            "mqtt://broker.example",
            "room",
            {},
            5,
            {
                "stun_servers": ["stun:local.example"],
                "turn_servers": [{"url": "turn:local.example"}],
            },
        )

        with patch(
            "luxai.magpie.tools._webrtc_tools_common.urlopen",
            return_value=_JsonResponse(json.dumps(payload).encode()),
        ):
            stun_servers, turn_servers = provider()

        self.assertEqual(stun_servers, ["stun:local.example"])
        self.assertEqual(turn_servers[0].url, "turn:local.example")

    def test_ice_provider_is_called_again_when_a_peer_reconnects(self):
        class Signaler:
            session_id = "room"

            def publish(self, _payload):
                pass

            def subscribe(self, _callback):
                pass

            def unsubscribe(self):
                pass

            def disconnect(self):
                pass

        created_options = []

        class FakePeer:
            def __init__(self, signaler, *, options, **_kwargs):
                self._signaler = signaler
                self._connect_event = threading.Event()
                self._data_channel = None
                created_options.append(options)

            def start(self):
                pass

            def disconnect(self):
                pass

        calls = []

        def fresh_ice():
            calls.append(len(calls) + 1)
            return [], [
                WebRTCTurnServer(
                    url="turn:turn.example",
                    username=f"credential-{calls[-1]}",
                )
            ]

        with patch.object(multi, "_AIORTC_AVAILABLE", True), patch.object(
            multi, "_PeerWebRTCConnection", FakePeer
        ):
            connection = multi.WebRTCConnection(
                Signaler(),
                options=WebRTCOptions(ice_transport_policy="relay"),
                ice_servers_provider=fresh_ice,
            )
            first = connection._serializer.serialize(
                {
                    "type": "hello",
                    "peer_id": "remote",
                    "role": "client",
                    "restart_id": "first",
                }
            )
            second = connection._serializer.serialize(
                {
                    "type": "hello",
                    "peer_id": "remote",
                    "role": "client",
                    "restart_id": "second",
                }
            )
            connection._on_signal_message(first)
            connection._on_signal_message(second)

        self.assertEqual(calls, [1, 2])
        self.assertEqual(
            [options.turn_servers[0].username for options in created_options],
            ["credential-1", "credential-2"],
        )
        self.assertTrue(
            all(options.ice_transport_policy == "relay" for options in created_options)
        )


if __name__ == "__main__":
    unittest.main()
