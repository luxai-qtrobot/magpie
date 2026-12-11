"""
WebRTCConnection — shared WebRTC peer connection for MAGPIE.

Architecture overview
---------------------
* The private peer link below handles one remote participant. The public
  ``WebRTCConnection`` shares publishers, subscribers and RPC across links.
* A single ``asyncio`` event loop runs in a dedicated background thread;
  all aiortc operations live there.
* Signaling (SDP offer/answer + ICE candidates) is exchanged via a
  ``WebRtcSignaler`` — use MQTT, ZMQ, or an HTTP mailbox relay.
* Explicit ``host`` / ``client`` roles determine offer vs answer. ``mesh``
  peers use the lexicographically higher ``peer_id`` as the offerer.
* Media routing on the single ``"magpie"`` data channel uses a lightweight
  envelope: ``{"type": "pub"|"rpc_req"|"rpc_ack"|"rpc_rep", ...}``.
* ``ImageFrame*`` / ``AudioFrame*`` are sent via native WebRTC media tracks when
  both peers are configured with ``use_media_channels=True`` (the default) and
  media tracks are successfully negotiated.  When the remote peer does not
  support media tracks (e.g. the C++ port), frames fall back to the
  ``"magpie-media"`` unreliable data channel.
"""

import asyncio
import concurrent.futures
import ipaddress
import threading
from queue import Queue
from typing import Callable, Dict, List, Mapping, Optional

from luxai.magpie.serializer.msgpack_serializer import MsgpackSerializer
from luxai.magpie.utils.logger import Logger
from luxai.magpie.utils.common import get_uinque_id
from .webrtc_options import WebRTCOptions
from .webrtc_signaler import WebRtcSignaler

try:
    from aiortc import (
        RTCPeerConnection,
        RTCSessionDescription,
        RTCIceServer,
        RTCConfiguration,
        MediaStreamTrack,
        VideoStreamTrack,
        AudioStreamTrack,
    )
    from aiortc.contrib.media import MediaStreamError
    from aioice.stun import Method as StunMethod, TransactionFailed
    import av
    _AIORTC_AVAILABLE = True
except ImportError:
    _AIORTC_AVAILABLE = False
    MediaStreamTrack = object  # fallback bases for type checking
    VideoStreamTrack = object
    AudioStreamTrack = object


def _install_webrtc_exception_handler(loop: asyncio.AbstractEventLoop) -> None:
    """Handle expected asynchronous TURN candidate rejections quietly.

    ``aioice`` schedules TURN sends as detached tasks. Coturn can reject a
    CHANNEL_BIND for a private or otherwise denied peer address while ICE
    continues with another candidate pair. Without an exception handler,
    asyncio prints the non-fatal failure as "Task exception was never
    retrieved", which looks like an application crash.
    """
    previous_handler = loop.get_exception_handler()

    def handle_exception(event_loop, context):
        exception = context.get("exception")
        if isinstance(exception, TransactionFailed):
            response = exception.response
            error = response.attributes.get("ERROR-CODE")
            if response.message_method == StunMethod.CHANNEL_BIND and error:
                code, reason = error
                if code == 403:
                    Logger.debug(
                        "WebRTCConnection: TURN rejected an ICE candidate "
                        f"during CHANNEL_BIND ({code} - {reason}); "
                        "continuing with other ICE candidate pairs."
                    )
                    return

        if previous_handler is not None:
            previous_handler(event_loop, context)
        else:
            event_loop.default_exception_handler(context)

    loop.set_exception_handler(handle_exception)


def _is_public_ice_address(address: str) -> bool:
    """Return whether an ICE candidate address is publicly routable."""
    try:
        return ipaddress.ip_address(address.split("%", 1)[0]).is_global
    except ValueError:
        # This also rejects browser mDNS host candidates (``*.local``), which
        # an Internet TURN relay cannot reach.
        return False


def _sdp_candidate_address(line: str) -> Optional[str]:
    """Extract the address from an SDP ``a=candidate`` line."""
    stripped = line.strip()
    if not stripped.startswith("a=candidate:"):
        return None
    fields = stripped[len("a=candidate:"):].split()
    if len(fields) < 8 or fields[6].lower() != "typ":
        return None
    return fields[4]


def _filter_remote_sdp_for_relay(sdp: str) -> str:
    """Drop remote candidates a public TURN relay cannot contact.

    aiortc has no native ``iceTransportPolicy`` option. With a relay-only
    local candidate, attempting a TURN ChannelBind to a private/mDNS remote
    candidate produces a Coturn ``403 Forbidden IP``. Public server-reflexive
    and relay candidates remain available, matching browser relay behaviour.
    """
    filtered = []
    for line in sdp.splitlines(keepends=True):
        address = _sdp_candidate_address(line)
        if address is None or _is_public_ice_address(address):
            filtered.append(line)
    return "".join(filtered)


def _should_create_offer(
    local_role: str,
    remote_role: str,
    local_peer_id: str,
    remote_peer_id: str,
) -> bool:
    """Choose the SDP offerer deterministically for host/client peers."""
    if local_role == "host" and remote_role == "client":
        return True
    if local_role == "client" and remote_role == "host":
        return False
    return local_peer_id > remote_peer_id


def _ice_gatherers(pc) -> list:
    """Collect aiortc ICE gatherers without depending on its private set."""
    gatherers = []
    seen = set()
    for transceiver in pc.getTransceivers():
        gatherer = transceiver.receiver.transport.transport.iceGatherer
        if id(gatherer) not in seen:
            seen.add(id(gatherer))
            gatherers.append(gatherer)
    if pc.sctp is not None:
        gatherer = pc.sctp.transport.transport.iceGatherer
        if id(gatherer) not in seen:
            gatherers.append(gatherer)
    return gatherers


async def _gather_relay_only_candidates(pc) -> None:
    """Gather candidates, then retain TURN relay candidates inside aiortc.

    Pruning the internal candidate list is currently necessary because aiortc
    1.x does not expose the browser's ``iceTransportPolicy`` setting. Doing it
    before ``setLocalDescription`` ensures both the generated SDP and the ICE
    checklist contain relay candidates only.
    """
    gatherers = _ice_gatherers(pc)
    await asyncio.gather(*(gatherer.gather() for gatherer in gatherers))
    for gatherer in gatherers:
        connection = gatherer._connection
        connection._local_candidates = [
            candidate
            for candidate in connection._local_candidates
            if candidate.type == "relay"
        ]


# ---------------------------------------------------------------------------
# Internal media tracks (created inside the asyncio loop)
# ---------------------------------------------------------------------------

class _MagpieVideoTrack(VideoStreamTrack):
    """
    Custom aiortc video source track backed by a thread-safe push queue.

    Frames are pushed from any thread via ``push(av_frame)``.
    aiortc calls ``recv()`` on the asyncio loop to pull the next frame.
    """
    kind = "video"

    def __init__(self, loop: asyncio.AbstractEventLoop):
        super().__init__()
        self._loop = loop
        # maxsize=1: always keep only the latest frame; drop stale frames
        # when the remote peer is slow or disconnected.
        self._queue: asyncio.Queue = asyncio.Queue(maxsize=1)
        self._closed = False

    def push(self, av_frame: "av.VideoFrame") -> None:
        """Thread-safe: push the latest frame, dropping any unread previous frame."""
        if not self._closed:
            def _put(f):
                # Drain the old frame before pushing the new one so the queue
                # never grows beyond 1 entry.
                if not self._queue.empty():
                    try:
                        self._queue.get_nowait()
                    except asyncio.QueueEmpty:
                        pass
                self._queue.put_nowait(f)
            self._loop.call_soon_threadsafe(_put, av_frame)

    async def recv(self) -> "av.VideoFrame":
        pts, time_base = await self.next_timestamp()
        while not self._closed:
            try:
                frame = self._queue.get_nowait()
                frame.pts = pts
                frame.time_base = time_base
                return frame
            except asyncio.QueueEmpty:
                await asyncio.sleep(0.005)
        raise MediaStreamError()

    def stop(self):
        self._closed = True
        super().stop()


class _MagpieAudioTrack(AudioStreamTrack):
    """
    Custom aiortc audio source track backed by a thread-safe push queue.

    Frames are pushed from any thread via ``push(av_frame)``.
    """
    kind = "audio"

    def __init__(self, loop: asyncio.AbstractEventLoop):
        super().__init__()
        self._loop = loop
        self._queue: asyncio.Queue = asyncio.Queue()
        self._closed = False
        self._pts = 0

    def push(self, av_frame: "av.AudioFrame") -> None:
        """Thread-safe: enqueue an av.AudioFrame for transmission."""
        if not self._closed:
            self._loop.call_soon_threadsafe(self._queue.put_nowait, av_frame)

    async def recv(self) -> "av.AudioFrame":
        import fractions
        while not self._closed:
            try:
                frame = self._queue.get_nowait()
                # Assign monotonically increasing pts in sample units
                frame.pts = self._pts
                frame.time_base = fractions.Fraction(1, frame.sample_rate)
                self._pts += frame.samples
                return frame
            except asyncio.QueueEmpty:
                await asyncio.sleep(0.005)
        raise MediaStreamError()

    def stop(self):
        self._closed = True
        super().stop()


def _union_topics(own: List[str], remote: List[str]) -> List[str]:
    """Return own topics followed by any remote topics not already in own."""
    seen = set(own)
    return list(own) + [t for t in remote if t not in seen]


# ---------------------------------------------------------------------------
# WebRTCConnection
# ---------------------------------------------------------------------------

class _PeerWebRTCConnection:
    """
    Internal one-to-one WebRTC peer connection.

    Create **one** instance per peer pair and pass it to
    ``WebRtcStreamWriter``, ``WebRtcStreamReader``, ``WebRTCRpcRequester``, and
    ``WebRTCRpcResponder``.

    The preferred way to create an instance is via the class-method shortcuts::

        # MQTT signaling (works over the internet):
        conn = WebRTCConnection.with_mqtt("mqtt://broker.hivemq.com:1883",
                                          session_id="my-robot")

        # ZMQ PAIR signaling (broker-less, LAN):
        conn = WebRTCConnection.with_zmq("tcp://192.168.1.10:5555",
                                          session_id="my-robot", bind=False)

    Or supply a custom :class:`WebRtcSignaler` directly::

        signaler = MqttSignaler("mqtt://...", session_id="my-robot")
        conn = WebRTCConnection(signaler=signaler, reconnect=True)

    Call ``conn.connect()`` to start the handshake, and ``conn.disconnect()``
    to tear everything down (including the signaler).
    """

    def __init__(
        self,
        signaler: WebRtcSignaler,
        *,
        reconnect: bool = False,
        options: Optional[WebRTCOptions] = None,
        peer_id: Optional[str] = None,
        on_state_change: Optional[Callable[[bool], None]] = None,
        loop: Optional[asyncio.AbstractEventLoop] = None,
        role: str = "mesh",
    ):
        """
        Args:
            signaler:  Signaling transport that handles SDP/ICE exchange.
                       Use :meth:`with_mqtt` or :meth:`with_zmq` for convenience.
            reconnect: If ``True``, automatically re-establish the peer connection
                       when it drops (``failed`` / ``disconnected`` / ``closed``
                       state).  Frames sent during the reconnect gap are silently
                       dropped.  Default: ``False``.
            options:   Optional advanced WebRTC configuration (ICE servers,
                       codec preferences, data channel settings).
        """
        if not _AIORTC_AVAILABLE:
            raise ImportError(
                "aiortc is required for WebRTC transport. "
                "Install with: pip install 'luxai-magpie[webrtc]'"
            )

        self._signaler = signaler
        self._reconnect = reconnect
        self._options = options or WebRTCOptions()
        self._use_media_channels: bool = self._options.use_media_channels
        self._serializer = MsgpackSerializer()

        # Session / peer identity
        self._session_id: str = signaler.session_id
        self._peer_id: str = peer_id or get_uinque_id()[:12]
        if role not in ("mesh", "host", "client"):
            raise ValueError("role must be 'mesh', 'host', or 'client'")
        self._role = role
        self._on_state_change = on_state_change

        # Media topic lists (from options)
        self._audio_topics: List[str] = list(self._options.audio_topics)
        self._video_topics: List[str] = list(self._options.video_topics)

        if self._use_media_channels and not self._audio_topics and not self._video_topics:
            Logger.debug(
                f"WebRTCConnection: use_media_channels=True but no audio_topics/video_topics "
                f"specified — no RTP tracks will be negotiated (data channel only)."
            )
        if not self._use_media_channels and (self._audio_topics or self._video_topics):
            Logger.warning(
                f"WebRTCConnection: audio_topics/video_topics are ignored when "
                f"use_media_channels=False — all media goes through the data channel."
            )

        # aiortc objects (created in asyncio loop)
        self._pc: Optional["RTCPeerConnection"] = None
        self._data_channel = None
        self._video_tracks: Dict[str, _MagpieVideoTrack] = {}   # topic → outbound track
        self._audio_tracks: Dict[str, _MagpieAudioTrack] = {}   # topic → outbound track
        self._media_channel = None          # "magpie-media" unreliable DC
        self._video_negotiated: Dict[str, bool] = {}  # topic → True if RTP established
        self._audio_negotiated: Dict[str, bool] = {}  # topic → True if RTP established

        # Remote peer's topic lists (learned from offer/answer messages)
        self._remote_audio_topics: List[str] = []
        self._remote_video_topics: List[str] = []
        # None means the remote peer uses legacy broadcast streaming.
        self._remote_stream_topics: Optional[frozenset[str]] = None
        # Counters for mapping incoming on_track events to topics (by arrival order)
        self._audio_recv_idx: int = 0
        self._video_recv_idx: int = 0

        # Asyncio loop in background thread
        self._loop: Optional[asyncio.AbstractEventLoop] = loop
        self._loop_thread: Optional[threading.Thread] = None
        self._owns_loop = loop is None
        self._started = False

        # Signaling state
        self._remote_peer_id: Optional[str] = None
        self._role_decided = False
        self._pending_ice_candidates: list = []

        # Message routing (thread-safe)
        self._routing_lock = threading.Lock()
        self._pub_callbacks: Dict[str, List[Callable]] = {}       # topic  → [callbacks]
        self._rpc_service_queues: Dict[str, Queue] = {}            # service → Queue
        self._rpc_reply_callbacks: Dict[str, Callable] = {}        # rid    → callback

        # Incoming video / audio frame callbacks keyed by topic
        self._video_callbacks: Dict[str, List[Callable]] = {}
        self._audio_callbacks: Dict[str, List[Callable]] = {}

        # Outgoing media-over-data-channel send queue (maxsize=1 = drop stale frames).
        # Populated from any thread via enqueue_media_send(); drained by
        # _media_send_loop() running inside the asyncio loop.
        self._media_send_queue: Optional[asyncio.Queue] = None
        self._media_send_task: Optional[asyncio.Task] = None

        # Connection state
        self._connected = False
        self._connect_success = False
        self._connect_event = threading.Event()
        self._closing = False

        Logger.debug(
            f"WebRTCConnection: peer_id={self._peer_id}, "
            f"session_id={self._session_id}"
        )

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    @property
    def session_id(self) -> str:
        return self._session_id

    @property
    def peer_id(self) -> str:
        return self._peer_id

    @property
    def is_connected(self) -> bool:
        return self._connected

    def connect(self, timeout: Optional[float] = None) -> bool:
        """
        Initiate the WebRTC handshake and block until the peer connection is
        established or *timeout* seconds elapse.

        Args:
            timeout: Maximum seconds to wait for the connection to be established.
                     ``None`` (default) waits indefinitely — matching the streaming
                     philosophy where a peer may appear at any time.

        Returns ``True`` on success, ``False`` on timeout or failure.
        """
        self.start()

        import time as _time
        deadline = _time.monotonic() + timeout if timeout is not None else None
        connected = False
        try:
            while not connected:
                connected = self._connect_event.wait(timeout=0.5)
                if connected:
                    break
                if deadline is not None and _time.monotonic() >= deadline:
                    break
        except KeyboardInterrupt:
            try:
                self.disconnect()
            except Exception:
                # Still release the relay slot if peer-connection cleanup fails.
                self._signaler.disconnect()
            raise
        if not connected:
            Logger.warning(
                f"WebRTCConnection({self._peer_id}): "
                f"connect timed out after {timeout}s"
            )
        return self._connect_success

    def start(self) -> None:
        """Start negotiation without waiting; used by the connection manager."""
        if self._started:
            return
        self._started = True
        self._connect_event.clear()
        self._connect_success = False
        if self._owns_loop:
            self._loop = asyncio.new_event_loop()
            self._loop_thread = threading.Thread(
                target=self._run_loop, name="WebRTCLoop", daemon=True
            )
            self._loop_thread.start()
        self._signaler.subscribe(self._on_signal_message)
        asyncio.run_coroutine_threadsafe(self._connect_async(), self._loop)

    def disconnect(self):
        """Close the peer connection, signaler, and clean up all resources."""
        self._closing = True
        self._connected = False

        self._signaler.unsubscribe()

        if self._started and self._loop and not self._loop.is_closed():
            asyncio.run_coroutine_threadsafe(self._close_async(), self._loop).result(timeout=5.0)
            if self._owns_loop:
                self._loop.call_soon_threadsafe(self._loop.stop)

        if self._loop_thread and self._loop_thread.is_alive():
            self._loop_thread.join(timeout=3.0)

        self._signaler.disconnect()
        Logger.debug(f"WebRTCConnection({self._peer_id}): disconnected.")

    # ------------------------------------------------------------------
    # Class-method constructors (convenience shortcuts)
    # ------------------------------------------------------------------

    @classmethod
    def with_mqtt(
        cls,
        broker_url: str,
        session_id: str,
        *,
        client_id: Optional[str] = None,
        timeout: float = 10.0,
        mqtt_options=None,
        reconnect: bool = False,
        options: Optional[WebRTCOptions] = None,
    ) -> "WebRTCConnection":
        """
        Create a ``WebRTCConnection`` using MQTT as the signaling transport.

        Args:
            broker_url:   MQTT broker URI, e.g. ``mqtt://broker.hivemq.com:1883``.
            session_id:   Shared rendezvous name — must match the remote peer.
            client_id:    Optional MQTT client identifier.
            timeout:      Broker connection timeout in seconds (default: 10).
            mqtt_options: Optional ``MqttOptions`` for auth, TLS, reconnect, etc.
            reconnect:    Automatically reconnect on peer disconnect (default: False).
            options:      Optional advanced WebRTC configuration.

        Raises:
            ImportError:     If ``paho-mqtt`` is not installed.
            ConnectionError: If the broker cannot be reached within *timeout*.
        """
        from .webrtc_signaler import MqttSignaler  # noqa: PLC0415
        signaler = MqttSignaler(broker_url, session_id, client_id=client_id,
                                timeout=timeout, options=mqtt_options)
        return cls(signaler=signaler, reconnect=reconnect, options=options)

    @classmethod
    def with_zmq(
        cls,
        endpoint: str,
        session_id: str,
        *,
        bind: bool = False,
        reconnect: bool = False,
        options: Optional[WebRTCOptions] = None,
    ) -> "WebRTCConnection":
        """
        Create a ``WebRTCConnection`` using a ZMQ PAIR socket for signaling
        (broker-less, suitable for LAN / local use).

        One peer must bind (``bind=True``) and the other must connect
        (``bind=False``, the default).

        Args:
            endpoint:   ZMQ endpoint, e.g. ``tcp://192.168.1.10:5555``.
                        Use ``tcp://*:5555`` when binding.
            session_id: Shared rendezvous name.
            bind:       ``True`` → bind the socket; ``False`` → connect (default).
            reconnect:  Automatically reconnect on peer disconnect (default: False).
            options:    Optional advanced WebRTC configuration.
        """
        from .webrtc_signaler import ZmqSignaler  # noqa: PLC0415
        signaler = ZmqSignaler(endpoint, session_id, bind=bind)
        if options is None:
            options = WebRTCOptions(stun_servers=[])
        return cls(signaler=signaler, reconnect=reconnect, options=options)

    @classmethod
    def with_http(
        cls,
        base_url: str,
        session_id: str,
        *,
        participant_id: Optional[str] = None,
        headers: Optional[Mapping[str, str]] = None,
        headers_provider: Optional[Callable[[], Mapping[str, str]]] = None,
        http_client=None,
        poll_wait: float = 20.0,
        request_timeout: float = 10.0,
        reconnect: bool = False,
        options: Optional[WebRTCOptions] = None,
    ) -> "WebRTCConnection":
        """Create a connection through a generic HTTP long-poll relay.

        The relay only forwards opaque signaling bytes and requires no MAGPIE
        dependency. ``headers`` and ``headers_provider`` are applied to every
        HTTP request; a supplied ``http_client`` remains caller-owned.
        """
        from .http_signaler import HttpSignaler  # noqa: PLC0415

        signaler = HttpSignaler(
            base_url,
            session_id,
            participant_id=participant_id,
            headers=headers,
            headers_provider=headers_provider,
            http_client=http_client,
            poll_wait=poll_wait,
            request_timeout=request_timeout,
        )
        try:
            return cls(signaler=signaler, reconnect=reconnect, options=options)
        except Exception:
            signaler.disconnect()
            raise

    # ------------------------------------------------------------------
    # Registration API (used by writer / reader / rpc classes)
    # ------------------------------------------------------------------

    def add_pub_callback(self, topic: str, callback: Callable) -> None:
        """Register a callback for incoming pub messages on *topic*."""
        with self._routing_lock:
            self._pub_callbacks.setdefault(topic, []).append(callback)

    def remove_pub_callback(self, topic: str, callback: Callable) -> None:
        with self._routing_lock:
            callbacks = self._pub_callbacks.get(topic, [])
            try:
                callbacks.remove(callback)
            except ValueError:
                pass

    def add_rpc_service(self, service: str, queue: Queue) -> None:
        """Register an incoming-request queue for an RPC service."""
        with self._routing_lock:
            self._rpc_service_queues[service] = queue

    def remove_rpc_service(self, service: str) -> None:
        with self._routing_lock:
            self._rpc_service_queues.pop(service, None)

    def register_rpc_reply(self, rid: str, callback: Callable) -> None:
        """Register a callback for the ACK/reply of an in-flight RPC call."""
        with self._routing_lock:
            self._rpc_reply_callbacks[rid] = callback

    def unregister_rpc_reply(self, rid: str) -> None:
        with self._routing_lock:
            self._rpc_reply_callbacks.pop(rid, None)

    @property
    def audio_topics(self) -> List[str]:
        """The list of audio topic paths configured for RTP tracks."""
        return list(self._audio_topics)

    @property
    def video_topics(self) -> List[str]:
        """The list of video topic paths configured for RTP tracks."""
        return list(self._video_topics)

    def get_audio_track(self, topic: str) -> Optional["_MagpieAudioTrack"]:
        """Return the outbound audio track for *topic*, or None if not configured."""
        return self._audio_tracks.get(topic)

    def get_video_track(self, topic: str) -> Optional["_MagpieVideoTrack"]:
        """Return the outbound video track for *topic*, or None if not configured."""
        return self._video_tracks.get(topic)

    def is_audio_negotiated(self, topic: str) -> bool:
        """True if a native RTP audio track for *topic* was established."""
        return self._audio_negotiated.get(topic, False)

    def is_video_negotiated(self, topic: str) -> bool:
        """True if a native RTP video track for *topic* was established."""
        return self._video_negotiated.get(topic, False)

    def add_video_callback(self, topic: str, callback: Callable) -> None:
        """Register a callback for incoming video frames on *topic* (ImageFrameRaw)."""
        with self._routing_lock:
            self._video_callbacks.setdefault(topic, []).append(callback)

    def remove_video_callback(self, topic: str, callback: Callable) -> None:
        with self._routing_lock:
            cbs = self._video_callbacks.get(topic, [])
            try:
                cbs.remove(callback)
            except ValueError:
                pass

    def add_audio_callback(self, topic: str, callback: Callable) -> None:
        """Register a callback for incoming audio frames on *topic* (AudioFrameRaw)."""
        with self._routing_lock:
            self._audio_callbacks.setdefault(topic, []).append(callback)

    def remove_audio_callback(self, topic: str, callback: Callable) -> None:
        with self._routing_lock:
            cbs = self._audio_callbacks.get(topic, [])
            try:
                cbs.remove(callback)
            except ValueError:
                pass

    def send_data(self, msg: dict) -> None:
        """
        Thread-safe: serialize *msg* and send it on the data channel.

        Silently drops the message if the channel is not yet open.
        """
        if self._closing or self._data_channel is None or self._data_channel.readyState != "open":
            return
        try:
            payload = self._serializer.serialize(msg)
            self._loop.call_soon_threadsafe(self._data_channel.send, payload)
        except Exception as e:
            Logger.warning(f"WebRTCConnection({self._peer_id}): send_data failed: {e}")

    def send_data_blocking(
        self,
        msg: dict,
        timeout: float = 10.0,
        max_buffered_amount: int = 1024 * 1024,
    ) -> bool:
        """Send after applying data-channel backpressure.

        This is intended for reliable byte streams such as SSH and file
        transfers. Regular MAGPIE publishers keep using non-blocking
        ``send_data`` semantics.
        """
        channel = self._data_channel
        loop = self._loop
        if (
            self._closing
            or channel is None
            or channel.readyState != "open"
            or loop is None
            or not loop.is_running()
        ):
            return False
        payload = self._serializer.serialize(msg)

        async def _send_when_ready():
            deadline = loop.time() + timeout
            while channel.bufferedAmount > max_buffered_amount:
                if self._closing or channel.readyState != "open":
                    return False
                if loop.time() >= deadline:
                    return False
                await asyncio.sleep(0.005)
            channel.send(payload)
            return True

        try:
            running_loop = asyncio.get_running_loop()
        except RuntimeError:
            running_loop = None
        if running_loop is loop:
            try:
                if channel.bufferedAmount > max_buffered_amount:
                    return False
                channel.send(payload)
                return True
            except Exception as exc:
                Logger.debug(
                    f"WebRTCConnection({self._peer_id}): "
                    f"blocking send failed: {exc}"
                )
                return False

        future = asyncio.run_coroutine_threadsafe(_send_when_ready(), loop)
        try:
            return bool(future.result(timeout=timeout + 1.0))
        except concurrent.futures.TimeoutError:
            future.cancel()
            return False
        except Exception as exc:
            Logger.debug(
                f"WebRTCConnection({self._peer_id}): "
                f"blocking send failed: {exc}"
            )
            return False

    # ------------------------------------------------------------------
    # Internal: asyncio loop
    # ------------------------------------------------------------------

    def _run_loop(self):
        asyncio.set_event_loop(self._loop)
        _install_webrtc_exception_handler(self._loop)
        try:
            self._loop.run_forever()
        finally:
            pending = asyncio.all_tasks(self._loop)
            for task in pending:
                task.cancel()
            if pending:
                self._loop.run_until_complete(
                    asyncio.gather(*pending, return_exceptions=True)
                )
            self._loop.close()

    async def _close_async(self):
        if self._media_send_task is not None:
            self._media_send_task.cancel()
            try:
                await self._media_send_task
            except asyncio.CancelledError:
                pass
            self._media_send_task = None
        for track in self._video_tracks.values():
            track.stop()
        for track in self._audio_tracks.values():
            track.stop()
        if self._media_channel:
            try:
                self._media_channel.close()
            except Exception:
                pass
            self._media_channel = None
        if self._pc:
            await self._pc.close()

    async def _reconnect_async(self):
        """Tear down the current PC and restart the handshake."""
        # Stop and discard old media tracks
        for track in self._video_tracks.values():
            track.stop()
        self._video_tracks = {}
        for track in self._audio_tracks.values():
            track.stop()
        self._audio_tracks = {}
        if self._pc:
            try:
                await self._pc.close()
            except Exception:
                pass
            self._pc = None

        # Reset signaling state for fresh negotiation
        self._data_channel = None
        self._media_channel = None
        self._media_send_queue = None   # recreated in _connect_async
        self._media_send_task = None    # recreated in _connect_async
        self._video_negotiated = {}
        self._audio_negotiated = {}
        self._remote_audio_topics = []
        self._remote_video_topics = []
        self._audio_recv_idx = 0
        self._video_recv_idx = 0
        self._remote_peer_id = None
        self._role_decided = False
        self._pending_ice_candidates = []
        self._connected = False

        # Generate a new peer_id so both sides re-run role negotiation
        self._peer_id = get_uinque_id()[:12]

        Logger.debug(
            f"WebRTCConnection: reconnecting with new peer_id={self._peer_id}"
        )
        await self._connect_async()

    # ------------------------------------------------------------------
    # Internal: connection setup
    # ------------------------------------------------------------------

    async def _connect_async(self):
        # Build ICE server list from options
        ice_servers = []
        for stun_uri in self._options.stun_servers:
            ice_servers.append(RTCIceServer(urls=stun_uri))
        for turn in self._options.turn_servers:
            ice_servers.append(
                RTCIceServer(
                    urls=turn.url,
                    username=turn.username,
                    credential=turn.credential,
                )
            )

        config = RTCConfiguration(iceServers=ice_servers)
        self._pc = RTCPeerConnection(configuration=config)

        # Create RTP tracks for own topics; union with remote topics is added
        # later in _ensure_union_tracks() once the remote hello is received.
        if self._use_media_channels:
            for topic in self._audio_topics:
                self._audio_tracks[topic] = _MagpieAudioTrack(self._loop)
            for topic in self._video_topics:
                self._video_tracks[topic] = _MagpieVideoTrack(self._loop)

        # Wire up RTCPeerConnection event handlers
        self._setup_pc_handlers()

        # Media-over-data-channel send queue: maxsize=1 so only the latest
        # frame is kept when the data channel can't keep up (same pattern as
        # _MagpieVideoTrack._queue on the RTP path).
        if not self._use_media_channels:
            self._media_send_queue = asyncio.Queue(maxsize=1)
            self._media_send_task = asyncio.ensure_future(self._media_send_loop())

        # Start the hello retry loop (runs concurrently in asyncio)
        asyncio.ensure_future(self._hello_loop())

    async def _hello_loop(self):
        """
        Broadcast a ``hello`` every second until the remote peer responds.
        Role negotiation happens in ``_handle_signal`` on receipt of the
        remote peer's ``hello``.
        """
        for _ in range(30):  # up to 30 seconds
            if self._closing:
                return
            self._send_signal({
                "type":         "hello",
                "peer_id":      self._peer_id,
                "audio_topics": self._audio_topics,
                "video_topics": self._video_topics,
            })
            await asyncio.sleep(1.0)
            if self._remote_peer_id is not None:
                return

        Logger.warning(
            f"WebRTCConnection({self._peer_id}): "
            "no remote peer found — check that both peers use the same session_id."
        )
        self._connect_event.set()  # unblock connect() with failure

    def _ensure_union_tracks(self, remote_audio: List[str], remote_video: List[str]) -> None:
        """Create RTP tracks for any remote topics not yet in own track dicts.

        Called when remote topics become known (hello or offer), so that both
        offerer and answerer always hold tracks for the full union of topics
        before SDP negotiation begins.  All tracks are sendrecv — whether a
        track is ever pushed to (writer) or only read by (reader)
        is entirely the application's decision.
        """
        for topic in remote_audio:
            if topic not in self._audio_tracks:
                self._audio_tracks[topic] = _MagpieAudioTrack(self._loop)
        for topic in remote_video:
            if topic not in self._video_tracks:
                self._video_tracks[topic] = _MagpieVideoTrack(self._loop)

    def _setup_pc_handlers(self):
        pc = self._pc

        @pc.on("connectionstatechange")
        async def on_connectionstatechange():
            state = pc.connectionState
            Logger.debug(f"WebRTCConnection({self._peer_id}): state → {state}")
            if state == "connected":
                self._connected = True
                # Mark all tracks in the union as negotiated.
                for topic in self._video_tracks:
                    self._video_negotiated[topic] = True
                    Logger.debug(
                        f"WebRTCConnection({self._peer_id}): video RTP negotiated for '{topic}'."
                    )
                for topic in self._audio_tracks:
                    self._audio_negotiated[topic] = True
                    Logger.debug(
                        f"WebRTCConnection({self._peer_id}): audio RTP negotiated for '{topic}'."
                    )
            elif state in ("failed", "disconnected", "closed"):
                self._connected = False
                if self._on_state_change is not None:
                    self._on_state_change(False)
                if not self._connect_event.is_set():
                    self._connect_event.set()  # unblock connect() with failure
                elif self._reconnect and not self._closing:
                    Logger.info(
                        f"WebRTCConnection({self._peer_id}): "
                        f"connection {state} — reconnecting..."
                    )
                    asyncio.ensure_future(self._reconnect_async())

        @pc.on("icecandidate")
        async def on_icecandidate(candidate):
            if candidate:
                if (
                    self._options.ice_transport_policy == "relay"
                    and getattr(candidate, "type", None) != "relay"
                ):
                    return
                self._send_signal({
                    "type":         "candidate",
                    "peer_id":      self._peer_id,
                    "candidate":    candidate.candidate,
                    "sdpMid":       candidate.sdpMid,
                    "sdpMLineIndex": candidate.sdpMLineIndex,
                })

        @pc.on("datachannel")
        def on_datachannel(channel):
            # Answer side receives the data channel(s) created by the offerer
            if channel.label == "magpie":
                self._data_channel = channel
                self._setup_data_channel(channel)
            elif channel.label == "magpie-media" and self._use_media_channels:
                self._media_channel = channel
                self._setup_media_channel(channel)

        @pc.on("track")
        def on_track(track):
            if track.kind == "video":
                idx = self._video_recv_idx
                self._video_recv_idx += 1
                topic = (self._remote_video_topics[idx]
                         if idx < len(self._remote_video_topics)
                         else f"video_{idx}")
                asyncio.ensure_future(self._receive_video(track, topic))
            elif track.kind == "audio":
                idx = self._audio_recv_idx
                self._audio_recv_idx += 1
                topic = (self._remote_audio_topics[idx]
                         if idx < len(self._remote_audio_topics)
                         else f"audio_{idx}")
                asyncio.ensure_future(self._receive_audio(track, topic))

    async def _create_offer(self):
        """Called when this peer wins role negotiation → becomes the offerer."""
        # Create the shared data channel (reliable, ordered — for all non-media messages)
        dc_kwargs = {"ordered": self._options.data_channel_ordered}
        if self._options.data_channel_max_retransmits is not None:
            dc_kwargs["maxRetransmits"] = self._options.data_channel_max_retransmits

        dc = self._pc.createDataChannel("magpie", **dc_kwargs)
        self._data_channel = dc
        self._setup_data_channel(dc)

        # Create the "magpie-media" unreliable data channel only when media channels
        # are enabled — it acts as a low-latency fallback when RTP is not negotiated.
        # When use_media_channels=False, video/audio go through the reliable magpie
        # data channel instead (avoiding aiortc issues with unordered/unreliable DCs).
        if self._use_media_channels:
            media_dc = self._pc.createDataChannel(
                "magpie-media", ordered=False, maxRetransmits=0
            )
            self._media_channel = media_dc
            self._setup_media_channel(media_dc)

        # Add one RTP track per union topic (own first, then remote-only).
        # The full union was already materialised in _audio_tracks/_video_tracks
        # by _ensure_union_tracks() when the remote hello was received.
        union_audio = _union_topics(self._audio_topics, list(self._audio_tracks))
        union_video = _union_topics(self._video_topics, list(self._video_tracks))

        for topic in union_audio:
            track = self._audio_tracks.get(topic)
            if track:
                self._pc.addTrack(track)
        for topic in union_video:
            track = self._video_tracks.get(topic)
            if track:
                self._pc.addTrack(track)

        # Offer carries the FULL union topic lists so both sides share the same
        # m-line index → topic mapping for on_track events.
        offer = await self._pc.createOffer()
        if self._options.ice_transport_policy == "relay":
            await _gather_relay_only_candidates(self._pc)
        await self._pc.setLocalDescription(offer)

        self._send_signal({
            "type":         "offer",
            "peer_id":      self._peer_id,
            "sdp":          self._pc.localDescription.sdp,
            "audio_topics": union_audio,
            "video_topics": union_video,
        })
        Logger.debug(f"WebRTCConnection({self._peer_id}): SDP offer sent.")

    # ------------------------------------------------------------------
    # Internal: data channel
    # ------------------------------------------------------------------

    def _setup_data_channel(self, dc):
        @dc.on("open")
        def on_open():
            Logger.debug(f"WebRTCConnection({self._peer_id}): data channel open.")
            if not self._connect_event.is_set():
                self._connect_success = True
                self._connect_event.set()
            if self._on_state_change is not None:
                self._on_state_change(True)

        # Answerer: on_datachannel may fire when the channel is already open,
        # in which case on_open never fires — handle it immediately.
        if dc.readyState == "open":
            if not self._connect_event.is_set():
                self._connect_success = True
                self._connect_event.set()
            if self._on_state_change is not None:
                self._on_state_change(True)

        @dc.on("message")
        def on_message(data):
            try:
                msg = self._serializer.deserialize(data)
                self._route_data_message(msg)
            except Exception as e:
                Logger.warning(
                    f"WebRTCConnection({self._peer_id}): "
                    f"data channel message error: {e}"
                )

        @dc.on("close")
        def on_close():
            Logger.debug(f"WebRTCConnection({self._peer_id}): data channel closed.")

    def _route_data_message(self, msg: dict):
        """Dispatch an incoming data channel message to the right handler."""
        if not isinstance(msg, dict):
            return

        msg_type = msg.get("type")

        if msg_type == "stream_subscriptions":
            topics = msg.get("topics")
            if (self._remote_stream_topics is not None and isinstance(topics, list)
                    and all(isinstance(topic, str) and topic for topic in topics)):
                self._remote_stream_topics = frozenset(topics)

        elif msg_type == "pub":
            topic = msg.get("topic", "")
            payload = msg.get("payload")
            with self._routing_lock:
                callbacks = list(self._pub_callbacks.get(topic, []))
            for cb in callbacks:
                try:
                    cb(payload, topic)
                except Exception as e:
                    Logger.warning(
                        f"WebRTCConnection({self._peer_id}): "
                        f"pub callback error for topic '{topic}': {e}"
                    )

        elif msg_type == "rpc_req":
            service = msg.get("service", "")
            with self._routing_lock:
                q = self._rpc_service_queues.get(service)
            if q is not None:
                q.put_nowait(msg)
            else:
                Logger.warning(
                    f"WebRTCConnection({self._peer_id}): "
                    f"no handler registered for service '{service}'"
                )

        elif msg_type == "media":
            topic = msg.get("topic", "")
            payload = msg.get("payload")
            if not topic or not isinstance(payload, dict):
                return
            from luxai.magpie.frames.frame import Frame
            try:
                frame = Frame.from_dict(payload)
                if frame is None:
                    Logger.warning(
                        f"WebRTCConnection({self._peer_id}): "
                        f"Frame.from_dict returned None for media message (topic='{topic}')"
                    )
                    return
                with self._routing_lock:
                    callbacks = list(self._pub_callbacks.get(topic, []))
                for cb in callbacks:
                    try:
                        cb(frame, topic)
                    except Exception as e:
                        Logger.warning(
                            f"WebRTCConnection({self._peer_id}): "
                            f"media callback error for topic '{topic}': {e}"
                        )
            except Exception as e:
                Logger.warning(
                    f"WebRTCConnection({self._peer_id}): "
                    f"media frame reconstruction error (topic='{topic}'): {e}"
                )

        elif msg_type in ("rpc_ack", "rpc_rep"):
            rid = msg.get("rid")
            with self._routing_lock:
                cb = self._rpc_reply_callbacks.get(rid)
            if cb is not None:
                try:
                    cb(msg)
                except Exception as e:
                    Logger.warning(
                        f"WebRTCConnection({self._peer_id}): "
                        f"rpc reply callback error for rid='{rid}': {e}"
                    )

    # ------------------------------------------------------------------
    # Internal: media track reception
    # ------------------------------------------------------------------

    async def _receive_video(self, track, topic: str):
        """Drain incoming video frames and dispatch to registered callbacks for *topic*."""
        from luxai.magpie.frames.image import ImageFrameRaw
        frame_gid = get_uinque_id()
        frame_id = 0
        Logger.debug(f"WebRTCConnection({self._peer_id}): receiving video track for '{topic}'.")
        try:
            while not self._closing:
                av_frame = await track.recv()
                try:
                    arr = av_frame.to_ndarray(format="bgr24")
                    h, w, c = arr.shape
                    frame = ImageFrameRaw(
                        gid=frame_gid,
                        id=frame_id,
                        data=arr.tobytes(),
                        format="raw",
                        width=w,
                        height=h,
                        channels=c,
                        pixel_format="BGR",
                    )
                    frame_id += 1
                    with self._routing_lock:
                        callbacks = list(self._video_callbacks.get(topic, []))
                    for cb in callbacks:
                        try:
                            cb(frame, topic)
                        except Exception as e:
                            Logger.warning(
                                f"WebRTCConnection({self._peer_id}): "
                                f"video callback error for '{topic}': {e}"
                            )
                except Exception as e:
                    Logger.warning(
                        f"WebRTCConnection({self._peer_id}): "
                        f"video frame conversion error: {e}"
                    )
        except MediaStreamError:
            Logger.debug(f"WebRTCConnection({self._peer_id}): video track '{topic}' ended.")

    async def _receive_audio(self, track, topic: str):
        """Drain incoming audio frames and dispatch to registered callbacks for *topic*."""
        from luxai.magpie.frames.audio import AudioFrameRaw
        frame_gid = get_uinque_id()
        frame_id = 0
        Logger.debug(f"WebRTCConnection({self._peer_id}): receiving audio track for '{topic}'.")
        try:
            while not self._closing:
                av_frame = await track.recv()
                num_channels = len(av_frame.layout.channels)
                try:
                    import numpy as np
                    # to_ndarray() on AudioFrame returns the raw array without format arg.
                    # s16 packed → shape (1, frames*channels); s16p planar → (channels, frames)
                    raw = av_frame.to_ndarray()
                    samples = raw.flatten().astype(np.int16)
                    # Opus always decodes to stereo even for mono input — use the
                    # layout name to detect this and collapse back to mono so the
                    # player opens the correct 1-channel output stream.
                    layout_name = av_frame.layout.name  # e.g. "mono", "stereo"
                    if layout_name == "mono" and num_channels == 2:
                        # aiortc reports 2 channels but layout is mono: take one channel
                        samples = samples[0::2]
                        num_channels = 1
                    elif num_channels > 2:
                        n = (len(samples) // num_channels) * num_channels
                        samples = samples[:n]
                    frame = AudioFrameRaw(
                        gid=frame_gid,
                        id=frame_id,
                        data=samples.tobytes(),
                        channels=num_channels,
                        sample_rate=av_frame.sample_rate,
                        bit_depth=16,
                        format="PCM",
                    )
                    frame_id += 1
                    with self._routing_lock:
                        callbacks = list(self._audio_callbacks.get(topic, []))
                    for cb in callbacks:
                        try:
                            cb(frame, topic)
                        except Exception as e:
                            Logger.warning(
                                f"WebRTCConnection({self._peer_id}): "
                                f"audio callback error for '{topic}': {e}"
                            )
                except Exception as e:
                    Logger.warning(
                        f"WebRTCConnection({self._peer_id}): "
                        f"audio frame conversion error: {e}"
                    )
        except MediaStreamError:
            Logger.debug(f"WebRTCConnection({self._peer_id}): audio track '{topic}' ended.")

    # ------------------------------------------------------------------
    # Internal: media channel (unreliable, for ImageFrameRaw / AudioFrameRaw)
    # ------------------------------------------------------------------

    def enqueue_media_send(self, msg: dict) -> None:
        """
        Thread-safe: serialize *msg* and schedule it to be sent on the data
        channel from the asyncio loop.  Keeps only the latest frame — stale
        frames are dropped so video never drifts behind.  Only used when
        ``use_media_channels=False``.
        """
        if self._media_send_queue is None:
            return

        try:
            payload = self._serializer.serialize(msg)
        except Exception as e:
            Logger.warning(f"WebRTCConnection({self._peer_id}): media serialize error: {e}")
            return

        def _put():
            q = self._media_send_queue
            if q is None:
                return
            # Drain the stale entry (if any) before inserting the new one.
            if not q.empty():
                try:
                    q.get_nowait()
                except asyncio.QueueEmpty:
                    pass
            try:
                q.put_nowait(payload)
            except asyncio.QueueFull:
                pass  # should never happen after the drain above

        self._loop.call_soon_threadsafe(_put)

    async def _media_send_loop(self) -> None:
        """Asyncio task: drain _media_send_queue and write to the data channel."""
        while not self._closing:
            try:
                payload = await asyncio.wait_for(
                    self._media_send_queue.get(), timeout=1.0
                )
            except asyncio.TimeoutError:
                continue
            if (self._data_channel is not None
                    and self._data_channel.readyState == "open"):
                try:
                    self._data_channel.send(payload)
                except Exception as e:
                    Logger.warning(
                        f"WebRTCConnection({self._peer_id}): "
                        f"media send failed: {e}"
                    )

    def _setup_media_channel(self, dc) -> None:
        @dc.on("open")
        def on_open():
            Logger.debug(f"WebRTCConnection({self._peer_id}): media channel open.")

        @dc.on("message")
        def on_message(data):
            try:
                msg = self._serializer.deserialize(data)
                self._route_media_message(msg)
            except Exception as e:
                Logger.warning(
                    f"WebRTCConnection({self._peer_id}): "
                    f"media channel message error: {e}"
                )

        @dc.on("close")
        def on_close():
            Logger.debug(f"WebRTCConnection({self._peer_id}): media channel closed.")

    def _route_media_message(self, msg: dict) -> None:
        """Dispatch an incoming magpie-media channel message to video/audio callbacks.

        magpie-media is the fallback path when use_media_channels=True but RTP was
        not fully negotiated (e.g. connecting to a C++ peer).  Subscribers that
        registered for the topic via add_video_callback / add_audio_callback
        receive these frames.
        """
        if not isinstance(msg, dict):
            return
        kind = msg.get("kind")
        payload = msg.get("payload")
        if kind not in ("video", "audio") or not isinstance(payload, dict):
            return

        from luxai.magpie.frames.frame import Frame
        topic = msg.get("topic") or kind
        try:
            frame = Frame.from_dict(payload)
            if frame is None:
                Logger.warning(
                    f"WebRTCConnection({self._peer_id}): "
                    f"Frame.from_dict returned None for {kind} media frame (topic='{topic}')"
                )
                return
            with self._routing_lock:
                if kind == "video":
                    callbacks = list(self._video_callbacks.get(topic, []))
                else:
                    callbacks = list(self._audio_callbacks.get(topic, []))
            for cb in callbacks:
                try:
                    cb(frame, topic)
                except Exception as e:
                    Logger.warning(
                        f"WebRTCConnection({self._peer_id}): "
                        f"{kind} media callback error for '{topic}': {e}"
                    )
        except Exception as e:
            Logger.warning(
                f"WebRTCConnection({self._peer_id}): "
                f"{kind} media frame reconstruction error (topic='{topic}'): {e}"
            )

    def send_media_frame(self, msg: dict) -> None:
        """
        Thread-safe: serialize *msg* and send it on the magpie-media channel.

        Silently drops the message if the channel is not open.
        """
        if (self._closing or self._media_channel is None
                or self._media_channel.readyState != "open"):
            return
        try:
            payload = self._serializer.serialize(msg)
            self._loop.call_soon_threadsafe(self._media_channel.send, payload)
        except Exception as e:
            Logger.warning(f"WebRTCConnection({self._peer_id}): send_media_frame failed: {e}")

    # ------------------------------------------------------------------
    # Internal: signaling
    # ------------------------------------------------------------------

    def _send_signal(self, msg: dict) -> None:
        """Serialize and publish a signaling message (callable from any thread)."""
        try:
            payload = self._serializer.serialize(msg)
            self._signaler.publish(payload)
        except Exception as e:
            Logger.warning(
                f"WebRTCConnection({self._peer_id}): signal send error: {e}"
            )

    def _on_signal_message(self, payload_bytes: bytes) -> None:
        """
        Called by the signaling transport when a signaling message arrives.
        Dispatches to the asyncio loop.
        """
        try:
            msg = self._serializer.deserialize(payload_bytes)
        except Exception as e:
            Logger.warning(
                f"WebRTCConnection({self._peer_id}): "
                f"failed to deserialize signal message: {e}"
            )
            return

        if not isinstance(msg, dict) or "type" not in msg:
            return

        # Ignore our own messages
        if msg.get("peer_id") == self._peer_id:
            return

        if self._loop and not self._loop.is_closed():
            asyncio.run_coroutine_threadsafe(self._handle_signal(msg), self._loop)

    async def _handle_signal(self, msg: dict) -> None:
        """Process a signaling message inside the asyncio loop."""
        msg_type = msg.get("type")
        remote_peer_id = msg.get("peer_id", "")

        # ---- hello: remote peer announces presence ----
        if msg_type == "hello":
            if self._remote_peer_id is None:
                self._remote_peer_id = remote_peer_id
                Logger.debug(
                    f"WebRTCConnection({self._peer_id}): "
                    f"remote peer = {remote_peer_id}"
                )

            # Learn remote topics from every hello so that by the time role
            # is decided both sides can compute the full union.
            if self._use_media_channels:
                remote_audio = msg.get("audio_topics", [])
                remote_video = msg.get("video_topics", [])
                self._ensure_union_tracks(remote_audio, remote_video)

            if not self._role_decided:
                self._role_decided = True
                make_offer = _should_create_offer(
                    self._role,
                    msg.get("role", "mesh"),
                    self._peer_id,
                    remote_peer_id,
                )

                if make_offer:
                    # We become the offerer
                    Logger.debug(
                        f"WebRTCConnection({self._peer_id}): role = offer"
                    )
                    asyncio.ensure_future(self._create_offer())
                else:
                    Logger.debug(
                        f"WebRTCConnection({self._peer_id}): role = answer"
                    )
                    # Reply immediately so the offerer can detect us even if
                    # it subscribed after we stopped broadcasting hellos.
                    self._send_signal({
                        "type":         "hello",
                        "peer_id":      self._peer_id,
                        "audio_topics": self._audio_topics,
                        "video_topics": self._video_topics,
                    })

        # ---- offer: remote peer sent SDP offer ----
        elif msg_type == "offer":
            if self._remote_peer_id is None:
                self._remote_peer_id = remote_peer_id

            # The offer carries the full union topic lists computed by the offerer.
            self._remote_audio_topics = msg.get("audio_topics", [])
            self._remote_video_topics = msg.get("video_topics", [])
            self._audio_recv_idx = 0
            self._video_recv_idx = 0

            sdp = msg.get("sdp", "")
            if self._options.ice_transport_policy == "relay":
                sdp = _filter_remote_sdp_for_relay(sdp)
            Logger.debug(f"WebRTCConnection({self._peer_id}): received SDP offer.")

            # Ensure we have tracks for every topic in the union — some may be
            # new to us if the offerer has topics we didn't declare in options.
            if self._use_media_channels:
                self._ensure_union_tracks(
                    self._remote_audio_topics, self._remote_video_topics
                )

            # Add tracks for ALL union topics in the same order as the offer's
            # m-lines so aiortc's transceiver matching is unambiguous.
            for topic in self._remote_audio_topics:
                track = self._audio_tracks.get(topic)
                if track:
                    self._pc.addTrack(track)
            for topic in self._remote_video_topics:
                track = self._video_tracks.get(topic)
                if track:
                    self._pc.addTrack(track)

            await self._pc.setRemoteDescription(
                RTCSessionDescription(sdp=sdp, type="offer")
            )
            await self._flush_pending_ice()

            answer = await self._pc.createAnswer()
            if self._options.ice_transport_policy == "relay":
                await _gather_relay_only_candidates(self._pc)
            await self._pc.setLocalDescription(answer)

            # Echo the full union back so the offerer uses the same topic lists
            # for its own on_track index → topic mapping.
            self._send_signal({
                "type":         "answer",
                "peer_id":      self._peer_id,
                "sdp":          self._pc.localDescription.sdp,
                "audio_topics": self._remote_audio_topics,
                "video_topics": self._remote_video_topics,
            })
            Logger.debug(f"WebRTCConnection({self._peer_id}): SDP answer sent.")

        # ---- answer: remote peer sent SDP answer ----
        elif msg_type == "answer":
            # Store answerer's topic lists so on_track can map by index
            self._remote_audio_topics = msg.get("audio_topics", [])
            self._remote_video_topics = msg.get("video_topics", [])
            self._audio_recv_idx = 0
            self._video_recv_idx = 0

            sdp = msg.get("sdp", "")
            if self._options.ice_transport_policy == "relay":
                sdp = _filter_remote_sdp_for_relay(sdp)
            Logger.debug(f"WebRTCConnection({self._peer_id}): received SDP answer.")
            await self._pc.setRemoteDescription(
                RTCSessionDescription(sdp=sdp, type="answer")
            )
            await self._flush_pending_ice()

        # ---- candidate: trickle ICE candidate ----
        elif msg_type == "candidate":
            candidate_str = msg.get("candidate", "")
            sdp_mid = msg.get("sdpMid")
            sdp_mline_index = msg.get("sdpMLineIndex")

            if not candidate_str:
                return

            try:
                from aiortc.sdp import candidate_from_sdp
                # Strip optional "candidate:" prefix
                raw = candidate_str
                if raw.startswith("candidate:"):
                    raw = raw[len("candidate:"):]
                candidate = candidate_from_sdp(raw)
                candidate.sdpMid = sdp_mid
                candidate.sdpMLineIndex = sdp_mline_index

                if (
                    self._options.ice_transport_policy == "relay"
                    and not _is_public_ice_address(candidate.ip)
                ):
                    Logger.debug(
                        f"WebRTCConnection({self._peer_id}): ignored non-public "
                        f"remote ICE candidate {candidate.ip} in relay mode."
                    )
                    return

                if self._pc.remoteDescription is None:
                    # Buffer until remote description is set
                    self._pending_ice_candidates.append(candidate)
                else:
                    await self._pc.addIceCandidate(candidate)
            except Exception as e:
                Logger.warning(
                    f"WebRTCConnection({self._peer_id}): "
                    f"ICE candidate error: {e}"
                )

    async def _flush_pending_ice(self):
        """Add buffered ICE candidates now that the remote description is set."""
        for candidate in self._pending_ice_candidates:
            try:
                await self._pc.addIceCandidate(candidate)
            except Exception as e:
                Logger.warning(
                    f"WebRTCConnection({self._peer_id}): "
                    f"buffered ICE candidate error: {e}"
                )
        self._pending_ice_candidates.clear()


# Keep the historical import path while exposing the multi-peer manager.
from .multi_webrtc_connection import WebRTCConnection  # noqa: E402
