# SSH over WebRTC

MAGPIE can carry a standard OpenSSH connection over a reliable, ordered WebRTC
data channel. WebRTC supplies NAT traversal and peer-to-peer connectivity;
OpenSSH still supplies user and host authentication, encryption, terminal
semantics, forwarding, and file-transfer protocols. A TURN relay sees only
WebRTC-encrypted traffic containing the already encrypted SSH stream.

Use this transport alongside SSH over MQTT. WebRTC normally offers a more
direct, lower-latency path. MQTT over TLS or WebSockets can remain preferable
on networks that block UDP.

## Install

```bash
pip install "luxai-magpie[webrtc]"
```

The client machine needs the standard `ssh` executable. The remote machine
needs an SSH daemon reachable locally; it is never exposed publicly.

## Start the remote server

The WebRTC session identifies the remote node. With an authenticated MAGPIE
Cloud session:

```bash
magpie-ssh-server-webrtc QTTP000479 \
  --signaling https://cloud.example/private/signal \
  --http-headers @/etc/magpie/peer-headers.json \
  --ice-config auto
```

`peer-headers.json` contains the session-scoped peer key:

```json
{"Authorization":"Bearer mgp_REPLACE_ME"}
```

The default local target is `127.0.0.1:22`. Override it with `--sshd-host` or
`--sshd-port`. `--max-sessions` limits concurrent tunnels and defaults to 16.

The server uses WebRTC's `host` topology role. Each client's tunnel messages
are bound to the peer that originated them; bytes are never broadcast to other
clients in the same session.

## Connect directly

MAGPIE wraps the local OpenSSH executable:

```bash
magpie-ssh-webrtc \
  --signaling https://cloud.example/private/signal \
  --http-header "Authorization: Bearer mgp_REPLACE_ME" \
  --ice-config auto QTTP000479 -l qtrobot
```

MAGPIE options must appear before the node/session ID. OpenSSH options follow
it unchanged. Use `--` to separate a remote command:

```bash
magpie-ssh-webrtc \
  --signaling https://cloud.example/private/signal \
  --http-headers @headers.json --ice-config auto \
  QTTP000479 -p 22 -- uname -a
```

This explicit separator avoids interpreting OpenSSH options inside MAGPIE and
keeps the wrapper compatible with platform-specific and future SSH flags.

## Port forwarding

All OpenSSH forwarding modes work because MAGPIE provides a normal
ProxyCommand byte stream:

```bash
# Local forwarding
magpie-ssh-webrtc [MAGPIE_OPTIONS] QTTP000479 -L 8080:localhost:80 -N

# SOCKS proxy
magpie-ssh-webrtc [MAGPIE_OPTIONS] QTTP000479 -D 1080 -N

# Remote forwarding
magpie-ssh-webrtc [MAGPIE_OPTIONS] QTTP000479 -R 9000:localhost:9000 -N
```

## OpenSSH configuration

For `ssh`, `scp`, `rsync`, and VS Code Remote SSH, configure the tool directly
as a ProxyCommand. Keeping the key in a permission-restricted JSON file avoids
placing it in the SSH configuration:

```sshconfig
Host qtrobot-webrtc
    HostName QTTP000479
    User qtrobot
    ProxyCommand magpie-ssh-webrtc --proxy --signaling https://cloud.example/private/signal --http-headers @C:/secure/magpie-headers.json --ice-config auto %h
```

On Linux, use the appropriate absolute path to the header file. Then standard
tools need no MAGPIE-specific arguments:

```bash
ssh qtrobot-webrtc
scp local.txt qtrobot-webrtc:/tmp/
rsync -av ./data/ qtrobot-webrtc:/tmp/data/
```

VS Code Remote SSH uses the same host entry.

## Signaling alternatives

The SSH tools accept the same signaling and ICE options as other MAGPIE
WebRTC CLIs:

- HTTP(S), including repeatable `--http-header` and `--ice-config auto`.
- MQTT signaling through `--mqtt-params`.
- ZMQ signaling through `tcp://`, `--bind`, and `--zmq-multiplex`.
- Static or advanced WebRTC settings through `--webrtc-options JSON|@FILE`.

The SSH stream itself always travels over WebRTC, regardless of which
signaling transport is selected.

## Security and lifecycle

- MAGPIE Cloud authentication controls who may join the signaling session.
- OpenSSH authentication remains mandatory after the WebRTC tunnel opens.
- ProxyCommand diagnostics go to stderr, leaving stdout as a clean SSH stream.
- Explicit open, close, and peer-disconnect handling closes the local sshd
  socket when a tunnel disappears.
- Bounded WebRTC buffering prevents large `scp` or `rsync` transfers from
  growing memory indefinitely.
