# My_Mini_RPC wire protocol

This document is the normative description of the My_Mini_RPC binary frame format and
its compatibility policy. It exists so that a change to the wire format can be
evaluated against a written rule instead of "it still compiles".

## Frame layout

```
 offset  size  field
 ------  ----  ---------------------
      0     4  magic = "NBRP" (0x4E 0x42 0x52 0x50)
      4     1  version
      5     1  frame_type
      6     2  flags
      8     8  request_id
     16     4  metadata_length
     20     4  payload_length
     24     8  reserved (must be zero)
 ------  ----
     32      header, then metadata_length bytes of metadata, then payload_length bytes
```

All multi-byte integers are big-endian (network byte order). The header is exactly
32 bytes and is **not** a C struct: `WireHeader` in `wire_protocol.h` is a parsed
view, and `RpcCodec` reads/writes every field individually so that padding and
alignment never reach the wire.

### Frame types

| value | name      | direction          | request_id | purpose |
| ----: | --------- | ------------------ | ---------- | ------- |
|     1 | REQUEST   | client -> server   | non-zero   | invoke a method |
|     2 | RESPONSE  | server -> client   | non-zero   | reply to a REQUEST |
|     3 | CANCEL    | client -> server   | non-zero   | cooperative cancellation of an in-flight REQUEST |
|     4 | PING      | either             | zero       | heartbeat probe |
|     5 | PONG      | either             | zero       | heartbeat reply |
|     6 | GOAWAY    | server -> client   | zero       | graceful drain notice; no new requests will be accepted on this connection |

`request_id` multiplexes calls on one connection. A REQUEST and its RESPONSE share
the same id. PING/PONG/GOAWAY carry no application payload and must have
`request_id == 0`; a non-zero id on those types is a protocol error.

### GOAWAY and graceful drain

GOAWAY is a well-formed V1 frame with empty metadata and payload. It is advisory:
it tells the client that the server has begun draining and will not **accept** new
requests on this connection, while RESPONSEs for requests the server already
accepted may still arrive.

Server side (`RpcServer::startDrain()` / `drain(timeout)`):

1. Stop accepting new TCP connections (`TcpServer::stopAccepting()`).
2. Send GOAWAY on every live connection.
3. A REQUEST that arrives after GOAWAY is not dispatched to a handler; the server
   replies with a RESPONSE carrying `kUnavailable` and the message
   `Server is draining and not accepting new requests`. This is an application
   error, not a protocol error, so the connection stays open long enough for the
   client to read it.
4. In-flight calls run to completion; once `activeCallCount()` reaches zero the
   server half-closes each idle connection (`shutdown(SHUT_WR)`), after all queued
   RESPONSEs, and waits for peers to close.
5. If the drain timeout expires first, remaining handlers are cancelled
   cooperatively (cancellation token + deadline timer) and the remaining
   connections are force-closed. `DrainReport` reports whether the drain
   completed cleanly and how many calls/connections were left at timeout.

Client side (`RpcChannel`):

- Receiving GOAWAY marks the channel **draining** (`RpcChannel::draining()`) but
  keeps the socket open so in-flight RESPONSEs are still delivered.
- New synchronous `call()`s fail immediately with `kUnavailable`
  (`RPC connection is draining (server sent GOAWAY)`) instead of waiting for the
  server to close.
- A new asynchronous attempt on a draining channel is treated as a transport-layer
  failure, so an idempotent call configured with retry options can be re-sent on a
  fresh connection; non-idempotent calls fail fast.
- `RpcConnectionPool::selectLeastInflightLocked()` skips draining slots and opens a
  replacement connection when needed.
- `connect()`, `disconnect()`, or a matching connection-state transition clears
  the draining flag.

GOAWAY is an optional frame type: a V1 peer that does not understand frame type 6
rejects it as unknown and closes the connection, which is the versioning policy
below. It carries no payload (no last-stream-id, no retry-after hint).

### Flags

V1 defines no flags. `kSupportedFlagsMask == 0`, so any non-zero `flags` field is
rejected by both encoder and decoder. Flags are version-gated: a flag is legal only
if its bit is in the mask of the frame's `version`.

### Limits

Default `CodecLimits`: metadata 64 KiB, payload 16 MiB, buffered input 32 MiB.
A frame whose declared lengths exceed these limits is rejected before any
allocation proportional to the declared size, so a hostile peer cannot make the
receiver allocate unbounded memory by sending a 4 GiB `payload_length`.

## Error handling

A decode error (bad magic, unsupported version, unknown frame type, non-zero
reserved, non-zero flags, request_id rule violation, length over limit) is fatal
for the connection:

- `RpcServer::onMessage` logs and `forceClose()`s the connection.
- `RpcChannel::onMessage` fails every pending call with the decoder's `Status`
  (usually `kProtocolError` or `kResourceExhausted`) and `forceClose()`s.
- `RpcChannel::handleFrame` additionally treats a well-encoded frame of the wrong
  *type* for the client role (anything other than RESPONSE/PONG/GOAWAY) the same
  way: fail all pending with `kProtocolError` and close. GOAWAY is valid on the
  client role and switches the channel into draining mode instead (see above).
  Reusing a connection after the peer has demonstrated it is not speaking the
  client side of the protocol would be a silent-corruption risk.
- `RpcServer::handleFrame` treats a well-encoded frame of the wrong *type* for
  the server role (anything other than REQUEST/CANCEL/PING) the same way: log
  and `forceClose()`, without sending a RESPONSE.

Both sides are symmetric on purpose: a connection that has produced one
uninterpretable or role-inappropriate frame is not trusted with another.

## Version negotiation policy

`version` is one byte. The range a build accepts is
`[kMinSupportedProtocolVersion, kMaxSupportedProtocolVersion]`, currently `1..1`.
The encoder writes `kCurrentProtocolVersion == kMaxSupportedProtocolVersion`.

Rules:

1. **Receivers reject out-of-range versions before touching anything else.** The
   error message includes the observed version and the supported range so that a
   mismatch is diagnosable from one log line.
2. **There is no handshake round-trip in V1.** Negotiation is implicit: a sender
   emits its highest version and a receiver that cannot parse it closes the
   connection. This is the same model HTTP/2 uses for its protocol-identification
   preface, and it is sufficient while the header layout is stable.
3. **What does NOT bump the version:** adding an optional frame type or an optional
   flag that old receivers can safely ignore or reject per-frame. A V1 receiver
   that sees an unknown frame type closes the connection, which is the correct
   outcome for a peer that must not silently skip something it does not understand.
   If a future change needs "old receiver keeps the connection but skips the
   frame", that is a new flag bit and still not a version bump.
4. **What DOES bump the version:** any change to the fixed header layout, to the
   meaning of an existing frame type, or to the request_id rules.
5. **Rolling upgrade:** when `kMaxSupportedProtocolVersion` becomes 2, the range
   widens to `1..2`, old peers keep sending 1 and are understood, new peers send 2
   to peers known to accept it. Because there is no handshake, "known to accept"
   must come from configuration (service discovery metadata) rather than probing;
   probing would cost a failed connection per unknown peer.

### Why not a SETTINGS/handshake frame

gRPC-over-HTTP/2 needs a settings exchange because it multiplexes several
configurable dimensions (window size, max frame size, header table). My_Mini_RPC V1
has no such knobs on the wire; a handshake would add a round-trip before the first
request for no negotiated parameter. GOAWAY is already carried as an optional V1
frame type under rule 3 above. If a future version adds flow-control credits or
negotiated parameters, a HELLO frame would be needed and rule 4 says that
introduction itself bumps the version.

## Reserved field

`reserved` is 8 bytes and must be zero. It exists so that a future version can
add a header field without moving `metadata_length`/`payload_length`. A V1
receiver rejects non-zero `reserved`; a V2 receiver may interpret it.

## References

- `My_Mini_RPC/include/mmrpc/rpc/wire_protocol.h` - constants and parsed header struct
- `My_Mini_RPC/src/rpc/rpc_codec.cpp` - encoder/decoder and all validation rules
- `My_Mini_RPC/tests/rpc_codec_test.cpp`, `rpc_codec_error_test.cpp` - unit coverage
- `My_Mini_RPC/tests/rpc_integration_test.cpp` section 13 - end-to-end version rejection
  and wrong-frame-type disconnect over a real socket
- RFC 7540 section 3.5 (HTTP/2 protocol identification) and RFC 9113 section 3.4 -
  the "sender emits, receiver rejects" negotiation model
