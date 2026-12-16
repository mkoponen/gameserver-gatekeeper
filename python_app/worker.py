from __future__ import annotations
from pathlib import Path

import utils
import constants
import struct
import tempfile
from os import fdopen, fsync, rename, path, unlink, urandom, close
import contextlib
from time import monotonic
import asyncio
import logging
import logging.handlers
# noinspection protected-member
from multiprocessing.connection import Connection
import base64
import hashlib
from datetime import datetime
import multiprocessing
import socket

from exceptions import DispatcherTimeout
import config
import protocol

# Prefers /var/run if it can be written to, defaults to /tmp if not.
# Socket to leankeeper
_LEANKEEPER_SOCK = "/tmp/game_front.sock"
# Only connect to extranet through leankeeper
_ALLOW_RAW_EXTRANET = False

DEFERRED_MAX_BYTES   = 4 * 1024 * 1024   # global ceiling, bytes — pick deliberately
DEFERRED_MAX_PER_CID = 16                # per-cid, entry count

class DeferredBacklog:
    __slots__ = ("items", "nbytes")
    def __init__(self) -> None:
        self.items: list[tuple[bytes, float]] = []
        self.nbytes: int = 0

class ClientTimeout(Exception):
    pass

# For future, if mid-stream handoff is needed later
class HandoffSnapshot:
    __slots__ = ("state", "fd", "reader_buffer", "outbox")
    def __init__(self, state: bytes,
                 fd: int | None = None,
                 reader_buffer: bytes = b"",
                 outbox: list[bytes] | None = None):
        self.state = state
        self.fd = fd
        self.reader_buffer = reader_buffer
        self.outbox = outbox or []

class HandoffTransport:
    """Contract: transfers happen at a frame boundary. The sender must not
    transfer mid-frame. v1 trivially satisfies this because the new
    connection starts at byte zero."""
    @staticmethod
    async def send_state(cid: int, state: bytes, ctx: WorkerContext) -> None:
        write_handoff(cid, ctx.handoff_dir, state)

    @staticmethod
    async def recv_state(cid: int, ctx: WorkerContext, timeout: float = 2.0,) -> bytes | None:
        return await read_handoff(cid, ctx.handoff_dir, timeout)

    @staticmethod
    async def send_live_connection(cid: int, snap: HandoffSnapshot) -> None:
        raise NotImplementedError("mid-stream transfer not built in v1")

    @staticmethod
    async def recv_live_connection(cid: int, timeout: float = 2.0) -> HandoffSnapshot | None:
        raise NotImplementedError("mid-stream transfer not built in v1")

def encode_handoff(state: bytes) -> bytes:
    # v0: magic + version + raw state. Future versions append sections
    # before the payload; version gates the decoder.
    return constants.HANDOFF_MAGIC + struct.pack("!I", constants.HANDOFF_VERSION) + state

def decode_handoff(blob: bytes) -> bytes:
    if blob[:4] != constants.HANDOFF_MAGIC:
        raise ValueError("bad handoff magic")
    (version,) = struct.unpack("!I", blob[4:8])
    if version != 0:
        raise ValueError(f"unsupported handoff version {version}")
    return blob[8:]

def write_handoff(cid: int, dir_par: str, state: bytes) -> None:
    fd, tmp = tempfile.mkstemp(dir=dir_par, prefix=f"{cid:016x}.tmp.")
    try:
        with fdopen(fd, "wb") as f:
            f.write(encode_handoff(state))
            f.flush()
            fsync(f.fileno())
        rename(tmp, path.join(dir_par, f"{cid:016x}.ready"))
    except BaseException:
        with contextlib.suppress(FileNotFoundError):
            unlink(tmp)
        raise

async def read_handoff(cid: int, dir_par: str, timeout: float = 2.0) -> bytes | None:
    handoff_path = path.join(dir_par, f"{cid:016x}.ready")
    deadline = monotonic() + timeout
    while True:
        try:
            with open(handoff_path, "rb") as f:
                blob = f.read()
            with contextlib.suppress(FileNotFoundError):
                unlink(handoff_path)
            return decode_handoff(blob)
        except FileNotFoundError:
            if monotonic() >= deadline:
                return None
            await asyncio.sleep(0.005)


class WorkerContext:
    def __init__(self, worker_id: int, conn: Connection):
        self.worker_id = worker_id
        self.conn = conn
        
        # StreamReaders and StreamWriters to all connected front-end clients, and pending tasks
        self.client_writers: dict[int, asyncio.StreamWriter] = {}
        self.client_readers: dict[int, asyncio.StreamReader] = {}
        self.client_tasks: dict[int, asyncio.Task] = {}
        self.pending_reply: dict[int, asyncio.Future] = {}
        
        # incoming spontaneous logic messages that arrive for a cid whose
        # handshake has not completed yet; delivered once the writer is set. The float is monotonic time.
        # The outer tuple's second int is current total data for this cid.
        self.deferred_logic: dict[int, DeferredBacklog] = {}
        self._deferred_bytes: int = 0

        # Cids that have been transferred, and hence we can't generate the same cid as new.
        self.retired_cids: dict[int, int] = {}
        self.msg_len_limit = constants.INITIAL_MSG_LEN_LIMIT
        self.handoff_dir = utils.pick_temp_dir()
        self.disallow_drain_until: float = 0
        self.next_ping_at: float = monotonic() + constants.WS_PING_INTERVAL

    def add_deferred_logic(self, cid: int, data: bytes) -> None:
        b = self.deferred_logic.get(cid)
        if b is None:
            b = DeferredBacklog()
            self.deferred_logic[cid] = b
        b.items.append((data, monotonic()))
        b.nbytes += len(data)
        self._deferred_bytes += len(data)

    def deferred_logic_total_size(self) -> int:
        return self._deferred_bytes

    def pop_deferred_logic(self, cid: int) -> list[tuple[bytes, float]]:
        b = self.deferred_logic.pop(cid, None)
        if b is None:
            return []
        self._deferred_bytes -= b.nbytes
        return b.items

    def alloc_cid(self) -> int:
        worker_byte = self.worker_id & 0xFF
        while True:
            cid = (int.from_bytes(urandom(7), "big") << 8) | worker_byte
            # Randomize again if already exists. Unlikely in the EXTREME but done for correctness
            if cid not in self.client_writers and cid not in self.retired_cids:
                return cid

    async def ask(self, cid: int, payload: bytes, timeout: float = 5.0) -> bytes:
        """Send one command to the dispatcher and await its reply, keyed by cid."""
        if cid in self.pending_reply:
            raise RuntimeError(f"concurrent handshake for cid {cid}")
        fut = asyncio.get_running_loop().create_future()
        self.pending_reply[cid] = fut
        try:
            self.conn.send_bytes(payload)
            return await asyncio.wait_for(fut, timeout)
        except asyncio.TimeoutError:
            raise DispatcherTimeout(f"no reply for cid {cid} within {timeout}s") from None
        finally:
            self.pending_reply.pop(cid, None)

    def deliver_reply(self, cid: int, payload: bytes) -> None:
        fut = self.pending_reply.get(cid)
        if fut is not None and not fut.done():
            fut.set_result(payload)

    async def install_writer(self, cid: int, writer: asyncio.StreamWriter) -> None:
        writer.transport.set_write_buffer_limits(high=self.msg_len_limit * 3)
        self.client_writers[cid] = writer
        total_bytes = 0
        for entry in self.pop_deferred_logic(cid):
            payload = entry[0]
            data_to_send = build_ws_frame_from_bytes(payload)
            writer.write(data_to_send)
            total_bytes += len(data_to_send)
        if total_bytes > 2 * self.msg_len_limit:
            if writer.transport.get_write_buffer_size() > writer.transport.get_write_buffer_limits()[1]:
                return  # If already too much data, fail_if_slow will drop it
            # If here, the buffer didn't have too much data, but might after this write. Slow client handling could
            # create a DDoS strategy, having vast amounts of sockets in this stage, having all of them await drain, and
            # hence explode the coroutine memory consumption. So, we only allow this exception to our no-drain rule once
            # per second. Our strategy allows reasonable amounts of degradation to player experience during DDoS.
            now = monotonic()
            if self.disallow_drain_until < now:
                self.disallow_drain_until = now + 1.0
                with contextlib.suppress(Exception):
                    async with asyncio.timeout(0.5):
                        await writer.drain()

    def drop_cid(self, cid: int) -> asyncio.StreamWriter | None:
        writer = self.client_writers.pop(cid, None)
        self.client_readers.pop(cid, None)
        self.pop_deferred_logic(cid)
        return writer

async def serve_leankeeper(sock, ctx):
    loop = asyncio.get_running_loop()
    #peer = sock.getpeername()          # Real client address. Not currently needed.
    reader = asyncio.StreamReader(limit=65536)
    proto = asyncio.StreamReaderProtocol(reader)
    transport, _ = await loop.connect_accepted_socket(lambda: proto, sock)
    writer = asyncio.StreamWriter(transport, proto, reader, loop)
    await handle_client(reader, writer, ctx)

async def fail_if_slow(writer_par: asyncio.StreamWriter, cid_par: int, ctx: WorkerContext) -> bool:
    if writer_par.transport.get_write_buffer_size() > writer_par.transport.get_write_buffer_limits()[1]:
        writer_par.transport.abort()
        logging.warning(f"[W{ctx.worker_id}] client {cid_par} has write buffer over watermark. Drop.")
        ctx.drop_cid(cid_par)
        ctx.conn.send_bytes(utils.u8(constants.DISPATCHER_CMD_CLIENT_DISCONNECT) + utils.u64(cid_par) +
                            utils.u32(0))
        return False
    return True

# -- These two functions are standard boilerplate websocket stuff --

async def read_safely_until(reader: asyncio.StreamReader, terminator: bytes, ctx: WorkerContext) -> bytes | None:
    try:
        async with asyncio.timeout(5.0):
            data = await reader.readuntil(terminator)
            return data
    except asyncio.TimeoutError:
        logging.warning(f"[W{ctx.worker_id}] read timeout in worker")
    except asyncio.LimitOverrunError:
        logging.warning(f"[W{ctx.worker_id}] client sent too much data without expected terminator")

    return None

async def read_safely_exactly(reader: asyncio.StreamReader, num: int,
                              timeout: float | None = None) -> bytes | None:
    if timeout is None:
        timeout = 1.0 if num < 20 else 5.0
    try:
        async with asyncio.timeout(timeout):
            return await reader.readexactly(num)
    except asyncio.TimeoutError:
        logging.debug(f"readexactly({num}) timed out after {timeout}s")
        return None

def build_ws_frame(payload: bytes, opcode: int = 1) -> bytes:
    n = len(payload)
    header = bytearray([0x80 | (opcode & 0x0F)])   # FIN set; server frames are never masked
    if n < 126:
        header.append(n)
    elif n < 65536:
        header.append(126); header.extend(n.to_bytes(2, "big"))
    else:
        header.append(127); header.extend(n.to_bytes(8, "big"))
    return bytes(header) + payload

def build_ws_frame_from_bytes(payload: bytes) -> bytes:
    return build_ws_frame(payload, 1)

async def read_ws_frame(reader: asyncio.StreamReader, ctx: WorkerContext) -> tuple[int, bytes] | None:
    """Return (opcode, payload) or None on clean close."""

    header = await read_safely_exactly(reader, 2, timeout=constants.WS_IDLE_TIMEOUT)
    if header is None:
        return None
    fin = (header[0] & 0x80) != 0
    opcode = header[0] & 0x0F
    masked = (header[1] & 0x80) != 0
    n = header[1] & 0x7F

    if 126 > n > ctx.msg_len_limit:
        logging.warning(f"[W{ctx.worker_id}] too many bytes in websocket frame: {n}")
        return None
    elif n == 126:
        num_in_bytes = await read_safely_exactly(reader, 2)
        if num_in_bytes is None:
            return None
        n = int.from_bytes(num_in_bytes)
        if n > ctx.msg_len_limit:
            logging.warning(f"[W{ctx.worker_id}] too many bytes in websocket frame: {n}")
            return None
    elif n == 127:
        num_in_bytes = await read_safely_exactly(reader, 8)

        if num_in_bytes is None:
            return None
        n = int.from_bytes(num_in_bytes, "big")
        if n > ctx.msg_len_limit:
            logging.warning(f"[W{ctx.worker_id}] too many bytes in websocket frame: {n}")
            return None
    if opcode >= 8 and (not fin or n > 125):
        logging.warning(f"[W{ctx.worker_id}] malformed control frame: op={opcode} fin={fin} len={n}")
        return None
    if masked:
        bytes_from_socket = await read_safely_exactly(reader, 4)
        if bytes_from_socket is None:
            return None
        mask = bytes_from_socket
    else:
        mask = b"\x00\x00\x00\x00"

    body = await read_safely_exactly(reader, n)
    if body is None:
        return None
    if masked:
        m = (mask * (n // 4 + 1))[:n]
        body = (int.from_bytes(body, "big") ^ int.from_bytes(m, "big")).to_bytes(n, "big")
        # Optimization for this original line:
        # body = bytes(b ^ mask[j % 4] for j, b in enumerate(body))
    return opcode, body

async def handle_client(reader: asyncio.StreamReader,
                        writer: asyncio.StreamWriter,
                        ctx: WorkerContext) -> None:
    # Something is coming from the front-end
    cid: int | None = None
    writer.transport.set_write_buffer_limits(high=ctx.msg_len_limit*3)

    def parse_requested_cid(request_line: str) -> int | None:
        from urllib.parse import parse_qs, urlparse
        q = parse_qs(urlparse(request_line).query)
        vals = q.get("cid")
        if not vals:
            return None
        try:
            # Split by space, because the final get-parameter would come with some other stuff,
            # separated by a space
            v = int(vals[0].split(" ", 1)[0])
            return v if 0 <= v <= 0xFFFF_FFFF_FFFF_FFFF else None
        except (ValueError, TypeError):
            return None

    try:
        try:
            # Standard stuff for reading websockets, found in any tutorial.
            request = await read_safely_until(reader, b"\r\n\r\n", ctx)
            if request is None:
                return None
            lines = request.decode("utf-8", errors="ignore").split("\r\n")
            requested_cid = parse_requested_cid(lines[0])

            ws_key = next(
                (l.split(":", 1)[1].strip() for l in lines
                if l.lower().startswith("sec-websocket-key:")),
                None)
            if not ws_key:
                return None

            accept_key = base64.b64encode(
                hashlib.sha1((ws_key + config.WS_GUID).encode("utf-8")).digest()
            ).decode("utf-8")

            # From here, it's no longer standard stuff. We define the response to asking for a cid during handshake

            status = "NEW"
            session_state_from_handoff: bytes | None = None

            # The client is trying to resume. We don't just outright trust it, we ask the dispatcher. It may answer in
            # several different ways, obvious from the constant names.

            if requested_cid is not None:
                reply = await ctx.ask(
                    requested_cid,
                    utils.u8(constants.DISPATCHER_CMD_QUERYCID) + utils.u64(requested_cid))
                op = reply[0]
                if op == constants.DISPATCHER_RESPONSE_OK_SAME:
                    cid = int.from_bytes(reply[1:9], "big")
                    status = "RESUME"
                elif op == constants.DISPATCHER_RESPONSE_OK_RENEW:
                    cid = ctx.alloc_cid()
                    # Game logic needs to also know about this renewal. Warning suppression because PyCharm fails to
                    # notice that allow_cid cannot return a None, which it was worried about.
                    # noinspection bad-argument-type
                    ctx.conn.send_bytes(utils.u8(constants.DISPATCHER_CMD_SWITCH_CID) + utils.u64(requested_cid) +
                                        utils.u64(cid))
                    status = "NEW"
                elif op == constants.DISPATCHER_RESPONSE_OK_TRANSFER:
                    cid = int.from_bytes(reply[1:9], "big")
                    holder_id = reply[9]
                    logging.info("[W%d] cid=%d owned by worker %d; requesting handoff",
                         ctx.worker_id, requested_cid, holder_id)
                    claim_reply = await ctx.ask(
                        requested_cid,
                        utils.u8(constants.DISPATCHER_CMD_CLAIMCID) + utils.u64(requested_cid) + utils.u8(holder_id),
                        timeout=10.0)
                    if claim_reply[0] != constants.DISPATCHER_RESPONSE_TRANSFER_DONE:
                        logging.info(f"[W{ctx.worker_id}] transfer aborted for {requested_cid}")
                        return None
                    blob = await HandoffTransport.recv_state(requested_cid, ctx)
                    if blob is None:
                        logging.warning(f"[W{ctx.worker_id}] handoff file missing for {requested_cid}")
                        return None
                        
                    # Not currently put into any good use. Might eventually remove entirely.
                    session_state_from_handoff = blob
                    
                    cid = requested_cid
                    status = "RESUME"
                else:
                    logging.info(f"[W{ctx.worker_id}] dispatcher ABORT for {requested_cid}")
                    return None
            else:
                # Client didn't request resume. We assign it a new cid.
                cid = ctx.alloc_cid()
                if cid is not None:
                    ctx.conn.send_bytes(utils.u8(constants.DISPATCHER_CMD_STORECID) + utils.u64(cid))

            # From here on, cid is fixed and (for the transfer case) the
            # invariant cid & 0xFF == ctx.worker_id holds because the
            # dispatcher flipped its map before sending TRANSFER_DONE.
            assert cid is not None
            if session_state_from_handoff:
                ctx.conn.send_bytes(
                    utils.u8(constants.DISPATCHER_CMD_INSTALL_STATE) + utils.u64(cid) +
                    utils.u32(len(session_state_from_handoff)) + session_state_from_handoff)

            await ctx.install_writer(cid, writer)

            # -- Standard websocket stuff --

            response = (
                "HTTP/1.1 101 Switching Protocols\r\n"
                "Upgrade: websocket\r\n"
                "Connection: Upgrade\r\n"
                f"Sec-WebSocket-Accept: {accept_key}\r\n\r\n"
                )
            writer.write(response.encode("utf-8"))
            writer.write(build_ws_frame_from_bytes(f"CID|{cid}|{status}".encode("utf-8")))
            if not await fail_if_slow(writer, cid, ctx):
                return None

            logging.info(f"[W{ctx.worker_id}] conn {status} cid={cid}")

            last_pong = 0.0
            while True:
                frame = await read_ws_frame(reader, ctx)
                if frame is None:
                    # Some kind of an error. Quit handling this client.
                    ctx.drop_cid(cid)
                    ctx.conn.send_bytes(utils.u8(constants.DISPATCHER_CMD_CLIENT_DISCONNECT) + utils.u64(cid) +
                                        utils.u32(0))
                    break
                opcode, body = frame

                if opcode == 8:  # close: echo, then tear down
                    with contextlib.suppress(Exception):
                        writer.write(build_ws_frame(body[:2], 8))
                    ctx.drop_cid(cid)
                    ctx.conn.send_bytes(utils.u8(constants.DISPATCHER_CMD_CLIENT_DISCONNECT) +
                                        utils.u64(cid) + utils.u32(0))
                    break

                if opcode == 9:  # ping -> pong, payload echoed
                    now = monotonic()
                    if now - last_pong >= constants.WS_PONG_MIN_GAP:
                        last_pong = now
                        writer.write(build_ws_frame(body, 10))
                        if not await fail_if_slow(writer, cid, ctx):
                            return None
                    continue

                if opcode == 10:  # pong: liveness only, never forwarded
                    continue

                if opcode not in (1, 2):
                    continue

                # traffic layer is protocol-agnostic: forward cid + bytes

                msg_len = len(body)
                if msg_len > ctx.msg_len_limit:
                    logging.warning(f"[W{ctx.worker_id}] too long message from client: {msg_len} bytes")
                    continue

                ctx.conn.send_bytes(
                    utils.u8(constants.DISPATCHER_CMD_TOLOGIC) + utils.u64(cid) +
                    utils.u32(msg_len) + body)

        except DispatcherTimeout as e:
            logging.info(f"[W{ctx.worker_id}] handshake aborted: {e!r}")
            return None
        except (asyncio.IncompleteReadError, ConnectionResetError, EOFError) as e:
            logging.info(f"[W{ctx.worker_id}] client disconnected: {e!r}")
            if cid is not None:
                ctx.conn.send_bytes(utils.u8(constants.DISPATCHER_CMD_CLIENT_DISCONNECT) + utils.u64(cid) +
                                    utils.u32(0))
            else:
                logging.warning(f"[W{ctx.worker_id}] cid was None in disconnect")
            return None
    finally:
        if cid is not None:
            ctx.drop_cid(cid)
        with contextlib.suppress(Exception):
            writer.close()
            await writer.wait_closed()

async def handle_periodic_tasks(ctx: WorkerContext) -> None:
    while True:
        ts_now = int(datetime.today().timestamp())

        # We keep a retired cid for 3 hours
        ctx.retired_cids = {k: v for k, v in ctx.retired_cids.items() if v+3*60*60 > ts_now}

        # If it looks like we're in a livelock situation (like busyloop, but harder to detect) we may see it
        # from sleep taking way too long. If it does, we merely don't send the heartbeat. If it happens many
        # enough times in a row, the dispatcher will take appropriate action. This process doesn't need to
        # worry about what it might be.
        t0 = monotonic()
        await asyncio.sleep(0.1)
        elapsed = monotonic() - t0

        if elapsed <= 0.4:
            logging.debug(f"[W{ctx.worker_id}] sent heartbeat")
            ctx.conn.send_bytes(utils.u8(constants.DISPATCHER_CMD_HEARTBEAT))
        else:
            logging.warning(f"[W{ctx.worker_id}] skip heartbeat because system too slow")

        kept: dict[int, DeferredBacklog] = {}
        for cid, b in ctx.deferred_logic.items():
            b.items = [e for e in b.items if e[1] + 20 > t0]
            if b.items:
                b.nbytes = sum(len(p) for p, _ in b.items)
                kept[cid] = b
        ctx.deferred_logic = kept
        ctx._deferred_bytes = sum(b.nbytes for b in kept.values())

        if t0 >= ctx.next_ping_at:
            ctx.next_ping_at = t0 + constants.WS_PING_INTERVAL
            ping = build_ws_frame(b"", 9)
            # copy: fail_if_slow mutates the dict
            for cid_key, w in list(ctx.client_writers.items()):
                w.write(ping)
                await fail_if_slow(w, cid_key, ctx)

        await asyncio.sleep(5)

async def handle_worker_conn(ctx: WorkerContext) -> None:
    loop = asyncio.get_running_loop()

    def blocking_recv() -> bytes:
        return ctx.conn.recv_bytes()

    try:
        while True:
            data = await loop.run_in_executor(None, blocking_recv)
            cmd_id = data[0]

            if cmd_id == constants.DISPATCHER_CMD_HANDOFF_REQUEST:
                cid = int.from_bytes(data[1:9], "big")
                # Holder side. UDP-like model: we do not transfer any in-flight bytes; the acceptor will resync from
                # game logic.
                writer = ctx.drop_cid(cid)
                if writer is not None:
                    with contextlib.suppress(Exception):
                        writer.write(build_ws_frame_from_bytes(b""))  # close frame
                        writer.close()
                        await writer.wait_closed()

                # Session state is produced by the game-logic side. The traffic layer treats it as an opaque blob.
                # Replace `ctx.collect_session_state(cid)` with whatever call your game-logic interface exposes; in the
                # v1 "UDP-like" model the blob may be empty and game logic will resync by pushing a full snapshot after
                # the transfer completes.
                blob = await ctx.collect_session_state(cid) if hasattr(ctx, "collect_session_state") else b""
                ctx.retired_cids[cid] = int(datetime.today().timestamp())
                await HandoffTransport.send_state(cid, blob, ctx)
                ctx.conn.send_bytes(utils.u8(constants.DISPATCHER_CMD_HANDOFF_DONE) + utils.u64(cid))

            elif cmd_id == protocol.PROTO_TO_CLIENT:
                cid = int.from_bytes(data[1:9], "big")
                payload = data[9:]
                writer = ctx.client_writers.get(cid)
                if writer is None:
                    # handshake not done yet (or transfer in progress)
                    b = ctx.deferred_logic.get(cid)
                    if (ctx.deferred_logic_total_size() > DEFERRED_MAX_BYTES
                            or (b is not None and len(b.items) >= DEFERRED_MAX_PER_CID)):
                        continue
                    ctx.add_deferred_logic(cid, payload)
                    continue
                writer.write(build_ws_frame_from_bytes(payload))
                await fail_if_slow(writer, cid, ctx)

            elif cmd_id == constants.WORKER_INVALIDATE_ALL_CIDS:
                logging.info("Invalidating all cids")
                # Because we're modifying the dict, must copy to list
                for cid in list(ctx.client_writers.keys()):
                    ctx.client_writers[cid].transport.abort()
                    ctx.drop_cid(cid)
                ctx.deferred_logic.clear()
                ctx._deferred_bytes = 0

            elif cmd_id == protocol.PROTO_SET_MSG_CAP:
                if len(data) < 5:
                    logging.warning(f"Too little data from dispatcher in PROTO_SET_MSG_CAP: {len(data)}B")
                    continue
                ctx.msg_len_limit = int.from_bytes(data[1:5], "big", signed=False)
                logging.info(f"Setting new message size cap of {ctx.msg_len_limit}B")
                for writer in ctx.client_writers.values():
                    writer.transport.set_write_buffer_limits(high=ctx.msg_len_limit * 3)

            elif cmd_id >= 0xe0:
                # a reply for some handshake: cid follows in bytes 1..9
                cid = int.from_bytes(data[1:9], "big")
                ctx.deliver_reply(cid, data)

            else:
                logging.warning(f"[W{ctx.worker_id}] unknown dispatcher cmd {cmd_id:#x}")

    except (EOFError, ConnectionResetError, OSError):
        raise


async def leankeeper_task(ctx: WorkerContext) -> None:    
    # Listen to the leankeeper binary through its domain socket
    _path = Path(_LEANKEEPER_SOCK)
    if not _path.exists():
        logging.warning("Leankeeper socket not found, waiting for it to appear")
    while not _path.exists():
        await asyncio.sleep(0.5)
    
    ch = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    ch.connect(_LEANKEEPER_SOCK)
    ch.send(bytes([ctx.worker_id]))  # registration: one byte
    ch.setblocking(False)
    loop = asyncio.get_running_loop()
    stop_event = asyncio.Event()

    def on_read():
        while True:
            try:
                data, fds, flags, _ = socket.recv_fds(ch, 64, 1)
            except BlockingIOError:
                return

            if not data:
                logging.info(f"worker {ctx.worker_id} closed leankeeper connection")
                stop_event.set()
                return

            if not fds or (flags & socket.MSG_CTRUNC):
                for fd in fds:
                    close(fd)  # never leak a truncated fd
                continue

            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM, fileno=fds[0])
            s.setblocking(False)
            asyncio.create_task(serve_leankeeper(s, ctx))

    loop.add_reader(ch.fileno(), on_read)
    logging.debug(f"worker {ctx.worker_id} registered to leankeeper")

    try:
        # Waits until leankeeper disconnects or the task is cancelled (CancelledError)
        await stop_event.wait()
    finally:        
        loop.remove_reader(ch.fileno())
        ch.close()


async def worker_loop(worker_id: int, host: str | None, port: int,
                      conn: Connection, log_queue: multiprocessing.Queue, msg_len_par: int) -> None:
    # Main "loop" of the worker (looping happens inside gather, so there is no "while")
    ctx = WorkerContext(worker_id, conn)
    server = None
    if host is not None:
        # host is usually none, which means we only listen to extranet through leankeeper
        server = await asyncio.start_server(
            lambda r, w: handle_client(r, w, ctx),
            host=host, port=port, reuse_port=True,
        )
    # Handler for the connection to dispatcher
    worker_task = asyncio.create_task(handle_worker_conn(ctx))

    root = logging.getLogger()
    root.addHandler(logging.handlers.QueueHandler(log_queue))
    root.setLevel(logging.INFO)
    logging.info(f"[W{worker_id}] listening on {port}")
    ctx.msg_len_limit = msg_len_par
    logging.debug(f"[W{worker_id}] logic message limit is {ctx.msg_len_limit}B")

    # Heartbeat and all cleanup
    periodic_task = asyncio.create_task(handle_periodic_tasks(ctx))

    if server is not None:
        async with server:
            await asyncio.gather(server.serve_forever(), worker_task, periodic_task, leankeeper_task(ctx))
    else:
        # Skip the direct-to-extranet handler
        await asyncio.gather(worker_task, periodic_task, leankeeper_task(ctx))

def start_worker_process(worker_id: int, host: str | None, port: int,
                         conn: Connection, log_queue: multiprocessing.Queue, msg_len_par: int) -> None:
    try:
        utils.tune_process(19, None)
        asyncio.run(worker_loop(worker_id, host, port, conn, log_queue, msg_len_par))
    except (KeyboardInterrupt, ConnectionResetError, EOFError):
        pass

if __name__ == "__main__":
    print("This is a helper module")
