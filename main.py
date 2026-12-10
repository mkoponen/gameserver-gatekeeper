# type: ignore[unreachable-code]
import asyncio
#import array
import base64
import contextlib
import hashlib
#import logging
import logging.handlers
#import json
#import multiprocessing
import os
#import socket
import struct
import tempfile
from asyncio import StreamWriter

# noinspection protected-member
from multiprocessing.connection import Connection
from time import monotonic
from typing import Any

import logging
import logging.handlers
import multiprocessing
import json
from queue import Empty

def listener_process(queue):
    root = logging.getLogger()
    handler = logging.StreamHandler()

    # Or RotatingFileHandler for disk
    # handler = logging.handlers.RotatingFileHandler('game.log', maxBytes=10*1024*1024, backupCount=5)

    class JsonFormatter(logging.Formatter):
        def format(self, record: logging.LogRecord):  # type: ignore[shadowing-names]
            return json.dumps({
                "ts": self.formatTime(record),
                "level": record.levelname,
                "logger": record.name,
                "process": record.processName,
                "msg": record.getMessage(),
            })

    handler.setFormatter(JsonFormatter())
    root.addHandler(handler)
    root.setLevel(logging.INFO)

    try:
        while True:
            try:
                record = queue.get(timeout=0.5)
            except Empty:
                continue
            if record is None:
                break
            root.handle(record)
    except KeyboardInterrupt:
        pass
    finally:
        handler.flush()
        handler.close()

# Note that all numbers represented in bytes are big-endian even if the comment doesn't mention it.

PUBLIC_PORT = 19132
LOGIC_PORT = 9000
WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
MESSAGE_TTL = 30.0

RING_SLOTS = 1024
SLOT_FORMAT = "<d24sH222s"
SLOT_SIZE = struct.calcsize(SLOT_FORMAT)
HEADER_SIZE = 4
TOTAL_SHM_SIZE = HEADER_SIZE + (RING_SLOTS * SLOT_SIZE)

# dispatcher -> worker
DISPATCHER_RESPONSE_ABORT          = 0x10
DISPATCHER_RESPONSE_OK_SAME        = 0x11
DISPATCHER_RESPONSE_OK_RENEW       = 0x12
DISPATCHER_RESPONSE_OK_TRANSFER    = 0x13   # holder_worker_id(1)
DISPATCHER_RESPONSE_TRANSFER_DONE  = 0x14   # cid(8)

DISPATCHER_CMD_QUERYCID = 0x00
DISPATCHER_CMD_STORECID = 0x01
DISPATCHER_CMD_TOLOGIC = 0x02
DISPATCHER_CMD_CLAIMCID  = 0x03   # cid(8) + holder_worker_id(1)
DISPATCHER_CMD_HANDOFF_DONE = 0x04   # cid(8)
DISPATCHER_CMD_HANDOFF_REQUEST = 0x05   # cid(8) + requester_worker_id(1)
DISPATCHER_CMD_INSTALL_STATE = 0x06

# Protocol-level opcodes (traffic layer <-> game logic, stable contract)
PROTO_TO_CLIENT   = 0x00   # traffic -> logic -> client payload
PROTO_INSTALL_STATE = 0x01 # traffic -> logic: install session state blob

# base64 encoded bytes until \n
GAMELOGIC_MSG_TO_CLIENT = 0x00
WORKER_INVALIDATE_ALL_CIDS = 0x01

class DispatcherTimeout(Exception):
    pass

_INTERNAL_TO_PROTO = {
    DISPATCHER_CMD_TOLOGIC:       PROTO_TO_CLIENT,
    DISPATCHER_CMD_INSTALL_STATE: PROTO_INSTALL_STATE,
}

def to_logic_cmd_id(internal_cmd: int) -> int:
    return _INTERNAL_TO_PROTO[internal_cmd]

# ---------------------------------------------------------------------------
# Handoff storage (session-state blob only — never socket, never buffers)
# ---------------------------------------------------------------------------
def _pick_temp_dir() -> str:
    for base in ("/var/run", "/tmp"):
        candidate = os.path.join(base, "game_engine")
        try:
            os.makedirs(candidate, exist_ok=True)
            test = os.path.join(candidate, ".wtest")
            with open(test, "w") as f:
                f.write("x")
            os.unlink(test)
            return candidate
        except OSError:
            continue
    raise RuntimeError("No writable temp directory")

HANDOFF_DIR = _pick_temp_dir()
UDS_PATH = _pick_temp_dir() + "/game_engine_ipc.sock"
HANDOFF_MAGIC = b"HOF1"
HANDOFF_VERSION = 0

#game_logic_writer: StreamWriter | None = None
#client_writers = {}

def encode_handoff(state: bytes) -> bytes:
    # v0: magic + version + raw state. Future versions append sections
    # before the payload; version gates the decoder.
    return HANDOFF_MAGIC + struct.pack("!I", HANDOFF_VERSION) + state

def decode_handoff(blob: bytes) -> bytes:
    if blob[:4] != HANDOFF_MAGIC:
        raise ValueError("bad handoff magic")
    (version,) = struct.unpack("!I", blob[4:8])
    if version != 0:
        raise ValueError(f"unsupported handoff version {version}")
    return blob[8:]

def write_handoff(cid: int, state: bytes) -> None:
    fd, tmp = tempfile.mkstemp(dir=HANDOFF_DIR, prefix=f"{cid:016x}.tmp.")
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(encode_handoff(state))
            f.flush()
            os.fsync(f.fileno())
        os.rename(tmp, os.path.join(HANDOFF_DIR, f"{cid:016x}.ready"))
    except BaseException:
        with contextlib.suppress(FileNotFoundError):
            os.unlink(tmp)
        raise

async def read_handoff(cid: int, timeout: float = 2.0) -> bytes | None:
    path = os.path.join(HANDOFF_DIR, f"{cid:016x}.ready")
    deadline = monotonic() + timeout
    while True:
        try:
            with open(path, "rb") as f:
                blob = f.read()
            with contextlib.suppress(FileNotFoundError):
                os.unlink(path)
            return decode_handoff(blob)
        except FileNotFoundError:
            if monotonic() >= deadline:
                return None
            await asyncio.sleep(0.005)

def get_target_worker_count() -> int:
    """
    Calculates workers: Physical cores - 1.
    Fallback: Logical cores - 2.
    """
    physical_cores = None

    # Attempt native Linux physical core detection. Warning suppressed because this is purely a nice-to-have feature
    # that we choose not to do if ANYTHING goes wrong.
    # noinspection broad-exception
    try:
        core_ids = set()
        for entry in os.scandir('/sys/devices/system/cpu'):
            if entry.name.startswith('cpu') and entry.name[3:].isdigit():
                try:
                    with open(os.path.join(entry.path, 'topology/core_id')) as f:
                        core_ids.add(int(f.read().strip()))
                except (FileNotFoundError, ValueError, PermissionError):
                    pass
        if core_ids:
            physical_cores = len(core_ids)
    except Exception:
        pass

    if physical_cores is not None:
        # Leave one physical core untouched for the Game Engine
        return max(1, physical_cores - 1)
    else:
        # Fallback: assume 2 logical per physical, minus 2 logical cores
        logical = os.process_cpu_count() or os.cpu_count() or 4
        return max(1, logical - 2)


def get_reserved_core_ids() -> set[int]:
    """Identifies the logical threads belonging to the untouched physical core."""
    # In a real implementation, you'd map the last physical core_id
    # to its logical thread IDs (e.g., cpu6 and cpu7) via /sys/.../topology/thread_siblings_list
    # For brevity, we return a placeholder set of logical CPU IDs.
    all_cpus = sorted(list(os.sched_getaffinity(0)))
    return {all_cpus[-1]}  # Example: pinning to the last logical core

# ---------------------------------------------------------------------------
# The seam for future mid-stream transfer.
#
# v1 only moves session state. quiesce() returns no fd and no buffers,
# so no mid-stream transfer can ever happen, so `cid & 0xFF == worker_id`
# holds at every moment (except inside the inert file-handoff window).
# When mid-stream SCM_RIGHTS is added, only this class and the holder's
# HANDOFF_REQUEST handler change; the rest of the pipeline does not.
# ---------------------------------------------------------------------------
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
    async def send_state(cid: int, state: bytes) -> None:
        write_handoff(cid, state)

    @staticmethod
    async def recv_state(cid: int, timeout: float = 2.0) -> bytes | None:
        return await read_handoff(cid, timeout)

    @staticmethod
    async def send_live_connection(cid: int, snap: HandoffSnapshot) -> None:
        raise NotImplementedError("mid-stream transfer not built in v1")

    @staticmethod
    async def recv_live_connection(cid: int, timeout: float = 2.0) -> HandoffSnapshot | None:
        raise NotImplementedError("mid-stream transfer not built in v1")

# ---------------------------------------------------------------------------
# Envelope builders
# ---------------------------------------------------------------------------
def _u8(x: int) -> bytes: return int(x).to_bytes(1, "big", signed=False)
def _u32(x: int) -> bytes: return int(x).to_bytes(4, "big", signed=False)
def _u64(x: int) -> bytes: return int(x).to_bytes(8, "big", signed=False)

#def build_ws_frame_from_bytes(payload: bytes) -> bytes:
#    n = len(payload)
#    header = bytearray([0x81])
#    if n < 126:
#        header.append(n)
#    elif n < 65536:
#        header.append(126); header.extend(n.to_bytes(2, "big"))
#    else:
#        header.append(127); header.extend(n.to_bytes(8, "big"))
#    return bytes(header) + payload

# ---------------------------------------------------------------------------
# Dispatcher
# ---------------------------------------------------------------------------
async def dispatcher_loop(dispatcher_conns: dict[int, Connection],
                          _cid_to_worker: dict[int, int], ctl) -> None:
    game_logic_writer: StreamWriter | None = None
    # cid -> acceptor worker id, recorded at CLAIMCID and consumed at HANDOFF_DONE
    pending_transfer: dict[int, int] = {}

    async def ctl_reader():
        loop = asyncio.get_running_loop()
        while True:
            _msg = await loop.run_in_executor(None, ctl.recv)
            if _msg[0] == "new_conn":
                _, _wid, new_conn = _msg
                dispatcher_conns[_wid] = new_conn
                conn_tasks.append(asyncio.create_task(conn_reader(_wid, new_conn, queue)))
            elif _msg[0] == "shutdown":
                break

    def handle_game_logic_exit():
        logging.warning(f"Game logic died, invalidating all cids")
        _cid_to_worker.clear()
        for worker in dispatcher_conns.values():
            worker.send_bytes(_u8(WORKER_INVALIDATE_ALL_CIDS))
        pending_transfer.clear()
        nonlocal game_logic_writer
        game_logic_writer = None

    async def handle_logic_connection(reader: asyncio.StreamReader,
                                      writer: asyncio.StreamWriter) -> None:
        nonlocal game_logic_writer
        game_logic_writer = writer
        try:
            while True:
                line = await reader.readline()
                if not line:
                    handle_game_logic_exit()
                    break
                if len(line) < 9:
                    continue
                cid_bytes = line[0:8]
                cid = int.from_bytes(cid_bytes, "big")
                cmd_id = line[8]
                body = line[9:].strip()
                if cid not in _cid_to_worker:
                    logging.warning(f"[D] logic -> unknown cid {cid}")
                    continue
                if cmd_id == GAMELOGIC_MSG_TO_CLIENT:
                    _payload = base64.b64decode(body)
                    worker_id = _cid_to_worker[cid]
                    dispatcher_conns[worker_id].send_bytes(
                        _u8(GAMELOGIC_MSG_TO_CLIENT) + cid_bytes + _payload)

        except (ConnectionResetError, asyncio.CancelledError, EOFError):
            handle_game_logic_exit()
        finally:
            if game_logic_writer is writer:
                game_logic_writer = None
            writer.close()
            with contextlib.suppress(Exception):
                await writer.wait_closed()


    async def read_from_conn(conn: Connection) -> bytes:
        loop = asyncio.get_running_loop()
        ev = asyncio.Event()
        loop.add_reader(conn.fileno(), ev.set)
        try:
            if not conn.poll():
                await ev.wait()
            return conn.recv_bytes()
        finally:
            loop.remove_reader(conn.fileno())

    async def conn_reader(worker_id: int, conn: Connection,
                          q: asyncio.Queue) -> None:
        while True:
            try:
                data = await read_from_conn(conn)
                await q.put(("worker", worker_id, data))
            except (EOFError, ConnectionResetError, OSError):
                await q.put(("worker_closed", worker_id, None))
                with contextlib.suppress(Exception):
                    ctl.send(("worker_died", worker_id))
                return
            except asyncio.CancelledError:
                logging.info("In dispatcher, read_from_conn task was cancelled")
                raise

    queue: asyncio.Queue = asyncio.Queue()
    conn_tasks = [asyncio.create_task(conn_reader(_wid, conn, queue))
                  for _wid, conn in dispatcher_conns.items()]
    logic_tasks: set[asyncio.Task] = set()
    ctl_task = asyncio.create_task(ctl_reader())

    def on_logic(reader, writer):
        _t = asyncio.create_task(handle_logic_connection(reader, writer))
        logic_tasks.add(_t); _t.add_done_callback(logic_tasks.discard)

    with contextlib.suppress(FileNotFoundError):
        os.unlink(UDS_PATH)
    server = await asyncio.start_unix_server(on_logic, path=UDS_PATH)

    def handle_worker(_wid: int, _payload: bytes) -> None:
        cmd_id = _payload[0]
        conn = dispatcher_conns[_wid]

        if cmd_id == DISPATCHER_CMD_QUERYCID:
            cid = int.from_bytes(_payload[1:9], "big")
            owner = _cid_to_worker.get(cid)
            if owner is None:
                _cid_to_worker[cid] = _wid
                conn.send_bytes(_u8(DISPATCHER_RESPONSE_OK_RENEW) + _u64(cid))
            elif owner == _wid:
                conn.send_bytes(_u8(DISPATCHER_RESPONSE_OK_SAME) + _u64(cid))
            else:
                if owner is not None:
                    conn.send_bytes(_u8(DISPATCHER_RESPONSE_OK_TRANSFER) + _u64(cid) + _u8(owner))

        elif cmd_id == DISPATCHER_CMD_STORECID:
            cid = int.from_bytes(_payload[1:9], "big")
            _cid_to_worker[cid] = _wid

        elif cmd_id == DISPATCHER_CMD_CLAIMCID:
            cid = int.from_bytes(_payload[1:9], "big")
            holder = _payload[9]
            if _cid_to_worker.get(cid) != holder:
                # ownership moved under us; acceptor will time out or retry.
                logging.warning(f"[D] CLAIMCID stale: {cid} not on worker {holder}")
                conn.send_bytes(_u8(DISPATCHER_RESPONSE_ABORT))
                return
            pending_transfer[cid] = _wid
            # forward to holder
            try:
                dispatcher_conns[holder].send_bytes(
                    _u8(DISPATCHER_CMD_HANDOFF_REQUEST) + _u64(cid) + _u8(_wid))
            except (BrokenPipeError, OSError):
                logging.warning(f"[D] CLAIMCID forward failed: holder {holder} is gone")
                conn.send_bytes(_u8(DISPATCHER_RESPONSE_ABORT))
                return

        elif cmd_id == DISPATCHER_CMD_HANDOFF_DONE:
            cid = int.from_bytes(_payload[1:9], "big")
            acceptor = pending_transfer.pop(cid, None)
            if acceptor is None:
                logging.warning(f"[D] HANDOFF_DONE with no pending transfer for {cid}")
                return
            _cid_to_worker[cid] = acceptor
            dispatcher_conns[acceptor].send_bytes(
                _u8(DISPATCHER_RESPONSE_TRANSFER_DONE) + _u64(cid))

        elif cmd_id in (DISPATCHER_CMD_TOLOGIC, DISPATCHER_CMD_INSTALL_STATE):
            if game_logic_writer is not None:

                # forward whole envelope incl. cmd id, but translate it to protocol
                _msg = _u8(to_logic_cmd_id(cmd_id)) + _payload[1:]
                if cmd_id == DISPATCHER_CMD_INSTALL_STATE:
                    logging.info(f"Telling game logic to install state with msg {_msg}")
                game_logic_writer.write(_msg)
                asyncio.create_task(_safe_drain(game_logic_writer))
            else:
                logging.warning("[D] TOLOGIC but no logic writer")

        else:
            logging.warning(f"[D] unknown worker cmd {cmd_id:#x}")

    try:
        while True:
            kind, wid_q, payload = await queue.get()
            if kind == "worker":
                handle_worker(wid_q, payload)
            elif kind == "worker_closed":
                dead = [c for c, w in _cid_to_worker.items() if w == wid_q]
                for c in dead:
                    _cid_to_worker.pop(c, None)
                logging.info(f"[D] worker {wid_q} closed; purged {len(dead)} cids")
            # worker_closed: ignore for now; a production version would
            # reassign or invalidate cids owned by the dead worker.
    except asyncio.CancelledError:
        pass
    finally:
        for t in conn_tasks + list(logic_tasks):
            t.cancel()
        ctl_task.cancel()
        await asyncio.gather(*conn_tasks, *logic_tasks, return_exceptions=True)
        server.close()
        with contextlib.suppress(Exception):
            await server.wait_closed()

async def _safe_drain(writer: StreamWriter) -> None:
    # noinspection broad-exception
    try:
        await writer.drain()
    except Exception:
        pass

def start_dispatcher_process(dispatcher_conns, _cid_to_worker, ctl: Connection):
    try:
        asyncio.run(dispatcher_loop(dispatcher_conns, _cid_to_worker, ctl))
    except KeyboardInterrupt:
        pass


# ---------------------------------------------------------------------------
# Worker
# ---------------------------------------------------------------------------
class WorkerContext:
    def __init__(self, worker_id: int, conn: Connection):
        self.worker_id = worker_id
        self.conn = conn
        self.client_writers: dict[int, asyncio.StreamWriter] = {}
        self.client_readers: dict[int, asyncio.StreamReader] = {}
        self.client_tasks: dict[int, asyncio.Task] = {}
        # per-cid future for the single in-flight dispatcher reply that
        # belongs to this cid's handshake. Replaces the old global
        # `waiting_reply`. Keyed by cid; the handshake for a given cid is
        # strictly sequential so one slot is enough.
        self.pending_reply: dict[int, asyncio.Future] = {}
        # incoming spontaneous logic messages that arrive for a cid whose
        # handshake has not completed yet; delivered once the writer is set.
        self.deferred_logic: dict[int, list[bytes]] = {}

    def alloc_cid(self) -> int:
        worker_byte = self.worker_id & 0xFF
        while True:
            cid = (int.from_bytes(os.urandom(7), "big") << 8) | worker_byte
            if cid not in self.client_writers:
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

    def install_writer(self, cid: int, writer: asyncio.StreamWriter) -> None:
        self.client_writers[cid] = writer
        for payload in self.deferred_logic.pop(cid, []):
            writer.write(build_ws_frame_from_bytes(payload))

    def drop_cid(self, cid: int) -> asyncio.StreamWriter | None:
        writer = self.client_writers.pop(cid, None)
        self.client_readers.pop(cid, None)
        self.deferred_logic.pop(cid, None)
        return writer

def build_ws_frame_from_bytes(payload: bytes) -> bytes:  # defined once; kept here for readability
    n = len(payload)
    header = bytearray([0x81])
    if n < 126:
        header.append(n)
    elif n < 65536:
        header.append(126); header.extend(n.to_bytes(2, "big"))
    else:
        header.append(127); header.extend(n.to_bytes(8, "big"))
    return bytes(header) + payload

async def read_ws_frame(reader: asyncio.StreamReader) -> tuple[int, bytes] | None:
    """Return (opcode, payload) or None on clean close."""
    header = await reader.readexactly(2)
    opcode = header[0] & 0x0F
    masked = (header[1] & 0x80) != 0
    n = header[1] & 0x7F
    if n == 126:
        n = int.from_bytes(await reader.readexactly(2), "big")
    elif n == 127:
        n = int.from_bytes(await reader.readexactly(8), "big")
    mask = await reader.readexactly(4) if masked else b"\x00\x00\x00\x00"
    body = await reader.readexactly(n)
    if masked:
        body = bytes(b ^ mask[j % 4] for j, b in enumerate(body))
    return opcode, body

async def handle_client(reader: asyncio.StreamReader,
                        writer: asyncio.StreamWriter,
                        ctx: WorkerContext) -> None:
    cid: int | None = None

    def parse_requested_cid(request_line: str) -> int | None:
        from urllib.parse import parse_qs, urlparse
        q = parse_qs(urlparse(request_line).query)
        vals = q.get("cid")
        if not vals:
            return None
        try:
            return int(vals[0].split(" ", 1)[0])
        except (ValueError, TypeError):
            return None

    try:
        try:
            request = await reader.readuntil(b"\r\n\r\n")
            lines = request.decode("utf-8", errors="ignore").split("\r\n")
            requested_cid = parse_requested_cid(lines[0])

            ws_key = next(
                (l.split(":", 1)[1].strip() for l in lines
                if l.lower().startswith("sec-websocket-key:")),
                None)
            if not ws_key:
                return

            accept_key = base64.b64encode(
                hashlib.sha1((ws_key + WS_GUID).encode("utf-8")).digest()
            ).decode("utf-8")

            status = "NEW"
            session_state_from_handoff: bytes | None = None

            if requested_cid is not None:
                reply = await ctx.ask(
                    requested_cid,
                    _u8(DISPATCHER_CMD_QUERYCID) + _u64(requested_cid))
                op = reply[0]
                if op == DISPATCHER_RESPONSE_OK_SAME:
                    cid = int.from_bytes(reply[1:9], "big")
                    status = "RESUME"
                elif op == DISPATCHER_RESPONSE_OK_RENEW:
                    cid = int.from_bytes(reply[1:9], "big")
                    status = "NEW"
                elif op == DISPATCHER_RESPONSE_OK_TRANSFER:
                    cid = int.from_bytes(reply[1:9], "big")
                    holder_id = reply[9]
                    logging.info("[W%d] cid=%d owned by worker %d; requesting handoff",
                         ctx.worker_id, requested_cid, holder_id)
                    claim_reply = await ctx.ask(
                        requested_cid,
                        _u8(DISPATCHER_CMD_CLAIMCID) + _u64(requested_cid) + _u8(holder_id),
                        timeout=10.0)
                    if claim_reply[0] != DISPATCHER_RESPONSE_TRANSFER_DONE:
                        logging.info(f"[W{ctx.worker_id}] transfer aborted for {requested_cid}")
                        return
                    blob = await HandoffTransport.recv_state(requested_cid)
                    if blob is None:
                        logging.warning(f"[W{ctx.worker_id}] handoff file missing for {requested_cid}")
                        return
                    session_state_from_handoff = blob
                    cid = requested_cid
                    status = "RESUME"
                else:
                    logging.info(f"[W{ctx.worker_id}] dispatcher ABORT for {requested_cid}")
                    return
            else:
                cid = ctx.alloc_cid()
                if cid is not None:
                    ctx.conn.send_bytes(_u8(DISPATCHER_CMD_STORECID) + _u64(cid))

            # From here on, cid is fixed and (for the transfer case) the
            # invariant cid & 0xFF == ctx.worker_id holds because the
            # dispatcher flipped its map before sending TRANSFER_DONE.
            assert cid is not None
            if session_state_from_handoff:
                ctx.conn.send_bytes(
                    _u8(DISPATCHER_CMD_INSTALL_STATE) + _u64(cid) +
                    _u32(len(session_state_from_handoff)) + session_state_from_handoff)

            ctx.install_writer(cid, writer)

            response = (
                "HTTP/1.1 101 Switching Protocols\r\n"
                "Upgrade: websocket\r\n"
                "Connection: Upgrade\r\n"
                f"Sec-WebSocket-Accept: {accept_key}\r\n\r\n"
            )
            writer.write(response.encode("utf-8"))
            await writer.drain()
            writer.write(build_ws_frame_from_bytes(
                f"CID|{cid}|{status}".encode("utf-8")))
            await writer.drain()

            logging.info(f"[W{ctx.worker_id}] conn {status} cid={cid}")

            while True:
                frame = await read_ws_frame(reader)

                if frame is None:
                    break
                opcode, body = frame
                if opcode == 8:
                    break
                if opcode not in (1, 2):
                    continue

                #logging.info(f"[W{ctx.worker_id}] msg {body}")

                # traffic layer is protocol-agnostic: forward cid + bytes
                ctx.conn.send_bytes(
                    _u8(DISPATCHER_CMD_TOLOGIC) + _u64(cid) +
                    _u32(len(body)) + body)

        except DispatcherTimeout as e:
            logging.info(f"[W{ctx.worker_id}] handshake aborted: {e}")
            return
        except (asyncio.IncompleteReadError, ConnectionResetError) as e:
            logging.info(f"[W{ctx.worker_id}] client disconnected: {e!r}")
            return
    finally:
        if cid is not None:
            ctx.drop_cid(cid)
        with contextlib.suppress(Exception):
            writer.close()
            await writer.wait_closed()

async def handle_worker_conn(ctx: WorkerContext) -> None:
    loop = asyncio.get_running_loop()

    def blocking_recv() -> bytes:
        return ctx.conn.recv_bytes()

    try:
        while True:
            data = await loop.run_in_executor(None, blocking_recv)
            cmd_id = data[0]

            if cmd_id == DISPATCHER_CMD_HANDOFF_REQUEST:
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
                await HandoffTransport.send_state(cid, blob)
                ctx.conn.send_bytes(_u8(DISPATCHER_CMD_HANDOFF_DONE) + _u64(cid))

            elif cmd_id == GAMELOGIC_MSG_TO_CLIENT:
                cid = int.from_bytes(data[1:9], "big")
                payload = data[9:]
                writer = ctx.client_writers.get(cid)
                if writer is None:
                    # handshake not done yet (or transfer in progress)
                    ctx.deferred_logic.setdefault(cid, []).append(payload)
                    continue
                with contextlib.suppress(Exception):
                    writer.write(build_ws_frame_from_bytes(payload))
                    await writer.drain()
            elif cmd_id == WORKER_INVALIDATE_ALL_CIDS:
                logging.info("Invalidating all cids")
                for cid in list(ctx.client_readers.keys()):
                    ctx.drop_cid(cid)

            elif cmd_id >= 0x10:
                # a reply for some handshake: cid follows in bytes 1..9
                cid = int.from_bytes(data[1:9], "big")
                ctx.deliver_reply(cid, data)

            else:
                logging.warning(f"[W{ctx.worker_id}] unknown dispatcher cmd {cmd_id:#x}")

    except (EOFError, ConnectionResetError, OSError):
        raise

async def worker_loop(worker_id: int, host: str, port: int,
                      conn: Connection, log_queue: multiprocessing.Queue) -> None:
    ctx = WorkerContext(worker_id, conn)
    server = await asyncio.start_server(
        lambda r, w: handle_client(r, w, ctx),
        host=host, port=port, reuse_port=True,
    )
    pipe = asyncio.create_task(handle_worker_conn(ctx))

    root = logging.getLogger()
    root.addHandler(logging.handlers.QueueHandler(log_queue))
    root.setLevel(logging.INFO)
    logging.info(f"[W{worker_id}] listening on {port}")
    async with server:
        await asyncio.gather(server.serve_forever(), pipe)

def start_worker_process(worker_id: int, host: str, port: int,
                         conn: Connection, log_queue: multiprocessing.Queue) -> None:
    try:
        asyncio.run(worker_loop(worker_id, host, port, conn, log_queue))
    except (KeyboardInterrupt, ConnectionResetError):
        pass


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    main_log_queue = multiprocessing.Queue(-1)
    log_proc = multiprocessing.Process(target=listener_process, args=(main_log_queue,))
    log_proc.start()
    num_workers = max(1, (os.cpu_count() or 4) - 2)
    if num_workers > 255:
        raise SystemExit("worker index must fit in 8 bits")

    dispatcher_ends: dict[int, Connection] = {}
    worker_ends: dict[int, Connection] = {}
    for i in range(1, num_workers + 1):
        d_end: Connection[Any, Any]
        w_end: Connection[Any, Any]
        # noinspection bad-assignment
        d_end, w_end = multiprocessing.Pipe()
        dispatcher_ends[i] = d_end
        worker_ends[i] = w_end

    cid_to_worker: dict[int, int] = {}
    procs: dict[int, multiprocessing.Process] = {}
    ctl_parent = None

    try:
        ctl_dispatcher, ctl_parent = multiprocessing.Pipe()
        p0 = multiprocessing.Process(
            target=start_dispatcher_process,
            args=(dispatcher_ends, cid_to_worker, ctl_dispatcher))
        p0.start(); procs[0] = p0

        for i in range(1, num_workers + 1):
            p = multiprocessing.Process(
                target=start_worker_process,
                args=(i, "0.0.0.0", PUBLIC_PORT, worker_ends[i], main_log_queue))
            p.start(); procs[i] = p

        while True:
            try:
                msg = ctl_parent.recv()
            except EOFError:
                logging.error("[main] dispatcher died; shutting down")
                break
            if msg[0] == "worker_died":
                wid = msg[1]
                # reap the dead worker (it has already exited)
                old = procs[wid]
                old.join(timeout=2.0)
                with contextlib.suppress(ValueError):
                    old.close()

                # create the replacement pipe, hand the dispatcher its end, start the worker
                # noinspection bad-assignment
                d_end, w_end = multiprocessing.Pipe()
                ctl_parent.send(("new_conn", wid, d_end))
                dispatcher_ends[wid] = d_end
                worker_ends[wid] = w_end
                new_process = multiprocessing.Process(
                    target=start_worker_process,
                    args=(wid, "0.0.0.0", PUBLIC_PORT, w_end, main_log_queue))
                new_process.start()
                procs[wid] = new_process
            elif msg[0] == "shutdown":
                break

    except KeyboardInterrupt:
        pass
    finally:
        with contextlib.suppress(Exception):
            if ctl_parent is not None:
                ctl_parent.send(("shutdown",))  # tell dispatcher to stop
        if procs:
            dispatcher = procs.get(0)
            if dispatcher is not None:
                dispatcher.join(timeout=2.0)
        for p in procs.values():
            p.terminate()
        for p in procs.values():
            p.join(timeout=2.0)
        with contextlib.suppress(Exception):
            main_log_queue.put_nowait(None)
        log_proc.join(timeout=2.0)