import asyncio
# noinspection protected-member
from multiprocessing.connection import Connection
from asyncio import StreamWriter
import logging
import base64
import contextlib
from typing import Any
from os import unlink

import utils
import constants
import config

class DispatcherTimeout(Exception):
    pass

UDS_PATH = utils.pick_temp_dir() + "/" + config.LOGIC_SOCK_RELATIVE_DIR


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
            worker.send_bytes(utils.u8(constants.WORKER_INVALIDATE_ALL_CIDS))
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
                if cmd_id == constants.GAMELOGIC_MSG_TO_CLIENT:
                    _payload = base64.b64decode(body)
                    worker_id = _cid_to_worker[cid]
                    dispatcher_conns[worker_id].send_bytes(
                        utils.u8(constants.GAMELOGIC_MSG_TO_CLIENT) + cid_bytes + _payload)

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
        unlink(UDS_PATH)
    server = await asyncio.start_unix_server(on_logic, path=UDS_PATH)

    def handle_worker(_wid: int, _payload: bytes) -> None:
        cmd_id = _payload[0]
        conn = dispatcher_conns[_wid]

        if cmd_id == constants.DISPATCHER_CMD_QUERYCID:
            cid = int.from_bytes(_payload[1:9], "big")
            owner = _cid_to_worker.get(cid)
            if owner is None:
                _cid_to_worker[cid] = _wid
                conn.send_bytes(utils.u8(constants.DISPATCHER_RESPONSE_OK_RENEW) + utils.u64(cid))
            elif owner == _wid:
                conn.send_bytes(utils.u8(constants.DISPATCHER_RESPONSE_OK_SAME) + utils.u64(cid))
            else:
                if owner is not None:
                    conn.send_bytes(utils.u8(constants.DISPATCHER_RESPONSE_OK_TRANSFER) + utils.u64(cid) + utils.u8(owner))

        elif cmd_id == constants.DISPATCHER_CMD_STORECID:
            cid = int.from_bytes(_payload[1:9], "big")
            _cid_to_worker[cid] = _wid

        elif cmd_id == constants.DISPATCHER_CMD_CLAIMCID:
            cid = int.from_bytes(_payload[1:9], "big")
            holder = _payload[9]
            if _cid_to_worker.get(cid) != holder:
                # ownership moved under us; acceptor will time out or retry.
                logging.warning(f"[D] CLAIMCID stale: {cid} not on worker {holder}")
                conn.send_bytes(utils.u8(constants.DISPATCHER_RESPONSE_ABORT))
                return
            pending_transfer[cid] = _wid
            # forward to holder
            try:
                dispatcher_conns[holder].send_bytes(
                    utils.u8(constants.DISPATCHER_CMD_HANDOFF_REQUEST) + utils.u64(cid) + utils.u8(_wid))
            except (BrokenPipeError, OSError):
                logging.warning(f"[D] CLAIMCID forward failed: holder {holder} is gone")
                conn.send_bytes(utils.u8(constants.DISPATCHER_RESPONSE_ABORT))
                return

        elif cmd_id == constants.DISPATCHER_CMD_HANDOFF_DONE:
            cid = int.from_bytes(_payload[1:9], "big")
            acceptor = pending_transfer.pop(cid, None)
            if acceptor is None:
                logging.warning(f"[D] HANDOFF_DONE with no pending transfer for {cid}")
                return
            _cid_to_worker[cid] = acceptor
            dispatcher_conns[acceptor].send_bytes(
                utils.u8(constants.DISPATCHER_RESPONSE_TRANSFER_DONE) + utils.u64(cid))

        elif cmd_id in (constants.DISPATCHER_CMD_TOLOGIC, constants.DISPATCHER_CMD_INSTALL_STATE,
                        constants.DISPATCHER_CMD_CLIENT_DISCONNECT):

            if game_logic_writer is not None:

                # forward whole envelope incl. cmd id, but translate it to protocol
                _msg = utils.u8(utils.to_logic_cmd_id(cmd_id)) + _payload[1:]
                if cmd_id == constants.DISPATCHER_CMD_INSTALL_STATE:
                    logging.info(f"Telling game logic to install state with msg {_msg}")
                elif cmd_id == constants.DISPATCHER_CMD_CLIENT_DISCONNECT:
                    logging.info(f"Telling game logic client {int.from_bytes(_payload[1:9], "big")} disconnected")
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

def start_dispatcher_process(dispatcher_conns, _cid_to_worker, ctl: Connection[Any, Any]):
    try:
        asyncio.run(dispatcher_loop(dispatcher_conns, _cid_to_worker, ctl))
    except KeyboardInterrupt:
        pass