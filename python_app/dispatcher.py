import asyncio
from concurrent.futures import Executor
from concurrent.futures.thread import ThreadPoolExecutor
from multiprocessing import Queue
from queue import Queue as ThreadsafeQueue, Empty as ThreadsafeQueueEmpty, Full as ThreadsafeQueueFull
# noinspection protected-member
from multiprocessing.connection import Connection
from asyncio import StreamWriter, CancelledError, IncompleteReadError
import logging
import logging.handlers
import contextlib
from time import monotonic
from typing import Any
from os import unlink

import utils
import constants
import config
import protocol


UDS_PATH = utils.pick_temp_dir() + "/" + config.LOGIC_SOCK_RELATIVE_DIR

# ---------------------------------------------------------------------------
# Dispatcher
# ---------------------------------------------------------------------------
async def dispatcher_loop(dispatcher_conns: dict[int, Connection],
                          cid_to_worker_par: dict[int, int], ctl, log_queue: Queue, msg_len_par: int) -> None:

    game_logic_writer: StreamWriter | None = None
    # The float is a monotonic timestamp of when it was created
    pending_transfer: dict[int, tuple[int, float]] = {}
    root = logging.getLogger()
    root.addHandler(logging.handlers.QueueHandler(log_queue))
    root.setLevel(logging.INFO)
    # The boolean in the tuple means whether or not the heartbeat failure has already been handled. It is
    # reset on a valid heartbeat to False.
    worker_last_heartbeat = dict[int, tuple[float | int, bool]]()
    worker_exec: dict[int, Executor] = {}
    worker_exec_q: dict[int, ThreadsafeQueue] = {}
    loop = asyncio.get_running_loop()
    slower_fail_until: float = 0
    game_logic_pending_msgs: list[bytes] = []
    had_game_logic_disconnect = False
    msg_len_limit = msg_len_par

    def send_to_worker(wid_par: int, msg: bytes) -> bool:
        _q = worker_exec_q.get(wid_par)
        if _q is None:
            return False  # down / being replaced
        try:
            _q.put_nowait(msg)
            return True
        except ThreadsafeQueueFull:
            return False

    def worker_writer(conn_par: Connection[Any, Any], w_queue: Queue):
        while True:
            try:
                content = w_queue.get()
                if content is not None and type(content) == bytes:
                    conn_par.send_bytes(content)
                elif content is None:
                    return
            except (BrokenPipeError, OSError):
                return

    for wid in dispatcher_conns.keys():
        worker_exec[wid] = ThreadPoolExecutor(max_workers=1)
        worker_exec_q[wid] = ThreadsafeQueue(maxsize=100)
        worker_last_heartbeat[wid] = (monotonic(), False)
        loop.run_in_executor(worker_exec[wid], worker_writer, dispatcher_conns[wid], worker_exec_q[wid])

    def restart_worker(wid_par: int) -> None:
        _ex = worker_exec.pop(wid_par, None)
        _q = worker_exec_q.pop(wid_par, None)
        if _q is not None:
            with contextlib.suppress(Exception):
                _q.put_nowait(None)
        _conn = dispatcher_conns.get(wid_par)
        if _conn is not None:
            with contextlib.suppress(Exception):
                _conn.close()
        if _ex is not None:
            _ex.shutdown(wait=False)  # never join a possibly-blocked writer
        _t = conn_tasks.pop(wid_par, None)
        if _t is not None:
            _t.cancel()
        _dead = [c for c, w in cid_to_worker_par.items() if w == wid_par]
        for c in _dead:
            cid_to_worker_par.pop(c, None)
        logging.info(f"[D] worker {wid_par} closed; purged {len(_dead)} cids")
        with contextlib.suppress(Exception):
            ctl.send((constants.MAIN_RESTART_WORKER, wid_par))


    async def ctl_reader() -> None:
        while True:
            # This loop listens to messages from the control pipe. Executor is more reliable on FreeBSD.
            _msg = await loop.run_in_executor(None, ctl.recv)
            if _msg[0] == constants.MAIN_NEW_CONN:
                _, __wid, new_conn = _msg
                worker_last_heartbeat[__wid] = (monotonic(), False)
                dispatcher_conns[__wid] = new_conn
                worker_exec[__wid] = ThreadPoolExecutor(max_workers=1)
                worker_exec_q[__wid] = ThreadsafeQueue(maxsize=100)
                loop.run_in_executor(worker_exec[__wid], worker_writer, new_conn, worker_exec_q[__wid])
                if __wid in conn_tasks:
                    conn_tasks[__wid].cancel()
                conn_tasks[__wid] = asyncio.create_task(conn_reader(__wid, new_conn, queue))
            elif _msg[0] == constants.MAIN_SHUTDOWN:
                # Main tells us to shut down. We exit the loop.
                break

                              
    async def handle_periodic_tasks() -> None:
        # Handle any tasks we can do with a granularity of 10 seconds.
        nonlocal pending_transfer
        while True:
            await asyncio.sleep(10)
            mono_now = monotonic()
            if pending_transfer:
                # Can only be pending for about 5min (with 10s granularity), then remove.
                pending_transfer = {cid: entry for cid, entry in pending_transfer.items() if entry[1] + 5*60 > mono_now}

            for __wid in dispatcher_conns.keys():
                if __wid in worker_last_heartbeat and worker_last_heartbeat[__wid][0] + 20 >= mono_now:
                    pass # Worker is fine
                else:
                    on_heartbeat_failure(__wid)
            

    def handle_game_logic_exit():
        logging.warning(f"Game logic died, invalidating all cids")
        nonlocal had_game_logic_disconnect
        had_game_logic_disconnect = True
        cid_to_worker_par.clear()
        game_logic_pending_msgs.clear()
        for __wid in dispatcher_conns:
            if not send_to_worker(__wid, utils.u8(constants.WORKER_INVALIDATE_ALL_CIDS)):
                logging.warning(f"Failed to send command to invalidate cids to worker {__wid}, force restart")
                restart_worker(__wid)

        pending_transfer.clear()
        nonlocal game_logic_writer
        if game_logic_writer is not None:
            game_logic_writer.transport.abort()
            game_logic_writer = None

    async def read_from_logic(reader: asyncio.StreamReader) -> tuple[int, int, bytes] | None:
        try:
            data = await reader.readexactly(13)
            cmd_id = data[0]
            cid = int.from_bytes(data[1:9], "big", signed=False)
            msg_len = int.from_bytes(data[9:13], "big", signed=False)
            # absolute ceiling, independent of what logic wants on this particular message. It must set it properly and
            # therefore assume responsibility for the memory consumption.
            if msg_len > msg_len_limit:
                logging.error(f"[D] logic announced {msg_len} bytes; dropping connection")
                return None
            data = await reader.readexactly(msg_len)
            return cid, cmd_id, data
        except IncompleteReadError:
            return None
        except CancelledError:
            raise
        except Exception as _e:
            logging.exception(f"[D] unexpected {type(_e).__name__} in read_from_logic")
            return 0, 0, b""


    async def handle_logic_connection(reader: asyncio.StreamReader,
                                      writer: asyncio.StreamWriter) -> None:

        nonlocal had_game_logic_disconnect
        if had_game_logic_disconnect:
            # Pycharm tends to make mistakes with async + nonlocal, hence the suppression
            # noinspection unreachable-code
            logging.info(f"[D] Game logic reconnected.")

        # Listen to messages from game logic process
        nonlocal game_logic_writer
        game_logic_writer = writer
        try:
            for data in game_logic_pending_msgs:
                writer.write(data)
                asyncio.create_task(_safe_drain(writer))
            game_logic_pending_msgs.clear()

            consequtive_noncritical_fail = 0

            while True:
                result = await read_from_logic(reader)
                if result is None:
                    if game_logic_writer is writer:
                        handle_game_logic_exit()
                    break
                elif result == (0, 0, b""):
                    # Some unexpected error happened that doesn't look like disconnection.
                    too_many = await sleep_appropriately(consequtive_noncritical_fail)
                    if too_many:
                        if game_logic_writer is writer:
                            handle_game_logic_exit()
                        break
                    else:
                        consequtive_noncritical_fail += 1
                        continue
                consequtive_noncritical_fail = 0
                # -- Self explanatory below this --
                assert isinstance(result, tuple)
                cid, cmd_id, body = result

                if cmd_id not in protocol.ALLOWED_LOGIC_MESSAGES and cid not in cid_to_worker_par:
                    # Seeing this is normal. It usually means that game logic only just sent a game state state update
                    # to all, when we knew the client had disconnected but hadn't been able to inform game logic yet.
                    # Will set later to debug level.
                    logging.info(f"[D] logic -> unknown cid {cid}")
                    continue
                if cmd_id == protocol.PROTO_TO_CLIENT:
                    worker_id = cid_to_worker_par[cid]
                    if not send_to_worker(worker_id, utils.u8(cmd_id) + utils.u64(cid) + body):
                        logging.warning(f"[D] failed to send data to worker {worker_id} for client {cid}")
                elif cmd_id == protocol.PROTO_SET_MSG_CAP:
                    if len(body) < 4:
                        logging.warning(f"[D] Game logic wants to set msg size cap with too short data: {repr(body)}")
                        continue
                    nonlocal msg_len_limit
                    msg_len_limit = int.from_bytes(body[0:4], "big", signed=False)
                    if msg_len_limit < constants.MSG_LENGTH_MIN_SIZE:
                        logging.warning(f"[D] Length cap was {msg_len_limit}, setting to minimum "
                                        f"{constants.MSG_LENGTH_MIN_SIZE} instead.")
                        msg_len_limit = constants.MSG_LENGTH_MIN_SIZE
                    logging.info(f"[D] Set new message size limit to {msg_len_limit}B")
                    failed_workers = []
                    for __wid in dispatcher_conns.keys():
                        if not send_to_worker(__wid, utils.u8(cmd_id) + utils.u32(msg_len_limit)):
                            logging.warning(f"[D] failed to send msg size cap change to worker {__wid}")
                            failed_workers.append(__wid)

                    with contextlib.suppress(Exception):
                        ctl.send((constants.MAIN_SET_MSG_LEN, msg_len_limit, failed_workers))


        except (ConnectionResetError, EOFError):
            if game_logic_writer is writer:
                handle_game_logic_exit()
        except asyncio.CancelledError:
            raise
        finally:
            if game_logic_writer is writer:
                game_logic_writer = None
            writer.transport.abort()


    async def read_from_conn(conn_par: Connection, wid_par: int) -> bytes | None:
        ev = asyncio.Event()
        loop.add_reader(conn_par.fileno(), ev.set)
        try:
            if not conn_par.poll():
                await ev.wait()
            return conn_par.recv_bytes()
        except (EOFError, OSError):
            return None
        except Exception as _e:
            logging.exception(f"[D] unexpected {type(_e).__name__} in read_from_conn (worker {wid_par})")
            return b""
        finally:
            with contextlib.suppress(Exception):
                loop.remove_reader(conn_par.fileno())

    # Returning True means over 10 failures, false means under.
    async def sleep_appropriately(cons_par: int) -> bool:
        nonlocal slower_fail_until

        if cons_par < 10:
            if slower_fail_until > monotonic():
                # The deadline for stopping slower fail is still in the future.
                await asyncio.sleep(2)
            elif slower_fail_until > 0:
                # A deadline has been set, but it's in the past. We set to zero, resetting
                # the calculation.
                slower_fail_until = 0
                await asyncio.sleep(0.01)
            else:
                await asyncio.sleep(0.01)
            return False
        else:
            # If it's zero, we can accept a new reset time.
            if slower_fail_until == 0:
                # A previous loop has reset the logging speed. We set the reset 30min into the future.
                slower_fail_until = monotonic() + 30 * 60
            elif slower_fail_until <= monotonic():
                # Logging speed has not been reset, and it is in the past. We reset it.
                slower_fail_until = 0
            return True
            

    async def conn_reader(worker_id: int, conn_par: Connection,
                          q_par: asyncio.Queue) -> None:
        # We slow down the errors for 30 minutes, then get back to normal.

        # This has been set to zero at init
        nonlocal slower_fail_until
        consequtive_noncritical_fail: int = 0
        async def do_cleanup():
            await q_par.put((constants.DISPATCHER_Q_WORKER_CLOSED, worker_id, None))
            with contextlib.suppress(Exception):
                ctl.send((constants.MAIN_WORKER_DIED, worker_id))

        while True:
            try:
                data = await read_from_conn(conn_par, worker_id)
                if data is None:
                    await do_cleanup()
                    return
                elif data == b"":
                    restart = await sleep_appropriately(consequtive_noncritical_fail)

                    if restart:
                        with contextlib.suppress(Exception):
                            restart_worker(worker_id)
                        await asyncio.sleep(0.01)
                        consequtive_noncritical_fail = 0
                    else:
                        consequtive_noncritical_fail += 1
                    continue
                consequtive_noncritical_fail = 0
                await q_par.put((constants.DISPATCHER_Q_WORKER_EVENT, worker_id, data))
            except (EOFError, ConnectionResetError, OSError):
                await do_cleanup()
                return
            except asyncio.CancelledError:
                logging.info("In dispatcher, read_from_conn task was cancelled")
                raise

    queue: asyncio.Queue = asyncio.Queue()
    # Create reader tasks for all workers
    conn_tasks = {}

    for _wid, conn in dispatcher_conns.items():
        if _wid in conn_tasks:
            conn_tasks[_wid].cancel()
        conn_tasks[_wid] = asyncio.create_task(conn_reader(_wid, conn, queue))

    # Set, because we add done-callbacks that discard the task.
    logic_tasks: set[asyncio.Task] = set()
                              
    # Just the one task for both
    ctl_task = asyncio.create_task(ctl_reader())
    periodic_task = asyncio.create_task(handle_periodic_tasks())

    def defer_game_logic_msg(data: bytes) -> bool:
        if len(game_logic_pending_msgs) < constants.MAX_PENDING:
            game_logic_pending_msgs.append(data)
            return True
        else:
            return False

    def on_logic(reader, writer):
        _t = asyncio.create_task(handle_logic_connection(reader, writer))
        logic_tasks.add(_t); _t.add_done_callback(logic_tasks.discard)

    with contextlib.suppress(FileNotFoundError):
        unlink(UDS_PATH)
    server = await asyncio.start_unix_server(on_logic, path=UDS_PATH)

    def on_heartbeat_failure(wid_par: int) -> None:
        # The True-value in index 1 of the tuple means that we have already reacted to this
        if wid_par not in worker_last_heartbeat or worker_last_heartbeat[wid_par][1] is True:
            pass
        else:
            logging.critical(f"Worker {wid_par} has not sent heartbeat in time")
            worker_last_heartbeat.pop(wid_par)
            restart_worker(wid_par)

    def handle_worker(wid_par: int, payload_par: bytes) -> None:
        cmd_id = payload_par[0]

        if cmd_id == constants.DISPATCHER_CMD_HEARTBEAT:
            logging.debug(f"Heartbeat from worker {wid_par}")
            worker_last_heartbeat[wid_par] = (monotonic(), False)
        elif cmd_id == constants.DISPATCHER_CMD_QUERYCID:
            # Worker asks about a particular cid
            cid = int.from_bytes(payload_par[1:9], "big")
            owner = cid_to_worker_par.get(cid)
            if owner is None:
                # There was no previous owner, so we make this worker the owner.
                send_to_worker(wid_par, utils.u8(constants.DISPATCHER_RESPONSE_OK_RENEW) + utils.u64(cid))
            elif owner == wid_par:
                # This worker was the correct owner
                send_to_worker(wid_par, utils.u8(constants.DISPATCHER_RESPONSE_OK_SAME) + utils.u64(cid))
            else:
                # There was another owner, so the worker must transfer the cid to it.
                if owner is not None:
                    send_to_worker(wid_par, utils.u8(constants.DISPATCHER_RESPONSE_OK_TRANSFER) +
                                                     utils.u64(cid) + utils.u8(owner))

        elif cmd_id == constants.DISPATCHER_CMD_STORECID:
            # Worker has created a new cid, and now we must store it.
            cid = int.from_bytes(payload_par[1:9], "big")
            cid_to_worker_par[cid] = wid_par

        elif cmd_id == constants.DISPATCHER_CMD_SWITCH_CID:
            old_cid = int.from_bytes(payload_par[1:9], "big")
            new_cid = int.from_bytes(payload_par[9:17], "big")

            data = utils.u8(utils.to_logic_cmd_id(cmd_id)) + payload_par[1:9] + utils.u32(8) + payload_par[9:17]
            # Worker has created a new cid, and now we must store it.
            if game_logic_writer is not None:
                cid_to_worker_par[new_cid] = wid_par
                game_logic_writer.write(data)
                asyncio.create_task(_safe_drain(game_logic_writer))
            elif not defer_game_logic_msg(data):
                logging.warning(f"[D] too many pending messages to game logic. Discard.")
                return
            else:
                cid_to_worker_par[new_cid] = wid_par
            if cid_to_worker_par.get(old_cid) == wid_par:
                cid_to_worker_par.pop(old_cid)

        elif cmd_id == constants.DISPATCHER_CMD_CLAIMCID:
            # Worker is claiming this cid for itself.
            cid = int.from_bytes(payload_par[1:9], "big")
            holder = payload_par[9]
            if cid_to_worker_par.get(cid) != holder:
                # ownership moved under us; acceptor will time out or retry.
                logging.warning(f"[D] CLAIMCID stale: {cid} not on worker {holder}.")
                if not send_to_worker(wid_par, utils.u8(constants.DISPATCHER_RESPONSE_ABORT)):
                    if cid in pending_transfer:
                        pending_transfer.pop(cid)
                    logging.warning(f"[D] Could not send abort command to worker {wid_par}.")

                return
            # forward to holder
            # note that the second function actually performs a significant action, but it doesn't get there if the
            # first condition is false, so we avoid inconsistent state.
            if len(pending_transfer) <= constants.MAX_PENDING and \
                    send_to_worker(holder, utils.u8(constants.DISPATCHER_CMD_HANDOFF_REQUEST) + utils.u64(cid) +
                                           utils.u8(wid_par)):
                pending_transfer[cid] = (wid_par, monotonic())

        elif cmd_id == constants.DISPATCHER_CMD_HANDOFF_DONE:
            # Connection had gone to the wrong worker, and got transferred. This means the transfer is done.
            cid = int.from_bytes(payload_par[1:9], "big")
            acceptor = pending_transfer.pop(cid, None)
            if acceptor is None:
                logging.warning(f"[D] HANDOFF_DONE with no pending transfer for {cid}")
                return
            else:
                acceptor = acceptor[0]
            cid_to_worker_par[cid] = acceptor

            if not send_to_worker(acceptor, utils.u8(constants.DISPATCHER_RESPONSE_TRANSFER_DONE) +
                                                   utils.u64(cid)):
                if cid in cid_to_worker_par:
                    cid_to_worker_par.pop(cid)
                logging.warning(f"[D] Could not send transfer done to worker {acceptor}")

        elif cmd_id in (constants.DISPATCHER_CMD_TOLOGIC, constants.DISPATCHER_CMD_INSTALL_STATE,
                        constants.DISPATCHER_CMD_CLIENT_DISCONNECT):
            # We got something that the game logic must react to.

            if game_logic_writer is not None:

                # forward whole envelope incl. cmd id, but translate it to protocol
                _msg = utils.u8(utils.to_logic_cmd_id(cmd_id)) + payload_par[1:]
                if cmd_id == constants.DISPATCHER_CMD_INSTALL_STATE:
                    # The game logic had restarted and lost some state info. We get it back to it.
                    logging.info(f"Telling game logic to install state with msg {_msg}")
                elif cmd_id == constants.DISPATCHER_CMD_CLIENT_DISCONNECT:
                    cid = int.from_bytes(payload_par[1:9], "big", signed=False)
                    logging.info(f"Telling game logic client {cid} disconnected")
                    if cid in cid_to_worker_par:
                        cid_to_worker_par.pop(cid)
                game_logic_writer.write(_msg)
                asyncio.create_task(_safe_drain(game_logic_writer))
            else:
                logging.warning("[D] TOLOGIC but no logic writer")
        else:
            logging.warning(f"[D] unknown worker cmd {cmd_id:#x}")

    try:
        while True:
            kind, wid_q, payload = await queue.get()
            
            # -- Something is happening with a worker. --
            
            if kind == constants.DISPATCHER_Q_WORKER_EVENT:
                try:
                    handle_worker(wid_q, payload)
                except Exception as e:
                    logging.error(f"[D] while handing worker {wid_q} event; got exception '{str(e)}'")
            elif kind == constants.DISPATCHER_Q_WORKER_CLOSED:
                dead = [c for c, w in cid_to_worker_par.items() if w == wid_q]
                for c in dead:
                    cid_to_worker_par.pop(c, None)
                logging.info(f"[D] worker {wid_q} closed; purged {len(dead)} cids")
            
    except asyncio.CancelledError:
        pass
    finally:

        # -- cleanup after exception --
        for t in conn_tasks.values():
            t.cancel()
        for t in list(logic_tasks):
            t.cancel()
        ctl_task.cancel()
        periodic_task.cancel()
        await asyncio.gather(*conn_tasks.values(), *logic_tasks, periodic_task, return_exceptions=True)
        server.close()
        with contextlib.suppress(Exception):
            await server.wait_closed()

        for ex in worker_exec.values():
            ex.shutdown(wait=True, cancel_futures=True)
        for q in worker_exec_q.values():
            while True:
                try:
                    q.get_nowait()
                except ThreadsafeQueueEmpty:
                    break

async def _safe_drain(writer: StreamWriter) -> None:
    # noinspection broad-exception
    try:
        await writer.drain()
    except Exception:
        pass

def start_dispatcher_process(dispatcher_conns, cid_to_worker_par, ctl: Connection[Any, Any],
                             log_queue: Queue, msg_len_par: int):
    try:
        asyncio.run(dispatcher_loop(dispatcher_conns, cid_to_worker_par, ctl, log_queue, msg_len_par))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    print("This is a helper module")
