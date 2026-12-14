import asyncio
from concurrent.futures import Executor
from concurrent.futures.thread import ThreadPoolExecutor
from multiprocessing import Queue
from queue import Queue as ThreadsafeQueue, Empty as ThreadsafeQueueEmpty, Full as ThreadsafeQueueFull
# noinspection protected-member
from multiprocessing.connection import Connection
from asyncio import StreamWriter
import logging
import logging.handlers
import base64
import contextlib
from time import monotonic
from typing import Any, Coroutine, Callable
from os import unlink
from time import sleep as blocking_sleep
from dataclasses import dataclass, field

import utils
import constants
import config

class DispatcherTimeout(Exception):
    pass

@dataclass
class TaskInfo:
    task: asyncio.Task[Any]
    func: Callable[..., Coroutine[Any, Any, Any]]
    args: tuple[Any, ...] = ()
    kwargs: dict[str, Any] = field(default_factory=dict)

UDS_PATH = utils.pick_temp_dir() + "/" + config.LOGIC_SOCK_RELATIVE_DIR

def create_tracked_task(
    func: Callable[..., Coroutine[Any, Any, Any]],
    *args: Any,
    **kwargs: Any
) -> TaskInfo:
    task = asyncio.create_task(func(*args, **kwargs))
    return TaskInfo(task=task, func=func, args=args, kwargs=kwargs)

# ---------------------------------------------------------------------------
# Dispatcher
# ---------------------------------------------------------------------------
async def dispatcher_loop(dispatcher_conns: dict[int, Connection],
                          cid_to_worker_par: dict[int, int], ctl, log_queue: Queue) -> None:

    game_logic_writer: StreamWriter | None = None
    pending_transfer: dict[int, int] = {}
    root = logging.getLogger()
    root.addHandler(logging.handlers.QueueHandler(log_queue))
    root.setLevel(logging.INFO)
    # The boolean in the tuple means whether or not the heartbeat failure has already been handled. It is
    # reset on a valid heartbeat to False.
    worker_last_heartbeat = dict[int, tuple[float | int, bool]]()
    worker_exec: dict[int, Executor] = {}
    worker_exec_q: dict[int, ThreadsafeQueue] = {}
    loop = asyncio.get_running_loop()

    def restart_worker(wid: int):
        if wid in worker_exec:
            worker_exec[wid].shutdown(wait=True, cancel_futures=True)

            while True:
                try:
                    worker_exec_q[wid].get_nowait()
                except ThreadsafeQueueEmpty:
                    break
        for ti in conn_tasks:
            if ti.args[0] == wid:
                ti.task.cancel()
        ctl.send((constants.MAIN_RESTART_WORKER, wid))


    async def ctl_reader() -> None:
        while True:
            # This loop listens to messages from the control pipe. Executor is more reliable on FreeBSD.
            _msg = await loop.run_in_executor(None, ctl.recv)
            if _msg[0] == constants.MAIN_NEW_CONN:
                _, __wid, new_conn = _msg
                dispatcher_conns[__wid] = new_conn
                _my_task = create_tracked_task(conn_reader, __wid, new_conn, queue)
                conn_tasks.append(_my_task)
            elif _msg[0] == constants.MAIN_SHUTDOWN:
                # Main tells us to shut down. We exit the loop.
                break

                              
    def handle_periodic_tasks() -> None:
        # Handle any tasks we can do with a granularity of 10 seconds.
        blocking_sleep(10)
        mono_now = monotonic()
        for __wid in dispatcher_conns.keys():
            if __wid in worker_last_heartbeat and worker_last_heartbeat[__wid][0] + 20 >= mono_now:
                pass # Worker is fine
            else:
                on_heartbeat_failure(__wid)
                

    async def periodic_loop() -> None:
        while True:
            await loop.run_in_executor(None, handle_periodic_tasks)


    def worker_writer(conn_par: Connection[Any, Any], w_queue: Queue):
        while True:
            try:
                content = w_queue.get()
                if content is not None and type(content) == bytes:
                    conn_par.send_bytes(content)
                elif content is None:
                    return
            except BrokenPipeError:
                return
            

    def handle_game_logic_exit():
        logging.warning(f"Game logic died, invalidating all cids")
        cid_to_worker_par.clear()
        for wid in dispatcher_conns:
            try:
                worker_exec_q[wid].put_nowait(utils.u8(constants.WORKER_INVALIDATE_ALL_CIDS))
            except ThreadsafeQueueFull:
                with contextlib.suppress(Exception):
                    restart_worker(wid)

        pending_transfer.clear()
        nonlocal game_logic_writer
        game_logic_writer = None


    async def handle_logic_connection(reader: asyncio.StreamReader,
                                      writer: asyncio.StreamWriter) -> None:

        for wid in dispatcher_conns.keys():
            worker_exec[wid] = ThreadPoolExecutor(max_workers=1)
            worker_exec_q[wid] = ThreadsafeQueue(maxsize=100)
            loop.run_in_executor(worker_exec[wid], worker_writer, dispatcher_conns[wid], worker_exec_q[wid])

        # Listen to messages from game logic process
        nonlocal game_logic_writer
        game_logic_writer = writer
        try:
            while True:
                # The game logic does base64-encoding to all but the initial bytes, and can therefore
                # separate messages with '\n' allowing us to use readline
                line = await reader.readline()
                if not line:
                    # This is how readline signals that the socket is broken
                    handle_game_logic_exit()
                    break
                if len(line) < 9:
                    # There should never be less than 9 bytes. But if there are, we just ignore it.
                    continue
                # -- Self explanatory below this -- 
                cid_bytes = line[0:8]
                cid = int.from_bytes(cid_bytes, "big", signed=False)
                cmd_id = line[8]
                body = line[9:].strip()
                if cid not in cid_to_worker_par:
                    logging.warning(f"[D] logic -> unknown cid {cid}")
                    continue
                if cmd_id == constants.GAMELOGIC_MSG_TO_CLIENT:
                    _payload = base64.b64decode(body)
                    # Simply don't send the message if worker's send queue was full, and our own backup queue was too.
                    len_bytes = utils.u32(len(_payload))
                    worker_id = cid_to_worker_par[cid]
                    try:
                        worker_exec_q[worker_id].put_nowait(utils.u8(constants.GAMELOGIC_MSG_TO_CLIENT) + cid_bytes +
                                                            len_bytes + _payload)
                    except ThreadsafeQueueFull:
                        pass

        except (ConnectionResetError, asyncio.CancelledError, EOFError):
            handle_game_logic_exit()
        finally:
            if game_logic_writer is writer:
                game_logic_writer = None
            writer.close()
            with contextlib.suppress(Exception):
                await writer.wait_closed()


    async def read_from_conn(conn_par: Connection) -> bytes:
        ev = asyncio.Event()
        loop.add_reader(conn_par.fileno(), ev.set)
        try:
            if not conn_par.poll():
                await ev.wait()
            return conn_par.recv_bytes()
        finally:
            loop.remove_reader(conn_par.fileno())
            

    async def conn_reader(worker_id: int, conn_par: Connection,
                          q_par: asyncio.Queue) -> None:
        while True:
            try:
                data = await read_from_conn(conn_par)
                await q_par.put((constants.DISPATCHER_Q_WORKER_EVENT, worker_id, data))
            except (EOFError, ConnectionResetError, OSError):
                await q_par.put((constants.DISPATCHER_Q_WORKER_CLOSED, worker_id, None))
                with contextlib.suppress(Exception):
                    ctl.send((constants.MAIN_WORKER_DIED, worker_id))
                return
            except asyncio.CancelledError:
                logging.info("In dispatcher, read_from_conn task was cancelled")
                raise

    queue: asyncio.Queue = asyncio.Queue()
    # Create reader tasks for all workers
    conn_tasks: list[TaskInfo] = []

    for _wid, conn in dispatcher_conns.items():
        my_task = create_tracked_task(conn_reader, _wid, conn, queue)
        conn_tasks.append(my_task)

    # Set, because we add done-callbacks that discard the task.
    logic_tasks: set[asyncio.Task] = set()
                              
    # Just the one task for both
    ctl_task = asyncio.create_task(ctl_reader())
    periodic_task = asyncio.create_task(periodic_loop())

    def on_logic(reader, writer):
        _t = asyncio.create_task(handle_logic_connection(reader, writer))
        logic_tasks.add(_t); _t.add_done_callback(logic_tasks.discard)

    with contextlib.suppress(FileNotFoundError):
        unlink(UDS_PATH)
    server = await asyncio.start_unix_server(on_logic, path=UDS_PATH)

    def on_heartbeat_failure(wid: int) -> None:
        # The True-value in index 1 of the tuple means that we have already logged this
        if wid not in worker_last_heartbeat or worker_last_heartbeat[wid][1] is True:
            pass
        else:
            logging.critical(f"Worker {wid} has not sent heartbeat in time")
            worker_last_heartbeat.pop(wid)
            restart_worker(wid)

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
                cid_to_worker_par[cid] = wid_par
                try:
                    worker_exec_q[wid_par].put_nowait(utils.u8(constants.DISPATCHER_RESPONSE_OK_RENEW) + utils.u64(cid))
                except ThreadsafeQueueFull:
                    pass
            elif owner == wid_par:
                # This worker was the correct owner
                try:
                    worker_exec_q[wid_par].put_nowait(utils.u8(constants.DISPATCHER_RESPONSE_OK_SAME) + utils.u64(cid))
                except ThreadsafeQueueFull:
                    pass
            else:
                # There was another owner, so the worker must transfer the cid to it.
                if owner is not None:
                    try:
                        worker_exec_q[wid_par].put_nowait(utils.u8(constants.DISPATCHER_RESPONSE_OK_TRANSFER) +
                                                          utils.u64(cid) + utils.u8(owner))
                    except ThreadsafeQueueFull:
                        pass

        elif cmd_id == constants.DISPATCHER_CMD_STORECID:
            # Worker has created a new cid, and now we must store it.
            cid = int.from_bytes(payload_par[1:9], "big")
            cid_to_worker_par[cid] = wid_par

        elif cmd_id == constants.DISPATCHER_CMD_CLAIMCID:
            # Worker is claiming this cid for itself.
            cid = int.from_bytes(payload_par[1:9], "big")
            holder = payload_par[9]
            if cid_to_worker_par.get(cid) != holder:
                # ownership moved under us; acceptor will time out or retry.
                logging.warning(f"[D] CLAIMCID stale: {cid} not on worker {holder}")
                try:
                    worker_exec_q[wid_par].put_nowait(utils.u8(constants.DISPATCHER_RESPONSE_ABORT))
                except ThreadsafeQueueFull:
                    if cid in pending_transfer:
                        pending_transfer.pop(cid)
                return
            pending_transfer[cid] = wid_par
            # forward to holder

            try:
                worker_exec_q[holder].put_nowait(utils.u8(constants.DISPATCHER_CMD_HANDOFF_REQUEST) +
                                                  utils.u64(cid) + utils.u8(wid_par))
            except ThreadsafeQueueFull:
                pass

        elif cmd_id == constants.DISPATCHER_CMD_HANDOFF_DONE:
            # Connection had gone to the wrong worker, and got transferred. This means the transfer is done.
            cid = int.from_bytes(payload_par[1:9], "big")
            acceptor = pending_transfer.pop(cid, None)
            if acceptor is None:
                logging.warning(f"[D] HANDOFF_DONE with no pending transfer for {cid}")
                return
            cid_to_worker_par[cid] = acceptor
            try:
                worker_exec_q[acceptor].put_nowait(utils.u8(constants.DISPATCHER_RESPONSE_TRANSFER_DONE) +
                                                   utils.u64(cid))
            except ThreadsafeQueueFull:
                if cid in pending_transfer:
                    pending_transfer.pop(cid)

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
                handle_worker(wid_q, payload)
            elif kind == constants.DISPATCHER_Q_WORKER_CLOSED:
                dead = [c for c, w in cid_to_worker_par.items() if w == wid_q]
                for c in dead:
                    cid_to_worker_par.pop(c, None)
                logging.info(f"[D] worker {wid_q} closed; purged {len(dead)} cids")
            
    except asyncio.CancelledError:
        pass
    finally:

        # -- cleanup after exception --
        tasks_tmp = []
        for t in conn_tasks:
            t.task.cancel()
            tasks_tmp.append(t.task)
        for t in list(logic_tasks):
            t.cancel()
        ctl_task.cancel()
        periodic_task.cancel()
        await asyncio.gather(*tasks_tmp, *logic_tasks, periodic_task, return_exceptions=True)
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
                             log_queue: Queue):
    try:
        asyncio.run(dispatcher_loop(dispatcher_conns, cid_to_worker_par, ctl, log_queue))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    print("This is a helper module")
