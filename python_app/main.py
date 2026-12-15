import contextlib
import os
# noinspection protected-member
from multiprocessing.connection import Connection
from typing import Any
import logging.handlers
import multiprocessing

# OUR OWN IMPORTED .py FILES GO HERE
import logger
import utils
import config
import dispatcher
import worker
import constants

UDS_PATH = utils.pick_temp_dir() + "/" + config.LOGIC_SOCK_RELATIVE_DIR
RAW_EXTRANET_ADDR = None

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

def do_worker_restart(wid_par: int, disp_ends_par: dict[int, Connection], work_ends_par: dict[int, Connection],
                      procs_par: dict[int, multiprocessing.Process], max_msg_par: int,
                      log_queue_par: multiprocessing.Queue, old_par: multiprocessing.Process | None = None,
                      kill_proc: bool = False) -> tuple[Connection[Any, Any], Connection[Any, Any]]:
    """Restarts the worker process."""
    disp_ends_par[wid_par].close()
    work_ends_par[wid_par].close()
    if old_par:
        old.join(timeout=0.5)
        with contextlib.suppress(ValueError):
            old.close()
    if kill_proc:
        procs_par[wid_par].kill()
        procs_par[wid_par].join(timeout=0.5)
    _d_end: Connection[Any, Any]
    _w_end: Connection[Any, Any]
    # noinspection bad-assignment
    _d_end, _w_end = multiprocessing.Pipe()
    disp_ends_par[wid_par] = _d_end
    work_ends_par[wid_par] = _w_end

    _new_process = multiprocessing.Process(target=worker.start_worker_process,
                                           args=(wid_par, RAW_EXTRANET_ADDR, config.PUBLIC_PORT, _w_end, log_queue_par,
                                                 max_msg_par))
    _new_process.start()
    procs_par[wid_par] = _new_process
    return _d_end, _w_end


if __name__ == "__main__":
    multiprocessing.set_start_method("spawn")
    # So that different processes can share a logger, we do it the standard way using a queue
    main_log_queue = multiprocessing.Queue(-1)
    # Logger has a feature exactly for this purpose, we're just going through the boilerplate
    log_proc = multiprocessing.Process(target=logger.listener_process, args=(main_log_queue,))
    log_proc.start()
    
    # The architecture works best when the game logic is at the highest priority, then dispatcher, then worker.
    # If permissions allow, this will also leave one physical core for the logic process by setting affinity.
    # If it doesn't succeed, we silently continue with just the nice.
    utils.tune_process(5, None)    
    num_workers = max(1, (os.cpu_count() or 4) - 2)
    max_msg_len = constants.INITIAL_MSG_LEN_LIMIT
    
    if num_workers > 255:
        raise SystemExit("worker index must fit in 8 bits")

    # We create bidirectional pipes between the dispatcher and all the workers. These dicts contain the two ends
    # of all the pipes.
    dispatcher_ends: dict[int, Connection] = {}
    worker_ends: dict[int, Connection] = {}
    
    for i in range(1, num_workers + 1):
        d_end: Connection[Any, Any]
        w_end: Connection[Any, Any]
        # noinspection bad-assignment
        d_end, w_end = multiprocessing.Pipe()
        dispatcher_ends[i] = d_end
        worker_ends[i] = w_end

    # We need a way to figure out what connection ID goes to what worker.
    cid_to_worker: dict[int, int] = {}

    # We also need to be able to find the process by its index. Again, dispatcher is 0.
    procs: dict[int, multiprocessing.Process] = {}

    # There is also a control pipe between the main process (this), and the dispatcher
    ctl_parent = None

    try:
        # -- Start dispatcher and workers --
        
        ctl_dispatcher, ctl_parent = multiprocessing.Pipe()
        p0 = multiprocessing.Process(
            target=dispatcher.start_dispatcher_process,
            args=(dispatcher_ends, cid_to_worker, ctl_dispatcher, main_log_queue, max_msg_len))
        p0.start(); procs[0] = p0

        for i in range(1, num_workers + 1):
            p = multiprocessing.Process(
                target=worker.start_worker_process,
                args=(i, RAW_EXTRANET_ADDR, config.PUBLIC_PORT, worker_ends[i], main_log_queue, max_msg_len))
            p.start(); procs[i] = p
            worker_ends[i].close()
            dispatcher_ends[i].close()

        # Now we enter the loop of the main process where we remain until shutdown
        while True:
            try:
                # We watch for messages from dispatcher
                msg = ctl_parent.recv()
            except EOFError:
                logging.error("[main] dispatcher died; shutting down")
                break
            # Dispatcher is responsible for informing us that one of its workers died
            if msg[0] == constants.MAIN_WORKER_DIED:
                # -- But we are responsible for the cleanup --
                wid = msg[1]
                logging.error(f"[main] worker {wid} died.")
                old = procs[wid]
                d_end, _ = do_worker_restart(wid, dispatcher_ends, worker_ends, procs, max_msg_len, main_log_queue, old,
                                             False)
                ctl_parent.send((constants.MAIN_NEW_CONN, wid, d_end))
                d_end.close()
                worker_ends[wid].close()

            elif msg[0] == constants.MAIN_RESTART_WORKER:
                wid = msg[1]

                d_end, w_end = do_worker_restart(wid, dispatcher_ends, worker_ends, procs, max_msg_len,
                                                     main_log_queue, None, True)

                ctl_parent.send((constants.MAIN_NEW_CONN, wid, d_end))
                d_end.close()
                w_end.close()
            elif msg[0] == constants.MAIN_SHUTDOWN:
                # Dispatcher tells us to shut the entire system down, so we exit the loop
                break
            elif msg[0] == constants.MAIN_SET_MSG_LEN:
                max_msg_len = msg[1]

                for failed_worker in msg[2]:
                    d_end, w_end = do_worker_restart(failed_worker, dispatcher_ends, worker_ends, procs, max_msg_len,
                                                     main_log_queue, None, False)
                    ctl_parent.send((constants.MAIN_NEW_CONN, failed_worker, dispatcher_ends[failed_worker]))
                    d_end.close()
                    w_end.close()

    except KeyboardInterrupt:
        pass
    finally:
        # -- Lots of cleanup to do in case of exception --
        with contextlib.suppress(Exception):
            if ctl_parent is not None:
                ctl_parent.send((constants.MAIN_SHUTDOWN,))  # tell dispatcher to stop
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
