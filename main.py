# type: ignore[unreachable-code]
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
#import constants

UDS_PATH = utils.pick_temp_dir() + "/" + config.LOGIC_SOCK_RELATIVE_DIR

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
# Entry point
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    main_log_queue = multiprocessing.Queue(-1)
    log_proc = multiprocessing.Process(target=logger.listener_process, args=(main_log_queue,))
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
            target=dispatcher.start_dispatcher_process,
            args=(dispatcher_ends, cid_to_worker, ctl_dispatcher))
        p0.start(); procs[0] = p0

        for i in range(1, num_workers + 1):
            p = multiprocessing.Process(
                target=worker.start_worker_process,
                args=(i, "0.0.0.0", config.PUBLIC_PORT, worker_ends[i], main_log_queue))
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
                    target=worker.start_worker_process,
                    args=(wid, "0.0.0.0", config.PUBLIC_PORT, w_end, main_log_queue))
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