# Common utility functions
from os import path, makedirs, unlink
import os
import subprocess
import sys
import logging
from collections.abc import Iterable

import constants


def _set_process_priority_and_affinity(
    nice_value: int | None = None,
    cores: int | Iterable[int] | None = None,
) -> None:
    """
    Attempts to set the process nice value and CPU affinity to one or more cores.
    Logs a warning and continues execution if permissions or OS support are lacking.
    """
    if nice_value is not None:
        _set_nice(nice_value)

    if cores is not None:
        core_set = {cores} if isinstance(cores, int) else set(cores)
        if core_set:
            _set_affinity(core_set)


def _set_nice(nice_value: int) -> None:
    if not hasattr(os, "nice") or not hasattr(os, "getpriority"):
        logging.warning("Platform (%s) does not support setting nice value.", sys.platform)
        return

    try:
        # os.nice() increments the current nice value, so calculate the delta
        current_nice = os.getpriority(os.PRIO_PROCESS, 0)
        delta = nice_value - current_nice
        if delta != 0:
            os.nice(delta)
    except PermissionError:
        logging.warning(
            "Insufficient permissions to set nice value to %d (current: %d).",
            nice_value,
            os.getpriority(os.PRIO_PROCESS, 0),
        )
    except OSError as e:
        logging.warning("Failed to set nice value to %d: %s", nice_value, e)


def _set_affinity(cores: set[int]) -> None:
    cores_str = ",".join(str(c) for c in sorted(cores))

    # 1. Linux (and other systems implementing os.sched_setaffinity)
    if hasattr(os, "sched_setaffinity"):
        try:
            os.sched_setaffinity(0, cores)
            return
        except PermissionError:
            logging.warning("Insufficient permissions to set CPU affinity to core(s) %s.", cores_str)
            return
        except (ValueError, OSError) as e:
            logging.warning("Failed to set CPU affinity to core(s) %s: %s", cores_str, e)
            return

    # 2. FreeBSD (Python's os module lacks cpuset_setaffinity, fallback to cpuset CLI)
    if sys.platform.startswith("freebsd"):
        try:
            subprocess.run(
                ["cpuset", "-l", cores_str, "-p", str(os.getpid())],
                check=True,
                capture_output=True,
                text=True,
            )
            return
        except FileNotFoundError:
            logging.warning("FreeBSD 'cpuset' utility not found; CPU affinity not set.")
            return
        except subprocess.CalledProcessError as e:
            err_msg = e.stderr.strip() or str(e)
            logging.warning("FreeBSD cpuset failed for core(s) %s: %s", cores_str, err_msg)
            return
        except OSError as e:
            logging.warning("Unexpected error running cpuset: %s", e)
            return

    # 3. Unsupported platforms (e.g., macOS / Windows)
    logging.warning("Setting CPU affinity is not supported on platform %s.", sys.platform)


def tune_process(nice_val: int | None, reserved_cores: set[int] | None):
    _set_process_priority_and_affinity(nice_val, reserved_cores)


def get_reserved_core_ids() -> set[int]:
    cnt = os.cpu_count()
    if cnt is None:
        return {0}
    else:
        return {cnt - 1}  # Placeholder


def u8(x: int) -> bytes: return int(x).to_bytes(1, "big", signed=False)
def u32(x: int) -> bytes: return int(x).to_bytes(4, "big", signed=False)
def u64(x: int) -> bytes: return int(x).to_bytes(8, "big", signed=False)

def to_logic_cmd_id(internal_cmd: int) -> int:
    return constants.INTERNAL_TO_PROTO[internal_cmd]

def pick_temp_dir(proc_index: int) -> str:
    for base in ("/var/run", "/tmp"):
        candidate = path.join(base, "game_engine")
        try:
            makedirs(candidate, exist_ok=True)
            test = path.join(candidate, f".wtest{proc_index}")
            with open(test, "w") as f:
                f.write("x")
            unlink(test)
            return candidate
        except OSError as e:
            continue
    raise RuntimeError("No writable temp directory")


if __name__ == "__main__":
    print("This is a helper module")