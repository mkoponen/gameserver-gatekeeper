# Common utility functions

import constants
from os import path, makedirs, unlink

def u8(x: int) -> bytes: return int(x).to_bytes(1, "big", signed=False)
def u32(x: int) -> bytes: return int(x).to_bytes(4, "big", signed=False)
def u64(x: int) -> bytes: return int(x).to_bytes(8, "big", signed=False)

def to_logic_cmd_id(internal_cmd: int) -> int:
    return constants.INTERNAL_TO_PROTO[internal_cmd]

def pick_temp_dir() -> str:
    for base in ("/var/run", "/tmp"):
        candidate = path.join(base, "game_engine")
        try:
            makedirs(candidate, exist_ok=True)
            test = path.join(candidate, ".wtest")
            with open(test, "w") as f:
                f.write("x")
            unlink(test)
            return candidate
        except OSError:
            continue
    raise RuntimeError("No writable temp directory")