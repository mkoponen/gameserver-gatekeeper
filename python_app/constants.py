import protocol

# Note that all numbers represented in bytes are big-endian even if the comment doesn't mention it.

# Ranges 0xc0-0xdf are for commands going thorugh dispatcher, 0xe0-0xff are for replies. 0x00-0xbf are for game logic to
# define it however it wants.

DISPATCHER_CMD_QUERYCID = 0xc0
DISPATCHER_CMD_STORECID = 0xc1
DISPATCHER_CMD_TOLOGIC = 0xc2
DISPATCHER_CMD_CLAIMCID  = 0xc3   # cid(8) + holder_worker_id(1)
DISPATCHER_CMD_HANDOFF_DONE = 0xc4   # cid(8)
DISPATCHER_CMD_HANDOFF_REQUEST = 0xc5   # cid(8) + requester_worker_id(1)
DISPATCHER_CMD_INSTALL_STATE = 0xc6
DISPATCHER_CMD_CLIENT_DISCONNECT = 0xc7
DISPATCHER_CMD_HEARTBEAT = 0xc8
DISPATCHER_CMD_SWITCH_CID = 0xc9
DISPATCHER_CMD_SET_MSG_LEN = 0xca

DISPATCHER_RESPONSE_ABORT          = 0xe0
DISPATCHER_RESPONSE_OK_SAME        = 0xe1
DISPATCHER_RESPONSE_OK_RENEW       = 0xe2
DISPATCHER_RESPONSE_OK_TRANSFER    = 0xe3   # holder_worker_id(1)
DISPATCHER_RESPONSE_TRANSFER_DONE  = 0xe4   # cid(8)

WORKER_INVALIDATE_ALL_CIDS = 0x01
WORKER_SET_MSG_CAP = 0x02

MAIN_RESTART_WORKER = 0x01
MAIN_WORKER_DIED = 0x02
MAIN_SHUTDOWN = 0x03
MAIN_NEW_CONN = 0x04
MAIN_SET_MSG_LEN = 0x05

DISPATCHER_Q_WORKER_EVENT = 0x01
DISPATCHER_Q_WORKER_CLOSED = 0x02

INITIAL_MSG_LEN_LIMIT = 65535
MAX_PENDING = 1024
MSG_LENGTH_MIN_SIZE = 64

WS_IDLE_TIMEOUT   = 90.0   # max silence between frames; a thinking player is legitimately idle
WS_PING_INTERVAL  = 30.0   # server-initiated ping cadence
WS_PONG_MIN_GAP   = 1.0    # coalesce pong replies (RFC 6455 permits this)

INTERNAL_TO_PROTO = {
    DISPATCHER_CMD_TOLOGIC:             protocol.PROTO_TO_CLIENT,
    DISPATCHER_CMD_INSTALL_STATE:       protocol.PROTO_INSTALL_STATE,
    DISPATCHER_CMD_CLIENT_DISCONNECT:   protocol.PROTO_CLIENT_DISCONNECT,
    DISPATCHER_CMD_SWITCH_CID:          protocol.PROTO_SWITCH_CID,
}

HANDOFF_MAGIC: bytes = b"HOF1"
HANDOFF_VERSION = 0


if __name__ == "__main__":
    print("This is a helper module")