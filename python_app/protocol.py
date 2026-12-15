# Protocol-level opcodes (traffic layer <-> game logic, stable contract)
PROTO_TO_CLIENT   = 0x00
PROTO_INSTALL_STATE = 0x01
PROTO_CLIENT_DISCONNECT = 0x02
PROTO_SWITCH_CID = 0x03 # Game Logic must handle forged old cid gracefully, so check before you .pop and treat as new.
PROTO_SET_MSG_CAP = 0x04 # Trying to set a cap smaller than 64 bytes is forced to 64.

# Above 0xc0 is reserved for internal use

# Note that CID 0 represents the game logic for the relevant commands like set msg cap. Gatekeeper will never allow a
# client to have it, nor any low byte of 0.

# This is the list of messages that apply to logic and should then have cid 0
ALLOWED_LOGIC_MESSAGES = (PROTO_SET_MSG_CAP,)

if __name__ == "__main__":
    print("This is a helper module")