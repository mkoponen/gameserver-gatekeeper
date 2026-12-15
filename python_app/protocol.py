# Protocol-level opcodes (traffic layer <-> game logic, stable contract)
PROTO_TO_CLIENT   = 0x00
PROTO_INSTALL_STATE = 0x01
PROTO_CLIENT_DISCONNECT = 0x02
PROTO_SWITCH_CID = 0x03 # Game Logic must handle forged old cid gracefully, so check before you .pop and treat as new


if __name__ == "__main__":
    print("This is a helper module")