# gameserver-gatekeeper
This collection of two programs is a generic system for multiplayer game servers that attempts to mitigate application-level DDoS attacks. The actual game logic component which the user makes individually for each game is responsible for attacks that abuse the specifics of its game logic, but this component handles the generic attacks, such as flooding session initialization requests. 

The game logic is required to place 13 unsigned bytes of data before any messages it wishes to deliver to the game front-end: One byte representing the command type, 8 bytes for a session identifier it has received from the gatekeeper and 4 bytes for data length, all big-endian. The theoretical limit of 4GB should never be used in production, as the memory will be reserved by Python, leading to an easy attack vector. The game logic should set it to some sensible upper limit with the appropriate command upon connect, and divide the data into chunks itself when necessary. The worker defaults to 64KB unless instructed otherwise. In other regards, the game logic is fully in control of the data contents, whether it be binary or utf-8 encoded JSON, for example. Communications with the front-end must use Websockets only.

The leankeeper binary is the extranet-facing component, and it handles the kinds of attacks that intend to bloat the service's memory consumption. Python would already have reserved too much memory for the session by the time it had enough information to tell that this session is abusive. So, leankeeper does it with extremely small and fixed memory footprint, and then passes anything that survives the first check to the Python code, which does the more advanced checks that benefit from a higher level language. If you want to do this with advanced firewall rules instead, you can optionally configure the python component to connect directly to extranet.

Connect the game logic component to the path denoted by LOGIC_SOCK_RELATIVE_DIR in config. It is placed on /var/run if your user has the rights for it, or /tmp if not.

The project is designed so that DDoS attacks against the game server don't take out your entire physical server that may be doing more important things at the same time. It is not an absolute guarantee that the game experience itself cannot be interfered with while the attack lasts. It aims to avoid the collateral damage.

The structure of the architecture is as follows:

## Architecture
```mermaid
flowchart LR
    client([extranet client])
    subgraph host["game server host"]
        lk["leankeeper (C)"]
        w["worker ×N (Python)"]
        d["dispatcher (Python)<br/>per-worker queue + writer thread"]
        main["main / supervisor<br/>holds msg cap"]
        log["logger"]
        hf[("handoff files")]
    end
    logic(["game logic (yours)"])

    client -->|tcp_public| lk
    lk -->|"lk_chan · SCM_RIGHTS"| w
    w -->|"wk_pipe up"| d
    d -->|"wk_pipe down"| w
    d ---|"logic_sock (duplex)"| logic
    main ---|"ctl_pipe (duplex)"| d
    main -.->|"spawn + fds + cap"| w
    w -.->|log_queue| log
    d -.->|log_queue| log
    w -.->|handoff_file| hf
    hf -.-> w
```
