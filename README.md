# RelayChat 1.0

A small multi-user TCP chat system in C11, inspired by Salvatore Sanfilippo's [Smallchat](https://github.com/antirez/smallchat). This is an independent implementation, not an upstream fork or official release. It retains the teaching project’s single-process, readiness-driven fan-out model while adding explicit framing, backpressure, rooms, private messages and durable history.

**Security boundary:** This is an educational, trusted-local-network application, not a production messenger. The server binds to loopback by default. Traffic is plaintext, nicknames are not authenticated, all rooms are public, and direct messages are not end-to-end encrypted. Do not expose the TCP port to the public Internet. Do not use it for sensitive conversations.

## 1. Build and run (Ubuntu/Debian)

```sh
sudo apt update
sudo apt install build-essential libsqlite3-dev python3
make
make test
```

Start the server in one terminal:

```sh
./relay-server
```

Open two additional terminals in the project directory:

```sh
./relay-client
```

In the first client:

```text
/nick alice
/join programming
Hello Bob!
```

In the second client:

```text
/nick bob
/join programming
Hello Alice!
/msg alice This is a direct message.
/history 10
```

The second user receives the recent room history upon joining. Press Ctrl+C to exit a client, or use `/quit` for a graceful protocol disconnect. The terminal client provides asynchronous colored output, basic append/backspace editing, Ctrl+U to clear the draft, and Ctrl+D on an empty draft to quit. It also accepts piped input. It does not yet implement full cursor editing, Unicode, or command recall.

### Configuration

```sh
./relay-server [port [database [IPv4-bind-address]]]
./relay-client [host [port]]
```

Defaults: TCP port `7711`, database `relaychat.db`, bind `127.0.0.1`.

```sh
./relay-server 9000 my-chat.db 127.0.0.1
./relay-client localhost 9000
```

For experiments on a trusted private LAN, explicitly select a private interface IP or `0.0.0.0` (all interfaces), and configure your firewall to restrict access. This is not recommended for an untrusted network. For remote access without exposing this plaintext port, keep the server bound to localhost and use an authenticated SSH tunnel:

```sh
ssh -N -L 17711:127.0.0.1:7711 user@server-host
# on another local terminal
./relay-client 127.0.0.1 17711
```

SSH protects the tunnel transport, not messages from the chat server or other authorized users; it does not provide per-chat identity or end-to-end encryption.

Netcat also works (`nc 127.0.0.1 7711`), because the protocol is line-oriented. Telnet negotiation bytes are rejected; use netcat or the native client.

## 2. Commands

| Command | Meaning |
|---|---|
| `/nick alice` | Set a unique, case-sensitive online nickname |
| `/join dev` | Create or join a room; leave the previous room; load 10 messages |
| `/rooms` | List all public rooms and membership counts |
| `/who` | List users in the current room |
| `/msg bob hello` | Send a live DM to an online nickname, even across rooms |
| `/history 25` | Return up to 25 most recent messages in the current room |
| `/me waves` | Broadcast and save an action message |
| `/ping` | Liveness check |
| `/stats` | Current online count, rooms, accepted connections, public messages, rate-limit rejects (since process start) |
| `/help` | Show command summary |
| `/quit` | Queue farewell and close connection |
| `hello` | Send normal text to the current room, including an echo to the sender |

## 3. Architecture

```text
Client A                  Client B                   Client C
termios + poll            termios + poll             netcat
    | TCP                     | TCP                    | TCP
    +-------------------------+------------------------+
                              |
                    listening socket
                              |
                      poll() event loop
                              |
                +-------------+--------------+
                |                            |
        per-client RX buffer          per-client TX queue
                |                            ^
           line decoder                      |
                |                            |
          command handler ----- room fan-out +
                |               or direct message
                |
          prepared SQLite statements
                |
            relaychat.db
```

The server owns all shared chat state on one thread. Unlike a thread-per-connection design, handlers do not race each other and no application mutex is required. The trade-off is that synchronous database operations can delay all clients. SQLite runs in WAL mode with a one-second busy timeout; writes are transactional and errors prevent room messages from being announced as successful.

### 3.1 Event-driven I/O

Each iteration builds a `pollfd` array. The listener is registered for `POLLIN`; client sockets are registered for `POLLIN`, plus `POLLOUT` only when their queues have data. All accepted sockets are nonblocking. A writable socket is not necessarily able to accept an entire message, so `flush()` advances an offset by the number of bytes actually written. `EAGAIN`, `EWOULDBLOCK` and `EINTR` are treated as retryable. Disconnects are deferred until cleanup so the current traversal cannot accidentally reuse a slot. The accept loop and each read are bounded for basic fairness.

Unlike `select()`, `poll()` does not use an `FD_SETSIZE`-limited bitset. This implementation still scans a fixed-size array and intentionally caps connections at 128. `epoll` or `kqueue` would be appropriate for much larger deployments.

### 3.2 TCP framing

TCP provides an ordered byte stream, not messages. For example, the following reads are equivalent:

```text
read 1: /nick al     read 2: ice\nhello\n
read 1: /nick alice\nhello\n
```

Each client has an input accumulator. `receive()` reads up to 4096 bytes and emits each completed newline-delimited frame, preserving unfinished frames for later. CRLF is accepted. Invalid control characters, NUL, non-ASCII bytes and overlong frames result in disconnects, protecting the text protocol and terminal from injected escape sequences. The maximum is 1024 bytes before LF (including optional CR).

### 3.3 Fan-out and backpressure

For a public message, the server first commits it to the database. It then visits online clients in the sender's room and enqueues the formatted message for each, including the sender. This is O(C) per broadcast, where C is the number of client slots. Direct messages instead resolve a nickname and enqueue to the two participants only. Each client has a 64 KiB bounded output queue. If an enqueue would exceed that capacity, the recipient is marked for disconnection rather than silently dropping part of a frame or allocating unbounded memory. This is a deliberate slow-consumer policy.

### 3.4 Persistence

SQLite tables:

```sql
CREATE TABLE rooms(name TEXT PRIMARY KEY);
CREATE TABLE messages(
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    room TEXT NOT NULL,
    nick TEXT NOT NULL,
    ts INTEGER NOT NULL,
    body TEXT NOT NULL
);
CREATE INDEX msg_room_id ON messages(room,id);
```

Room names and public chat history survive restarts. On each insert, old rows are pruned so only the latest 1,000 public messages per room remain. A history query uses the room index to select the most recent N rows and returns them in chronological insertion order. All user-supplied SQL values are bound parameters. Direct messages are not inserted into SQLite, but the server can still see them in memory. Database files are created under a restrictive umask; they are not encrypted at rest. Logical deletion is not guaranteed secure erasure, and external copies/backups may retain history. Use a dedicated database, not an arbitrary untrusted database file.

### 3.5 Limits and failure policies

| Resource | Limit |
|---|---:|
| Simultaneous client connections | 128 |
| Persistent rooms (including lobby) | 64 |
| Nickname / room name | 24 ASCII letters, digits, underscore or hyphen |
| Input frame before newline | 1024 bytes |
| Per-client outgoing queue | 65,536 bytes |
| History query | 50 messages |
| Persisted public messages per room | 1,000 |
| Per-connection rate | 5 nonempty commands/messages per second, burst 20 |

Guest nicknames `guest-N` are reserved. Names are case-sensitive. A token bucket uses monotonic time and is per connection, not per IP; reconnecting resets it. Rooms remain in the database even when empty, and there is no room deletion command. Connection and message counts are process-local. Failed DB writes are rejected. The server uses SIGINT/SIGTERM for shutdown and ignores SIGPIPE. It does not attempt to drain all queues at shutdown.

## 4. Wire protocol (RelayChat/1)

Client -> server: one ASCII text command or message terminated by LF (or CRLF).

Server -> client: one ASCII response/event terminated by LF. Timestamps are Unix seconds. The final body field consumes the remainder of the line; split only the fixed header fields. Responses and unsolicited events can interleave across requests. There are no request IDs. Do not issue concurrent history requests if your client expects to correlate responses. The server sends each command's response in order in the event loop.

```text
OK WELCOME RelayChat/1 guest-1 #lobby; /help
OK NICK alice
OK JOIN #dev
OK HISTORY #dev
HIST 1790000000 #dev bob older text
END HISTORY
MSG 1790000001 #dev alice hello
DM 1790000002 bob alice direct message
EVENT #dev bob joined
EVENT #dev bob left
EVENT #dev bob renamed robert
ROOM #dev 2
END ROOMS
USER alice
END WHO
OK PONG
OK STATS online=2 rooms=2 accepted=2 messages=1 rejected=0
ERR nickname taken
OK BYE
```

`OK`, `ERR`, `EVENT`, `MSG`, `DM`, `HIST`, `ROOM`, `USER` and `END` are record prefixes. The welcome, nick, join and bye events are useful for future graphical clients. DM echoes confirm enqueueing, not delivery or reading.

## 5. Files and extension points

```text
relaychat/
  Makefile
  README.md
  .gitignore
  src/
    server.c       socket event loop, state, framing, routing, database
    client.c       TCP connection, terminal handling, asynchronous I/O
  tests/
    integration.py black-box socket and persistence tests
```

Key server functions: `accept_clients`, `receive`, `handle`, `fanout`, `queue`, `flush`, `persist`, `history`, `cleanup`. To add a command, extend `handle()` and update `/help`, the protocol documentation and the integration tests. To change the storage model, isolate changes in `init_db()`, `persist()` and `history()`.

## 6. Tests

```sh
make test
```

The suite launches a real server on a temporary local port/database. It tests public fan-out and sender echo, fragmented and coalesced TCP reads, nickname validation, room isolation, DM isolation and non-persistence, persistent rooms/history across restarts, member listings, stats, malformed frame rejection, rate limiting, graceful quit, the native C client with piped input, and 32 simultaneous peers.

For manual testing, run `./relay-client` in multiple terminals and type a partial draft while another client sends messages. Check that asynchronous output leaves your draft intact. Automated tests do not establish large-scale throughput, terminal behavior across all emulators, or security against determined attackers.

## 7. Comparison and roadmap

Smallchat's educational README explicitly discusses adding buffering, a dictionary, terminal editing, channels, advanced I/O multiplexing and encryption. RelayChat implements buffering, channels, SQLite history and a `poll()` loop as an independent exercise, rather than submitting a feature PR to the teaching repository.

Potential next iterations: authenticated accounts (password hashing using an established library), TLS, room membership and roles, private channels, message IDs and delivery acknowledgments, UTF-8 validation, full terminal editing with a library, epoll, indexed client/room lookup, asynchronous persistence, observability, reconnect handling and a WebSocket-based browser client. None of these are claimed to be implemented in version 1.0.

## Reference

Salvatore Sanfilippo, Smallchat: https://github.com/antirez/smallchat. See its README, `smallchat-server.c`, and `smallchat-client.c` for the original educational architecture. No upstream source code is included in this archive; RelayChat independently implements the ideas.
