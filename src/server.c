#define _POSIX_C_SOURCE 200809L
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <signal.h>
#include <sqlite3.h>
#include <stdarg.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

#define MAX_CLIENTS 128
#define MAX_ROOMS 64
#define NAME 24
#define LINE 1024
#define OUT 65536
#define HISTORY_MAX 50

typedef struct {
    int fd, room;
    bool dead, quitting;
    char nick[NAME + 1];
    char input[LINE + 1];
    size_t used;
    char output[OUT];
    size_t first, last;
    double tokens, updated, quit_at;
} Client;

typedef struct { char name[NAME + 1]; } Room;
static Client clients[MAX_CLIENTS];
static Room rooms[MAX_ROOMS];
static int room_count;
static sqlite3 *db;
static sqlite3_stmt *insert_msg, *get_history, *prune_msg;
static volatile sig_atomic_t stopping;
static unsigned long long accepted, messages, rejected;

static void stop(int sig) { (void)sig; stopping = 1; }
static double monotime(void) {
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return (double)t.tv_sec + (double)t.tv_nsec / 1e9;
}
static int nonblock(int fd) {
    int flags = fcntl(fd, F_GETFL, 0);
    return flags < 0 ? -1 : fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}
static bool live(const Client *c) { return c->fd >= 0 && !c->dead && !c->quitting; }
static void queue(Client *c, const char *s) {
    if (c->dead) return;
    size_t n = strlen(s);
    if (n > OUT - (c->last - c->first)) { c->dead = true; return; }
    if (n > OUT - c->last) {
        memmove(c->output, c->output + c->first, c->last - c->first);
        c->last -= c->first;
        c->first = 0;
    }
    memcpy(c->output + c->last, s, n);
    c->last += n;
}
static void reply(Client *c, const char *fmt, ...) {
    char buf[LINE + 128];
    va_list args;
    va_start(args, fmt);
    int n = vsnprintf(buf, sizeof buf, fmt, args);
    va_end(args);
    if (n >= 0 && (size_t)n < sizeof buf) queue(c, buf);
}
static void fanout(int room, const char *line, const Client *except) {
    for (int i = 0; i < MAX_CLIENTS; i++) {
        Client *c = &clients[i];
        if (live(c) && c->room == room && c != except) queue(c, line);
    }
}
static void announce(Client *c, const char *verb) {
    char buf[128];
    snprintf(buf, sizeof buf, "EVENT #%s %s %s\n", rooms[c->room].name, c->nick, verb);
    fanout(c->room, buf, c);
}
static bool name_ok(const char *s) {
    size_t n = strlen(s);
    if (n == 0 || n > NAME) return false;
    for (; *s; s++) {
        unsigned char ch = (unsigned char)*s;
        if (!((ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') ||
              (ch >= '0' && ch <= '9') || ch == '_' || ch == '-')) return false;
    }
    return true;
}
static Client *find_nick(const char *nick) {
    for (int i = 0; i < MAX_CLIENTS; i++)
        if (live(&clients[i]) && !strcmp(clients[i].nick, nick)) return &clients[i];
    return NULL;
}
static int room_find(const char *name) {
    for (int i = 0; i < room_count; i++) if (!strcmp(rooms[i].name, name)) return i;
    return -1;
}
static int room_create(const char *name) {
    int existing = room_find(name);
    if (existing >= 0) return existing;
    if (room_count == MAX_ROOMS) return -1;
    sqlite3_stmt *s = NULL;
    if (sqlite3_prepare_v2(db, "INSERT OR IGNORE INTO rooms(name) VALUES(?)", -1, &s, NULL) != SQLITE_OK) return -1;
    sqlite3_bind_text(s, 1, name, -1, SQLITE_TRANSIENT);
    int rc = sqlite3_step(s);
    sqlite3_finalize(s);
    if (rc != SQLITE_DONE) return -1;
    snprintf(rooms[room_count].name, sizeof rooms[0].name, "%s", name);
    return room_count++;
}
static bool exec_sql(const char *sql) {
    char *err = NULL;
    int rc = sqlite3_exec(db, sql, NULL, NULL, &err);
    if (rc != SQLITE_OK) fprintf(stderr, "SQLite: %s\n", err ? err : sqlite3_errmsg(db));
    sqlite3_free(err);
    return rc == SQLITE_OK;
}
static bool init_db(const char *path) {
    if (sqlite3_open(path, &db) != SQLITE_OK) return false;
    sqlite3_busy_timeout(db, 1000);
    if (!exec_sql("PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;"
                  "CREATE TABLE IF NOT EXISTS rooms(name TEXT PRIMARY KEY);"
                  "CREATE TABLE IF NOT EXISTS messages(id INTEGER PRIMARY KEY AUTOINCREMENT,"
                  "room TEXT NOT NULL, nick TEXT NOT NULL, ts INTEGER NOT NULL, body TEXT NOT NULL);"
                  "CREATE INDEX IF NOT EXISTS msg_room_id ON messages(room,id);"
                  "INSERT OR IGNORE INTO rooms VALUES('lobby');")) return false;
    sqlite3_stmt *s = NULL;
    if (sqlite3_prepare_v2(db, "SELECT name FROM rooms ORDER BY name='lobby' DESC,name", -1, &s, NULL) != SQLITE_OK) return false;
    int rc;
    while ((rc = sqlite3_step(s)) == SQLITE_ROW) {
        const char *n = (const char *)sqlite3_column_text(s, 0);
        if (!n || !name_ok(n) || room_count == MAX_ROOMS) { sqlite3_finalize(s); return false; }
        snprintf(rooms[room_count++].name, NAME + 1, "%s", n);
    }
    sqlite3_finalize(s);
    if (rc != SQLITE_DONE || room_find("lobby") != 0) return false;
    return sqlite3_prepare_v2(db, "INSERT INTO messages(room,nick,ts,body) VALUES(?,?,?,?)", -1, &insert_msg, NULL) == SQLITE_OK &&
           sqlite3_prepare_v2(db, "SELECT ts,nick,body FROM (SELECT id,ts,nick,body FROM messages WHERE room=? ORDER BY id DESC LIMIT ?) ORDER BY id", -1, &get_history, NULL) == SQLITE_OK &&
           sqlite3_prepare_v2(db, "DELETE FROM messages WHERE room=? AND id < (SELECT id FROM messages WHERE room=? ORDER BY id DESC LIMIT 1 OFFSET 999)", -1, &prune_msg, NULL) == SQLITE_OK;
}
static bool persist(Client *c, const char *body, long long ts) {
    const char *room = rooms[c->room].name;
    if (!exec_sql("BEGIN IMMEDIATE")) return false;
    sqlite3_bind_text(insert_msg, 1, room, -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(insert_msg, 2, c->nick, -1, SQLITE_TRANSIENT);
    sqlite3_bind_int64(insert_msg, 3, ts);
    sqlite3_bind_text(insert_msg, 4, body, -1, SQLITE_TRANSIENT);
    int rc = sqlite3_step(insert_msg);
    sqlite3_reset(insert_msg); sqlite3_clear_bindings(insert_msg);
    if (rc == SQLITE_DONE) {
        sqlite3_bind_text(prune_msg, 1, room, -1, SQLITE_TRANSIENT);
        sqlite3_bind_text(prune_msg, 2, room, -1, SQLITE_TRANSIENT);
        rc = sqlite3_step(prune_msg);
        sqlite3_reset(prune_msg); sqlite3_clear_bindings(prune_msg);
    }
    if (rc == SQLITE_DONE && exec_sql("COMMIT")) return true;
    exec_sql("ROLLBACK");
    return false;
}
static void history(Client *c, int limit) {
    const char *room = rooms[c->room].name;
    reply(c, "OK HISTORY #%s\n", room);
    sqlite3_bind_text(get_history, 1, room, -1, SQLITE_TRANSIENT);
    sqlite3_bind_int(get_history, 2, limit);
    int rc;
    while ((rc = sqlite3_step(get_history)) == SQLITE_ROW && !c->dead) {
        reply(c, "HIST %lld #%s %s %s\n", sqlite3_column_int64(get_history, 0), room,
              sqlite3_column_text(get_history, 1), sqlite3_column_text(get_history, 2));
    }
    sqlite3_reset(get_history); sqlite3_clear_bindings(get_history);
    if (rc != SQLITE_DONE && !c->dead) reply(c, "ERR history unavailable\n");
    reply(c, "END HISTORY\n");
}
static char *word(char **p) {
    while (**p == ' ') ++*p;
    char *start = *p;
    while (**p && **p != ' ') ++*p;
    if (**p) *(*p)++ = 0;
    while (**p == ' ') ++*p;
    return start;
}
static bool rate_ok(Client *c) {
    double now = monotime();
    c->tokens += (now - c->updated) * 5.0;
    if (c->tokens > 20.0) c->tokens = 20.0;
    c->updated = now;
    if (c->tokens < 1.0) { rejected++; return false; }
    c->tokens -= 1.0;
    return true;
}
static void handle(Client *c, char *line) {
    if (!*line) return;
    if (!rate_ok(c)) { reply(c, "ERR rate limit\n"); return; }
    if (*line != '/') {
        long long ts = (long long)time(NULL);
        if (!persist(c, line, ts)) { reply(c, "ERR storage unavailable; message not sent\n"); return; }
        char msg[LINE + 128];
        snprintf(msg, sizeof msg, "MSG %lld #%s %s %s\n", ts, rooms[c->room].name, c->nick, line);
        fanout(c->room, msg, NULL); messages++;
        return;
    }
    char *arg = line;
    char *cmd = word(&arg);
    if (!strcmp(cmd, "/help") && !*arg) {
        reply(c, "OK COMMANDS /nick NAME | /join ROOM | /rooms | /who | /msg NICK TEXT | /history [1-50] | /me TEXT | /ping | /stats | /quit\n");
    } else if (!strcmp(cmd, "/nick")) {
        if (!name_ok(arg) || !strncmp(arg, "guest-", 6)) { reply(c, "ERR invalid nickname (guest- reserved)\n"); return; }
        Client *other = find_nick(arg);
        if (other && other != c) { reply(c, "ERR nickname taken\n"); return; }
        char event[128];
        snprintf(event, sizeof event, "EVENT #%s %s renamed %s\n", rooms[c->room].name, c->nick, arg);
        snprintf(c->nick, sizeof c->nick, "%s", arg);
        fanout(c->room, event, c); reply(c, "OK NICK %s\n", c->nick);
    } else if (!strcmp(cmd, "/join")) {
        if (*arg == '#') arg++;
        if (!name_ok(arg)) { reply(c, "ERR invalid room\n"); return; }
        int room = room_create(arg);
        if (room < 0) { reply(c, "ERR room limit or storage failure\n"); return; }
        if (room != c->room) { announce(c, "left"); c->room = room; announce(c, "joined"); }
        reply(c, "OK JOIN #%s\n", rooms[room].name);
        history(c, 10);
    } else if (!strcmp(cmd, "/rooms") && !*arg) {
        for (int i = 0; i < room_count; i++) {
            int count = 0;
            for (int j = 0; j < MAX_CLIENTS; j++) if (live(&clients[j]) && clients[j].room == i) count++;
            reply(c, "ROOM #%s %d\n", rooms[i].name, count);
        }
        reply(c, "END ROOMS\n");
    } else if (!strcmp(cmd, "/who") && !*arg) {
        for (int i = 0; i < MAX_CLIENTS; i++) if (live(&clients[i]) && clients[i].room == c->room)
            reply(c, "USER %s\n", clients[i].nick);
        reply(c, "END WHO\n");
    } else if (!strcmp(cmd, "/msg")) {
        char *nick = word(&arg);
        Client *target = find_nick(nick);
        if (!target || !*arg) { reply(c, "ERR usage /msg ONLINE_NICK TEXT\n"); return; }
        long long ts = (long long)time(NULL);
        reply(target, "DM %lld %s %s %s\n", ts, c->nick, target->nick, arg);
        if (target != c) reply(c, "DM %lld %s %s %s\n", ts, c->nick, target->nick, arg);
    } else if (!strcmp(cmd, "/history")) {
        char *end;
        long n = *arg ? strtol(arg, &end, 10) : 20;
        if ((*arg && *end) || n < 1 || n > HISTORY_MAX) { reply(c, "ERR history count must be 1-50\n"); return; }
        history(c, (int)n);
    } else if (!strcmp(cmd, "/me") && *arg) {
        char body[LINE + 1];
        snprintf(body, sizeof body, "* %s", arg);
        long long ts = (long long)time(NULL);
        if (!persist(c, body, ts)) { reply(c, "ERR storage unavailable\n"); return; }
        char msg[LINE + 128];
        snprintf(msg, sizeof msg, "MSG %lld #%s %s %s\n", ts, rooms[c->room].name, c->nick, body);
        fanout(c->room, msg, NULL); messages++;
    } else if (!strcmp(cmd, "/ping") && !*arg) {
        reply(c, "OK PONG\n");
    } else if (!strcmp(cmd, "/stats") && !*arg) {
        int n = 0;
        for (int i = 0; i < MAX_CLIENTS; i++) if (live(&clients[i])) n++;
        reply(c, "OK STATS online=%d rooms=%d accepted=%llu messages=%llu rejected=%llu\n", n, room_count, accepted, messages, rejected);
    } else if (!strcmp(cmd, "/quit") && !*arg) {
        announce(c, "left"); reply(c, "OK BYE\n"); c->quitting = true; c->quit_at = monotime();
    } else reply(c, "ERR unknown command or invalid arguments; /help\n");
}
/* TCP is a byte stream: retain incomplete lines across reads. */
static void receive(Client *c) {
    char buf[4096];
    ssize_t n = recv(c->fd, buf, sizeof buf, 0);
    if (n == 0) { c->dead = true; return; }
    if (n < 0) { if (errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR) c->dead = true; return; }
    for (ssize_t i = 0; i < n && live(c); i++) {
        unsigned char b = (unsigned char)buf[i];
        if (b == '\n') {
            if (c->used && c->input[c->used - 1] == '\r') c->used--;
            c->input[c->used] = 0;
            if (strchr(c->input, '\r')) { c->dead = true; break; }
            handle(c, c->input); c->used = 0;
        } else if ((b < 32 && b != '\r') || b > 126 || c->used == LINE) {
            c->dead = true;  /* reject controls, non-ASCII and oversize frames */
        } else c->input[c->used++] = (char)b;
    }
}
static void flush(Client *c) {
    if (c->first == c->last) return;
    ssize_t n = send(c->fd, c->output + c->first, c->last - c->first, 0);
    if (n > 0) { c->first += (size_t)n; if (c->first == c->last) c->first = c->last = 0; }
    else if (n < 0 && errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR) c->dead = true;
}
static void cleanup(void) {
    for (int i = 0; i < MAX_CLIENTS; i++) {
        Client *c = &clients[i];
        if (c->fd < 0) continue;
        if (c->dead || (c->quitting && (c->first == c->last || monotime() - c->quit_at > 5))) {
            if (!c->quitting) announce(c, "left");
            close(c->fd); c->fd = -1;
        }
    }
}
static void accept_clients(int listener) {
    for (int attempts = 0; attempts < 32; attempts++) {
        int fd = accept(listener, NULL, NULL);
        if (fd < 0) { if (errno == EINTR) continue; break; }
        int slot = 0;
        while (slot < MAX_CLIENTS && clients[slot].fd >= 0) slot++;
        if (slot == MAX_CLIENTS || nonblock(fd) < 0) { close(fd); continue; }
        int one = 1;
        setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
        Client *c = &clients[slot];
        memset(c, 0, sizeof *c); c->fd = fd; c->tokens = 20; c->updated = monotime();
        snprintf(c->nick, sizeof c->nick, "guest-%d", slot + 1);
        accepted++;
        reply(c, "OK WELCOME RelayChat/1 %s #lobby; /help\n", c->nick);
        announce(c, "joined");
    }
}
int main(int argc, char **argv) {
    if (argc > 4) { fprintf(stderr, "Usage: %s [port [database [IPv4-bind-address]]]\n", argv[0]); return 1; }
    char *end = NULL;
    long port = argc > 1 ? strtol(argv[1], &end, 10) : 7711;
    const char *path = argc > 2 ? argv[2] : "relaychat.db";
    const char *bind_ip = argc > 3 ? argv[3] : "127.0.0.1";
    struct sockaddr_in addr = {.sin_family = AF_INET, .sin_port = htons((unsigned short)port)};
    if ((end && *end) || port < 1 || port > 65535 || inet_pton(AF_INET, bind_ip, &addr.sin_addr) != 1) { fprintf(stderr, "Invalid port or bind address\n"); return 1; }
    umask(0077); signal(SIGPIPE, SIG_IGN);
    struct sigaction sa = {.sa_handler = stop}; sigemptyset(&sa.sa_mask);
    sigaction(SIGINT, &sa, NULL); sigaction(SIGTERM, &sa, NULL);
    for (int i = 0; i < MAX_CLIENTS; i++) clients[i].fd = -1;
    if (!init_db(path)) { fprintf(stderr, "Database initialization failed\n"); return 1; }
    int listener = socket(AF_INET, SOCK_STREAM, 0), one = 1;
    if (listener < 0 || nonblock(listener) < 0 || setsockopt(listener, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one) < 0 ||
        bind(listener, (struct sockaddr *)&addr, sizeof addr) < 0 || listen(listener, 128) < 0) { perror("listen"); return 1; }
    fprintf(stderr, "RelayChat listening on %s:%ld (plaintext; trusted networks only)\n", bind_ip, port);
    struct pollfd pfds[MAX_CLIENTS + 1];
    while (!stopping) {
        cleanup();
        pfds[0] = (struct pollfd){.fd = listener, .events = POLLIN};
        for (int i = 0; i < MAX_CLIENTS; i++) {
            Client *c = &clients[i];
            pfds[i + 1] = (struct pollfd){.fd = c->dead ? -1 : c->fd, .events = (short)((c->quitting ? 0 : POLLIN) | (c->first < c->last ? POLLOUT : 0))};
        }
        int rc = poll(pfds, MAX_CLIENTS + 1, 500);
        if (rc < 0) { if (errno == EINTR) continue; perror("poll"); break; }
        for (int i = 0; i < MAX_CLIENTS; i++) {
            Client *c = &clients[i]; short ev = pfds[i + 1].revents;
            if (c->fd < 0 || c->dead) continue;
            if (ev & (POLLERR | POLLNVAL)) { c->dead = true; continue; }
            if ((ev & POLLIN) && !c->quitting) receive(c);
            if ((ev & POLLOUT) && !c->dead) flush(c);
            if ((ev & POLLHUP) && !(ev & POLLIN)) c->dead = true;
        }
        if (pfds[0].revents & POLLIN) accept_clients(listener);
    }
    for (int i = 0; i < MAX_CLIENTS; i++) if (clients[i].fd >= 0) close(clients[i].fd);
    close(listener); sqlite3_finalize(insert_msg); sqlite3_finalize(get_history); sqlite3_finalize(prune_msg); sqlite3_close(db);
    return 0;
}
