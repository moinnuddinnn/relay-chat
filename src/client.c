#define _POSIX_C_SOURCE 200809L
#include <errno.h>
#include <fcntl.h>
#include <netdb.h>
#include <poll.h>
#include <signal.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <termios.h>
#include <unistd.h>

#define LINE 1024
#define TX 65536
static struct termios saved;
static bool terminal, raw;
static volatile sig_atomic_t stopping;
static char draft[LINE + 1], tx[TX], incoming[4096];
static size_t len, first, last, inlen;
static bool stdin_done, quitting;
static int escape_state;

static void restore(void) {
    if (raw) { tcsetattr(STDIN_FILENO, TCSANOW, &saved); raw = false; }
}
static void stop(int sig) { (void)sig; stopping = 1; }
static bool enable_terminal(void) {
    if (tcgetattr(STDIN_FILENO, &saved) < 0) return false;
    struct termios t = saved;
    t.c_lflag &= (tcflag_t)~(ICANON | ECHO | IEXTEN);
    t.c_iflag &= (tcflag_t)~(IXON | ICRNL);
    t.c_cc[VMIN] = 1; t.c_cc[VTIME] = 0;
    if (tcsetattr(STDIN_FILENO, TCSANOW, &t) < 0) return false;
    raw = true; atexit(restore); return true;
}
static void clear_prompt(void) {
    if (terminal) fputs("\r\033[2K", stdout);
}
static void prompt(void) {
    if (!terminal || quitting) return;
    fputs("\033[36mrelay>\033[0m ", stdout);
    fwrite(draft, 1, len, stdout); fflush(stdout);
}
static void redraw(void) { clear_prompt(); prompt(); }
static void display(const char *s) {
    clear_prompt();
    const char *color = !strncmp(s, "ERR ", 4) ? "\033[31m" :
                        !strncmp(s, "DM ", 3) ? "\033[35m" :
                        !strncmp(s, "MSG ", 4) ? "\033[32m" : "\033[90m";
    if (terminal) fputs(color, stdout);
    fputs(s, stdout);
    if (terminal) fputs("\033[0m", stdout);
    putchar('\n'); prompt(); fflush(stdout);
}
static bool enqueue(const char *s, size_t n) {
    if (n > TX - (last - first)) return false;
    if (n > TX - last) { memmove(tx, tx + first, last - first); last -= first; first = 0; }
    memcpy(tx + last, s, n); last += n; return true;
}
static void submit(void) {
    if (!len) return;
    draft[len] = '\n';
    if (!enqueue(draft, len + 1)) { display("ERR local output queue full"); return; }
    if (len == 5 && !memcmp(draft, "/quit", 5)) { quitting = true; stdin_done = true; }
    if (terminal) { clear_prompt(); }
    len = 0; prompt();
}
static void finish_input(void) {
    if (stdin_done) return;
    if (len) submit();
    if (!quitting) {
        if (!enqueue("/quit\n", 6)) { stopping = 1; return; }
        quitting = true;
    }
    stdin_done = true;
}
static void keyboard(const char *buf, ssize_t n) {
    for (ssize_t i = 0; i < n && !stdin_done; i++) {
        unsigned char ch = (unsigned char)buf[i];
        if (terminal && escape_state) {
            if (escape_state == 1) { escape_state = (ch == '[' || ch == 'O') ? 2 : 0; continue; }
            if (ch >= 0x40 && ch <= 0x7e) escape_state = 0;
            continue;
        }
        if (terminal && ch == 27) { escape_state = 1; continue; }
        if (ch == '\n' || ch == '\r') { submit(); continue; }
        if (terminal && ch == 4) { if (!len) finish_input(); continue; }
        if (terminal && (ch == 8 || ch == 127)) { if (len) len--; redraw(); continue; }
        if (terminal && ch == 21) { len = 0; redraw(); continue; }
        if (ch >= 32 && ch <= 126 && len < LINE) { draft[len++] = (char)ch; if (terminal) redraw(); }
    }
}
static int connect_to(const char *host, const char *port) {
    struct addrinfo hints = {.ai_family = AF_UNSPEC, .ai_socktype = SOCK_STREAM}, *res = NULL;
    int rc = getaddrinfo(host, port, &hints, &res);
    if (rc) { fprintf(stderr, "%s\n", gai_strerror(rc)); return -1; }
    int fd = -1;
    for (struct addrinfo *p = res; p; p = p->ai_next) {
        fd = socket(p->ai_family, p->ai_socktype, p->ai_protocol);
        if (fd >= 0 && connect(fd, p->ai_addr, p->ai_addrlen) == 0) break;
        if (fd >= 0) close(fd);
        fd = -1;
    }
    freeaddrinfo(res);
    if (fd >= 0) {
        int flags = fcntl(fd, F_GETFL, 0);
        if (flags < 0 || fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0) { close(fd); return -1; }
    }
    return fd;
}
int main(int argc, char **argv) {
    if (argc > 3) { fprintf(stderr, "Usage: %s [host [port]]\n", argv[0]); return 1; }
    const char *host = argc > 1 ? argv[1] : "127.0.0.1";
    const char *port = argc > 2 ? argv[2] : "7711";
    signal(SIGPIPE, SIG_IGN);
    struct sigaction sa = {.sa_handler = stop}; sigemptyset(&sa.sa_mask);
    sigaction(SIGINT, &sa, NULL); sigaction(SIGTERM, &sa, NULL);
    /* Avoid suspending while terminal echo is disabled. */
    signal(SIGTSTP, SIG_IGN);
    int fd = connect_to(host, port);
    if (fd < 0) { fprintf(stderr, "Cannot connect to %s:%s\n", host, port); return 1; }
    terminal = isatty(STDIN_FILENO) && isatty(STDOUT_FILENO);
    if (terminal && !enable_terminal()) { close(fd); return 1; }
    prompt();
    int status = 0;
    while (!stopping) {
        struct pollfd p[2] = {{.fd = fd, .events = (short)(POLLIN | (first < last ? POLLOUT : 0))},
                             {.fd = stdin_done ? -1 : STDIN_FILENO, .events = POLLIN}};
        int rc = poll(p, 2, quitting ? 5000 : -1);
        if (rc < 0) { if (errno == EINTR) continue; status = 1; break; }
        if (!rc && quitting) { status = 1; break; }
        if (p[0].revents & (POLLERR | POLLNVAL)) { status = 1; break; }
        if (p[0].revents & (POLLIN | POLLHUP)) {
            char buf[4096]; ssize_t n = recv(fd, buf, sizeof buf, 0);
            if (n == 0) break;
            if (n < 0 && errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR) { status = 1; break; }
            for (ssize_t i = 0; i < n; i++) {
                unsigned char ch = (unsigned char)buf[i];
                if (ch == '\n') { incoming[inlen] = 0; display(incoming); inlen = 0; }
                else if (ch >= 32 && ch <= 126 && inlen < sizeof incoming - 1) incoming[inlen++] = (char)ch;
            }
        }
        if (p[0].revents & POLLOUT) {
            ssize_t n = send(fd, tx + first, last - first, 0);
            if (n > 0) { first += (size_t)n; if (first == last) first = last = 0; }
            else if (n < 0 && errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR) { status = 1; break; }
        }
        if (p[1].revents & (POLLIN | POLLHUP)) {
            char buf[4096]; ssize_t n = read(STDIN_FILENO, buf, sizeof buf);
            if (n > 0) keyboard(buf, n);
            else if (n == 0) finish_input();
            else if (errno != EINTR && errno != EAGAIN) finish_input();
        }
    }
    clear_prompt(); restore(); close(fd);
    if (terminal) puts("Disconnected.");
    return status;
}
