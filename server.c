// server.c
// Multi-client TCP Chat Server (epoll, non-blocking, timerfd)
// Features:
//  - multiple clients with epoll
//  - /nick <name> to set nickname
//  - /list to list active users
//  - idle timeout (disconnects inactive clients)
//  - logging to chat.log with timestamps
//  - works with `nc host port` clients
//
// Compile: make
// Run:   ./chat_server 12345
// Test:  nc 127.0.0.1 12345

#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <errno.h>
#include <time.h>
#include <fcntl.h>
#include <stdarg.h>
#include <stdint.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/timerfd.h>
#include <signal.h>

#define MAX_EVENTS 64
#define MAX_CLIENTS 1024
#define BUFSIZE 4096
#define NICKLEN 32
#define IDLE_TIMEOUT 300   // seconds
#define TIMER_INTERVAL 5   // seconds (how often we sweep for idle clients)

static int logfd = -1;
static int running = 1;

typedef struct client {
    int fd;
    char nick[NICKLEN];
    char buf[BUFSIZE];
    int buf_len;
    time_t last_active;
    struct sockaddr_in addr;
} client_t;

client_t *clients[MAX_CLIENTS];
int listen_fd = -1;
int epoll_fd = -1;

void log_msg(const char *fmt, ...) {
    if (logfd < 0) return;
    char out[1024];
    time_t t = time(NULL);
    struct tm tm;
    localtime_r(&t, &tm);
    char ts[64];
    strftime(ts, sizeof(ts), "%Y-%m-%d %H:%M:%S", &tm);

    va_list ap;
    va_start(ap, fmt);
    (void)vsnprintf(out, sizeof(out), fmt, ap); // intentionally ignore return value
    va_end(ap);

    dprintf(logfd, "[%s] %s\n", ts, out);
}

void close_client(int idx) {
    if (!clients[idx]) return;
    client_t *c = clients[idx];
    char ip[INET_ADDRSTRLEN];
    inet_ntop(AF_INET, &c->addr.sin_addr, ip, sizeof(ip));
    log_msg("Disconnect client fd=%d nick=%s ip=%s port=%d",
            c->fd,
            c->nick[0] ? c->nick : "(no nick)",
            ip,
            ntohs(c->addr.sin_port));
    epoll_ctl(epoll_fd, EPOLL_CTL_DEL, c->fd, NULL);
    close(c->fd);
    free(c);
    clients[idx] = NULL;
}

int add_client(int fd, struct sockaddr_in *addr) {
    // find free slot
    int i;
    for (i = 0; i < MAX_CLIENTS; ++i) if (!clients[i]) break;
    if (i == MAX_CLIENTS) return -1;
    client_t *c = calloc(1, sizeof(client_t));
    c->fd = fd;
    c->buf_len = 0;
    c->last_active = time(NULL);
    memcpy(&c->addr, addr, sizeof(*addr));
    clients[i] = c;
    return i;
}

void broadcast_except(int except_fd, const char *msg, size_t len) {
    for (int i = 0; i < MAX_CLIENTS; ++i) {
        if (!clients[i]) continue;
        int fd = clients[i]->fd;
        if (fd == except_fd) continue;
        ssize_t r = send(fd, msg, len, MSG_NOSIGNAL);
        (void)r;
    }
}

void send_to_client_fd(int fd, const char *msg) {
    send(fd, msg, strlen(msg), MSG_NOSIGNAL);
}

void handle_command(client_t *c, const char *line) {
    if (strncmp(line, "/nick ", 6) == 0) {
        const char *name = line + 6;
        while (*name && (*name == ' ')) name++;
        char clean[NICKLEN];
        snprintf(clean, sizeof(clean), "%s", name);
        // trim newline and CR
        char *nl = strchr(clean, '\n');
        if (nl) *nl = '\0';
        nl = strchr(clean, '\r');
        if (nl) *nl = '\0';
        if (strlen(clean) == 0) {
            send_to_client_fd(c->fd, "Usage: /nick <name>\n");
            return;
        }
        // set nick
        strncpy(c->nick, clean, NICKLEN-1);
        c->nick[NICKLEN-1] = '\0';
        char tmsg[128];
        snprintf(tmsg, sizeof(tmsg), "Your nick is now: %s\n", c->nick);
        send_to_client_fd(c->fd, tmsg);
        log_msg("Client fd=%d set nick=%s", c->fd, c->nick);
        return;
    }
    if (strncmp(line, "/list", 5) == 0) {
        char out[4096];
        int off = 0;
        off += snprintf(out+off, sizeof(out)-off, "Active users:\n");
        for (int i = 0; i < MAX_CLIENTS; ++i) {
            if (!clients[i]) continue;
            char ip[INET_ADDRSTRLEN];
            inet_ntop(AF_INET, &clients[i]->addr.sin_addr, ip, sizeof(ip));
            const char *nick = clients[i]->nick[0] ? clients[i]->nick : "(no nick)";
            off += snprintf(out+off, sizeof(out)-off, " - %s @ %s:%d (fd %d)\n",
                            nick, ip, ntohs(clients[i]->addr.sin_port), clients[i]->fd);
            if (off >= (int)sizeof(out)-100) break;
        }
        send_to_client_fd(c->fd, out);
        return;
    }
    send_to_client_fd(c->fd, "Unknown command\n");
}

void process_line(client_t *c, const char *line) {
    if (line[0] == '/') {
        handle_command(c, line);
        return;
    }
    // normal message -> broadcast
    char fullmsg[BUFSIZE + NICKLEN + 32];
    const char *sender = c->nick[0] ? c->nick : "anon";
    snprintf(fullmsg, sizeof(fullmsg), "%s: %s\n", sender, line);
    broadcast_except(c->fd, fullmsg, strlen(fullmsg));
    // also log
    char ip[INET_ADDRSTRLEN];
    inet_ntop(AF_INET, &c->addr.sin_addr, ip, sizeof(ip));
    log_msg("%s@%s:%d => %s", sender, ip, ntohs(c->addr.sin_port), line);
}

void set_nonblocking(int fd) {
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags == -1) flags = 0;
    fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}

int find_client_index_by_fd(int fd) {
    for (int i = 0; i < MAX_CLIENTS; ++i) if (clients[i] && clients[i]->fd == fd) return i;
    return -1;
}

void handle_client_read(int idx) {
    client_t *c = clients[idx];
    if (!c) return;
    char tmp[BUFSIZE];
    ssize_t n = recv(c->fd, tmp, sizeof(tmp), 0);
    if (n <= 0) {
        if (n == 0 || (errno != EAGAIN && errno != EWOULDBLOCK)) {
            close_client(idx);
        }
        return;
    }
    c->last_active = time(NULL);

    // append to buffer
    int copy = (int)n;
    if (c->buf_len + copy >= BUFSIZE - 1) copy = BUFSIZE - 1 - c->buf_len;
    memcpy(c->buf + c->buf_len, tmp, copy);
    c->buf_len += copy;
    c->buf[c->buf_len] = '\0';

    // process full lines
    char *line_start = c->buf;
    char *nl;
    while ((nl = memchr(line_start, '\n', c->buf + c->buf_len - line_start))) {
        size_t linelen = nl - line_start + 1; // include newline
        char line[BUFSIZE];
        memcpy(line, line_start, linelen);
        line[linelen] = '\0';
        // sanitize CRLF
        if (linelen > 0 && line[linelen-1] == '\n') line[linelen-1] = '\0';
        if (linelen > 1 && line[linelen-2] == '\r') line[linelen-2] = '\0';

        // process
        process_line(c, line);

        line_start = nl + 1;
    }

    // move leftover to beginning
    int remain = (int)(c->buf + c->buf_len - line_start);
    if (remain > 0) memmove(c->buf, line_start, remain);
    c->buf_len = remain;
    c->buf[c->buf_len] = '\0';
}

void sigint_handler(int s) {
    (void)s;
    running = 0;
}

int main(int argc, char **argv) {
    if (argc != 2) {
        fprintf(stderr, "Usage: %s <port>\n", argv[0]);
        exit(1);
    }
    signal(SIGINT, sigint_handler);
    int port = atoi(argv[1]);

    logfd = open("chat.log", O_CREAT | O_APPEND | O_WRONLY, 0644);
    if (logfd < 0) {
        perror("open log");
        exit(1);
    }

    listen_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd < 0) { perror("socket"); exit(1); }
    int yes = 1;
    setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));
    set_nonblocking(listen_fd);

    struct sockaddr_in srv = {0};
    srv.sin_family = AF_INET;
    srv.sin_addr.s_addr = INADDR_ANY;
    srv.sin_port = htons(port);
    if (bind(listen_fd, (struct sockaddr*)&srv, sizeof(srv)) < 0) {
        perror("bind"); exit(1);
    }
    if (listen(listen_fd, 128) < 0) {
        perror("listen"); exit(1);
    }

    epoll_fd = epoll_create1(0);
    if (epoll_fd < 0) { perror("epoll_create1"); exit(1); }

    struct epoll_event ev = {0};
    ev.events = EPOLLIN;
    ev.data.fd = listen_fd;
    if (epoll_ctl(epoll_fd, EPOLL_CTL_ADD, listen_fd, &ev) < 0) { perror("epoll_ctl add listen"); exit(1); }

    /* timerfd for periodic idle sweep */
    int tfd = timerfd_create(CLOCK_MONOTONIC, TFD_NONBLOCK);
    if (tfd < 0) { perror("timerfd_create"); exit(1); }
    struct itimerspec it = {0};
    it.it_interval.tv_sec = TIMER_INTERVAL;
    it.it_value.tv_sec = TIMER_INTERVAL;
    if (timerfd_settime(tfd, 0, &it, NULL) < 0) { perror("timerfd_settime"); exit(1); }
    ev.events = EPOLLIN;
    ev.data.fd = tfd;
    if (epoll_ctl(epoll_fd, EPOLL_CTL_ADD, tfd, &ev) < 0) { perror("epoll_ctl add timerfd"); exit(1); }

    log_msg("Server starting on port %d", port);
    printf("Server listening on port %d\n", port);

    struct epoll_event events[MAX_EVENTS];

    while (running) {
        int n = epoll_wait(epoll_fd, events, MAX_EVENTS, -1);
        if (n < 0) {
            if (errno == EINTR) continue;
            perror("epoll_wait");
            break;
        }
        for (int i = 0; i < n; ++i) {
            int fd = events[i].data.fd;
            if (fd == listen_fd) {
                /* accept loop */
                while (1) {
                    struct sockaddr_in cliaddr;
                    socklen_t alen = sizeof(cliaddr);
                    int cfd = accept(listen_fd, (struct sockaddr*)&cliaddr, &alen);
                    if (cfd < 0) {
                        if (errno == EAGAIN || errno == EWOULDBLOCK) break;
                        perror("accept");
                        break;
                    }
                    set_nonblocking(cfd);
                    struct epoll_event cev = {0};
                    cev.events = EPOLLIN | EPOLLET;
                    cev.data.fd = cfd;
                    if (epoll_ctl(epoll_fd, EPOLL_CTL_ADD, cfd, &cev) < 0) {
                        perror("epoll_ctl add client");
                        close(cfd);
                        continue;
                    }
                    int idx = add_client(cfd, &cliaddr);
                    if (idx < 0) {
                        send(cfd, "Server full\n", 11, MSG_NOSIGNAL);
                        close(cfd);
                        continue;
                    }
                    char ip[INET_ADDRSTRLEN];
                    inet_ntop(AF_INET, &cliaddr.sin_addr, ip, sizeof(ip));
                    log_msg("Accepted fd=%d from %s:%d (idx=%d)", cfd, ip, ntohs(cliaddr.sin_port), idx);
                    send_to_client_fd(cfd, "Welcome! Set your nick: /nick <name>\n");
                }
            } else if (fd == tfd) {
                /* timer fired -> idle sweep */
                uint64_t expirations;
                ssize_t __r = read(tfd, &expirations, sizeof(expirations)); // clear
                (void)__r;
                time_t now = time(NULL);
                for (int j = 0; j < MAX_CLIENTS; ++j) {
                    if (!clients[j]) continue;
                    if (now - clients[j]->last_active > IDLE_TIMEOUT) {
                        send_to_client_fd(clients[j]->fd, "You were disconnected due to inactivity.\n");
                        close_client(j);
                    }
                }
            } else {
                /* client data */
                int idx = find_client_index_by_fd(fd);
                if (idx == -1) {
                    epoll_ctl(epoll_fd, EPOLL_CTL_DEL, fd, NULL);
                    close(fd);
                    continue;
                }
                if (events[i].events & (EPOLLHUP | EPOLLERR)) {
                    close_client(idx);
                } else if (events[i].events & EPOLLIN) {
                    handle_client_read(idx);
                }
            }
        }
    }

    /* cleanup */
    log_msg("Server shutting down");
    for (int i = 0; i < MAX_CLIENTS; ++i) if (clients[i]) close_client(i);
    if (listen_fd >= 0) close(listen_fd);
    if (epoll_fd >= 0) close(epoll_fd);
    if (logfd >= 0) close(logfd);
    printf("Server stopped\n");
    return 0;
}
