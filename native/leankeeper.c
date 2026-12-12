/* front.c — cheap-reject TCP front end.
 * Accepts, applies O(1) admission policy, passes the fd to a worker via
 * SCM_RIGHTS, and forgets it. No per-connection heap allocation.
 *
 *   cc -O2 -Wall -Wextra -o front front.c
 *   ./front [port] [uds_path] [ip_burst] [ip_rate]
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <errno.h>
#include <unistd.h>
#include <fcntl.h>
#include <signal.h>
#include <poll.h>
#include <time.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <sys/stat.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <arpa/inet.h>

#define MAX_WORKERS   256          /* matches the 8-bit worker id in the cid */
#define IP_BITS       13
#define IP_SIZE       (1u << IP_BITS)
#define IP_PROBE      8
#define IP_STALE_MS   60000
#define ACCEPT_BURST  64           /* fairness cap per poll round */
#define REG_DEADLINE  2000         /* unregistered channel timeout, ms */
#define BACKLOG       1024

#define KIND_CONN     0x01         /* front -> worker: here is a client fd */

static struct {
    uint16_t    port;
    const char *uds;
    uint32_t    ip_burst, ip_rate;      /* per-source-IP token bucket */
    uint32_t    gl_burst, gl_rate;      /* global backstop */
} cfg = { 8080, "/tmp/game_front.sock", 20, 5, 10000, 5000 };

/* ---- per-IP table: fixed size, open addressed, no malloc ---------------- */

typedef struct {
    uint32_t addr;        /* IPv4, network order; 0 = empty */
    uint64_t last_ms;
    uint32_t tokens;
} ip_ent;

static ip_ent ips[IP_SIZE];

typedef struct { int fd; int reg; uint8_t wid; uint64_t since; uint64_t passed; } worker_t;
static worker_t workers[MAX_WORKERS];
static int rr_cursor;

static struct {
    uint64_t accepted, passed, rej_ip, rej_global, rej_noworker, rej_send, total_events;
} st;

static volatile sig_atomic_t stop_flag;
static void on_sig(int s) { (void)s; stop_flag = 1; }

static uint64_t now_ms(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000u + (uint64_t)(ts.tv_nsec / 1000000);
}

static void set_nb_cloexec(int fd)
{
    int f = fcntl(fd, F_GETFL, 0);
    if (f >= 0) (void)fcntl(fd, F_SETFL, f | O_NONBLOCK);
    f = fcntl(fd, F_GETFD, 0);
    if (f >= 0) (void)fcntl(fd, F_SETFD, f | FD_CLOEXEC);
}

/* Refill only by whole tokens' worth of elapsed time, so the fractional
 * remainder is not discarded on every call. Getting this wrong makes a
 * drained bucket never refill under sustained load. */
static int bucket_take(uint32_t *tokens, uint64_t *last, uint64_t now,
                       uint32_t rate, uint32_t burst)
{
    uint64_t add = (now - *last) * rate / 1000u;
    if (add >= burst) {
        *tokens = burst;
        *last   = now;
    } else if (add > 0) {
        *tokens += (uint32_t)add;
        *last   += add * 1000u / rate;
    }
    if (*tokens == 0) return 0;
    (*tokens)--;
    return 1;
}

static ip_ent *ip_slot(uint32_t addr, uint64_t now)
{
    uint32_t h = (uint32_t)(addr * 2654435761u) >> (32 - IP_BITS);
    ip_ent *oldest = NULL;
    for (uint32_t i = 0; i < IP_PROBE; i++) {
        ip_ent *e = &ips[(h + i) & (IP_SIZE - 1)];
        if (e->addr == addr) return e;
        if (e->addr == 0 || now - e->last_ms > IP_STALE_MS) {
            e->addr = addr; e->tokens = cfg.ip_burst; e->last_ms = now;
            return e;
        }
        if (!oldest || e->last_ms < oldest->last_ms) oldest = e;
    }
    /* All probes live: evict LRU. Note this hands the newcomer a fresh
     * bucket, so the global bucket is the real backstop. */
    oldest->addr = addr; oldest->tokens = cfg.ip_burst; oldest->last_ms = now;
    return oldest;
}

/* ---- SCM_RIGHTS --------------------------------------------------------- */

static int pass_fd(int chan, int fd, uint8_t wid)
{
    uint8_t body[2] = { KIND_CONN, wid };
    struct iovec iov = { .iov_base = body, .iov_len = sizeof body };
    union { char buf[CMSG_SPACE(sizeof(int))]; struct cmsghdr align; } u;
    struct msghdr mh;
    struct cmsghdr *cm;
    ssize_t n;

    memset(&u, 0, sizeof u);
    memset(&mh, 0, sizeof mh);
    mh.msg_iov        = &iov;
    mh.msg_iovlen     = 1;
    mh.msg_control    = u.buf;
    mh.msg_controllen = sizeof u.buf;

    cm = CMSG_FIRSTHDR(&mh);
    cm->cmsg_level = SOL_SOCKET;
    cm->cmsg_type  = SCM_RIGHTS;
    cm->cmsg_len   = CMSG_LEN(sizeof(int));
    memcpy(CMSG_DATA(cm), &fd, sizeof fd);

    do {
#ifdef MSG_NOSIGNAL
        n = sendmsg(chan, &mh, MSG_NOSIGNAL);
#else
        n = sendmsg(chan, &mh, 0);
#endif
    } while (n < 0 && errno == EINTR);

    /* SEQPACKET: all-or-nothing. On failure the fd was NOT transferred. */
    return (n == (ssize_t)sizeof body) ? 0 : -1;
}

/* ---- worker channels ---------------------------------------------------- */

static void close_slot(int i)
{
    if (workers[i].fd >= 0) {
        if (workers[i].reg)
            fprintf(stderr, "[front] worker %u gone\n", workers[i].wid);
        close(workers[i].fd);
    }
    workers[i].fd = -1; workers[i].reg = 0; workers[i].passed = 0;
}

static int pick_worker(void)
{
    for (int i = 0; i < MAX_WORKERS; i++) {
        int s = (rr_cursor + i) % MAX_WORKERS;
        if (workers[s].fd >= 0 && workers[s].reg) {
            rr_cursor = (s + 1) % MAX_WORKERS;
            return s;
        }
    }
    return -1;
}

static void worker_readable(int i, uint64_t now)
{
    worker_t *w = &workers[i];
    if (!w->reg) {
        uint8_t b;
        ssize_t n = recv(w->fd, &b, 1, 0);
        if (n == 1) {
            for (int j = 0; j < MAX_WORKERS; j++)          /* replace on restart */
                if (j != i && workers[j].reg && workers[j].wid == b) close_slot(j);
            w->wid = b; w->reg = 1;
            fprintf(stderr, "[front] worker %u registered (slot %d)\n", b, i);
        } else if (n == 0 || (n < 0 && errno != EAGAIN && errno != EINTR)) {
            close_slot(i);
        }
        return;
    }
    /* Registered: we expect nothing but EOF. Drain so POLLIN does not spin. */
    for (;;) {
        char buf[64];
        ssize_t n = recv(w->fd, buf, sizeof buf, 0);
        if (n == 0) { close_slot(i); return; }
        if (n < 0) {
            if (errno == EAGAIN || errno == EINTR) return;
            close_slot(i); return;
        }
    }
    (void)now;
}

/* ---- listeners ---------------------------------------------------------- */

static int listen_tcp(uint16_t port)
{
    struct sockaddr_in sa;
    int one = 1, fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
    memset(&sa, 0, sizeof sa);
    sa.sin_family = AF_INET;
    sa.sin_addr.s_addr = htonl(INADDR_ANY);
    sa.sin_port = htons(port);
    if (bind(fd, (struct sockaddr *)&sa, sizeof sa) < 0 || listen(fd, BACKLOG) < 0) {
        close(fd); return -1;
    }
    set_nb_cloexec(fd);
    return fd;
}

static int listen_uds(const char *path)
{
    struct sockaddr_un sa;
    int fd;
    if (strlen(path) >= sizeof sa.sun_path) { errno = ENAMETOOLONG; return -1; }
    fd = socket(AF_UNIX, SOCK_SEQPACKET, 0);
    if (fd < 0) return -1;
    unlink(path);
    memset(&sa, 0, sizeof sa);
    sa.sun_family = AF_UNIX;
    strncpy(sa.sun_path, path, sizeof sa.sun_path - 1);
    if (bind(fd, (struct sockaddr *)&sa, sizeof sa) < 0 || listen(fd, 64) < 0) {
        close(fd); return -1;
    }
    chmod(path, 0600);   /* /tmp is world-writable; keep strangers out */
    set_nb_cloexec(fd);
    return fd;
}

static void accept_workers(int uds, uint64_t now)
{
    for (;;) {
        int c = accept(uds, NULL, NULL);
        if (c < 0) return;
        set_nb_cloexec(c);
        int slot = -1;
        for (int i = 0; i < MAX_WORKERS; i++)
            if (workers[i].fd < 0) { slot = i; break; }
        if (slot < 0) { close(c); continue; }
        workers[slot].fd = c; workers[slot].reg = 0; workers[slot].since = now;
    }
}

static void accept_clients(int lfd, uint64_t now)
{
    for (int i = 0; i < ACCEPT_BURST; i++) {
        struct sockaddr_in sa;
        socklen_t sl = sizeof sa;
        int c = accept(lfd, (struct sockaddr *)&sa, &sl);
        if (c < 0) {
            if (errno == EINTR) continue;
            return;                       /* EAGAIN or a real error */
        }
        st.accepted++;
        st.total_events++;

        /* O_NONBLOCK lives on the open file description, so the worker
         * inherits it — which is exactly what asyncio wants. */
        set_nb_cloexec(c);
        int one = 1;
        setsockopt(c, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);

        ip_ent *e = ip_slot(sa.sin_addr.s_addr, now);
        if (!bucket_take(&e->tokens, &e->last_ms, now, cfg.ip_rate, cfg.ip_burst)) {
            st.rej_ip++; st.total_events++; close(c); continue;
        }
        static uint32_t gl_tokens; static uint64_t gl_last;
        if (!gl_last) { gl_tokens = cfg.gl_burst; gl_last = now; }
        if (!bucket_take(&gl_tokens, &gl_last, now, cfg.gl_rate, cfg.gl_burst)) {
            st.rej_global++; st.total_events++; close(c); continue;
        }
        int w = pick_worker();
        if (w < 0) { st.rej_noworker++; st.total_events++; close(c); continue; }

        if (pass_fd(workers[w].fd, c, workers[w].wid) < 0) {
            st.rej_send++; st.total_events++; close(c); continue;   /* EAGAIN / ETOOMANYREFS: shed */
        }
        close(c);                                /* receiver holds the ref now */
        st.passed++; st.total_events++; workers[w].passed++;
    }
}

int main(int argc, char **argv)
{
    if (argc > 1) cfg.port     = (uint16_t)atoi(argv[1]);
    if (argc > 2) cfg.uds      = argv[2];
    if (argc > 3) cfg.ip_burst = (uint32_t)atoi(argv[3]);
    if (argc > 4) cfg.ip_rate  = (uint32_t)atoi(argv[4]);
    if (!cfg.ip_rate) cfg.ip_rate = 1;

    signal(SIGPIPE, SIG_IGN);
    signal(SIGINT,  on_sig);
    signal(SIGTERM, on_sig);
    for (int i = 0; i < MAX_WORKERS; i++) workers[i].fd = -1;

    int lfd = listen_tcp(cfg.port);
    if (lfd < 0) { perror("listen tcp"); return 1; }
    int uds = listen_uds(cfg.uds);
    if (uds < 0) { perror("listen uds"); return 1; }
    
    fprintf(stderr, "[front] tcp :%u  chan %s  ip %u/%us  global %u/%us\n", cfg.port, cfg.uds, cfg.ip_burst, cfg.ip_rate, cfg.gl_burst, cfg.gl_rate);
    struct pollfd pfd[2 + MAX_WORKERS];
    uint64_t last_stats = now_ms();
    uint64_t last_events = 0;

    while (!stop_flag) {
        pfd[0].fd = lfd; pfd[0].events = POLLIN; pfd[0].revents = 0;
        pfd[1].fd = uds; pfd[1].events = POLLIN; pfd[1].revents = 0;
        for (int i = 0; i < MAX_WORKERS; i++) {
            pfd[2 + i].fd      = workers[i].fd;   /* -1 entries are ignored */
            pfd[2 + i].events  = POLLIN;
            pfd[2 + i].revents = 0;
        }
        int n = poll(pfd, 2 + MAX_WORKERS, 1000);
        if (n < 0) { if (errno == EINTR) continue; perror("poll"); break; }

        uint64_t now = now_ms();
        if (pfd[0].revents & POLLIN) accept_clients(lfd, now);
        if (pfd[1].revents & POLLIN) accept_workers(uds, now);
        for (int i = 0; i < MAX_WORKERS; i++) {
            if (workers[i].fd < 0) continue;
            if (!workers[i].reg && now - workers[i].since > REG_DEADLINE) {
                close_slot(i); continue;          /* squatted control slot */
            }
            if (pfd[2 + i].revents & (POLLIN | POLLHUP | POLLERR))
                worker_readable(i, now);
        }
        if (now - last_stats >= 5000) {
            last_stats = now;
            // The or-condition may look obscure. It detects range rollover. Won't happen with 64bits, it's just for correctness.
            if (last_events < st.total_events || st.total_events - last_events > (uint64_t)-1/2) {
                fprintf(stderr, "[front] acc=%llu pass=%llu ip=%llu gl=%llu nowk=%llu send=%llu\n",
                        (unsigned long long)st.accepted, (unsigned long long)st.passed,
                        (unsigned long long)st.rej_ip,   (unsigned long long)st.rej_global,
                        (unsigned long long)st.rej_noworker, (unsigned long long)st.rej_send);
                last_events = st.total_events;
            }
        }
    }

    fprintf(stderr, "[front] shutting down\n");
    for (int i = 0; i < MAX_WORKERS; i++) close_slot(i);
    close(lfd); close(uds); unlink(cfg.uds);
    return 0;
}
