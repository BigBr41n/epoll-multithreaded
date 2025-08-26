#define _GNU_SOURCE
#include "logger.h"
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <pthread.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/resource.h>
#include <sys/sendfile.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <syslog.h>
#include <unistd.h>

#define PORT 8080
#define MAX_EVENTS 128
#define WORKERS 4
#define BACKLOG 512
#define READ_BUF 8192
#define RLIMIT_FD 100000

/* Connection context */
struct conn {
  int fd;
  char *wbuf;  // pending write buffer
  size_t wlen; // pending bytes length
  size_t woff; // sent offset
};

/* Set fd non-blocking */
static int set_nonblock(int fd) {
  int flags = fcntl(fd, F_GETFL, 0);
  if (flags == -1)
    return -1;
  return fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}

//================================
//================================
/* Increase file descriptor limit (soft limit) */
static void bump_rlimit(void) {
  struct rlimit rl;
  if (getrlimit(RLIMIT_NOFILE, &rl) == 0) {
    rl.rlim_cur = RLIMIT_FD;
    if (rl.rlim_max < rl.rlim_cur)
      rl.rlim_max = rl.rlim_cur;
    if (setrlimit(RLIMIT_NOFILE, &rl) != 0) {
      LOG("ERROR", "Failed to set RLIMIT_NOFILE: %s", strerror(errno));
    } else {
      LOG("INFO", "RLIMIT_NOFILE set to %ld", rl.rlim_cur);
    }
  } else {
    LOG("ERROR", "Failed to get RLIMIT_NOFILE: %s", strerror(errno));
  }
}

//================================
//================================

/* Allocate and init conn */
static struct conn *conn_create(int fd) {
  struct conn *c = calloc(1, sizeof(*c));
  if (!c)
    return NULL;
  c->fd = fd;
  c->wbuf = NULL;
  c->wlen = c->woff = 0;
  return c;
}
static void conn_free(struct conn *c) {
  if (!c)
    return;
  if (c->wbuf)
    free(c->wbuf);
  close(c->fd);
  free(c);
}

//================================
//================================

/* Try to drain write queue; returns 0 if finished, 1 if still pending, -1 on
 * error */
static int drain_write(struct conn *c) {
  while (c->woff < c->wlen) {
    ssize_t n = write(c->fd, c->wbuf + c->woff, c->wlen - c->woff);
    if (n > 0) {
      c->woff += n;
      continue;
    }
    if (n == -1 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
      return 1; // still pending
    }
    // real error
    return -1;
  }
  // all sent
  free(c->wbuf);
  c->wbuf = NULL;
  c->wlen = c->woff = 0;
  return 0;
}

//================================
//================================

/* Queue data to write */
static int queue_write(struct conn *c, const char *data, size_t len) {
  size_t need = c->wlen - c->woff + len;
  char *nbuf = realloc(c->wbuf ? c->wbuf : NULL, need);
  if (!nbuf)
    return -1;
  // move pending unsent to beginning if necessary
  if (c->wlen && c->woff) {
    memmove(nbuf, nbuf + c->woff, c->wlen - c->woff);
    c->wlen -= c->woff;
    c->woff = 0;
  }
  memcpy(nbuf + c->wlen, data, len);
  c->wlen += len;
  c->wbuf = nbuf;
  return 0;
}

//================================
//================================

/* Drain read: read until EAGAIN. Returns:
   >0 : bytes processed
   0  : peer closed
   -1 : error
*/
static ssize_t drain_read_and_echo(struct conn *c) {
  char buf[READ_BUF];
  ssize_t total = 0;
  while (1) {
    ssize_t n = read(c->fd, buf, sizeof(buf));
    if (n > 0) {
      total += n;
      // Echo back: attempt immediate write, else queue
      ssize_t w = write(c->fd, buf, n);
      if (w == n)
        continue; // fully written
      if (w >= 0) {
        // partial
        if (queue_write(c, buf + w, n - w) != 0)
          return -1;
        return total;
      }
      if (w == -1 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
        // kernel buffer full, queue the whole chunk
        if (queue_write(c, buf, n) != 0)
          return -1;
        return total;
      }
      // other error
      return -1;
    }
    if (n == 0)
      return 0; // closed
    if (n == -1 && (errno == EAGAIN || errno == EWOULDBLOCK))
      return total;
    if (n == -1 && errno == EINTR)
      continue;
    return -1;
  }
}

//================================
//================================

/* Worker thread: create socket, bind, listen, epoll loop (one epoll per thread)
 */
struct worker_arg {
  int id;
};
static void *worker_fn(void *arg) {
  struct worker_arg *wa = arg;
  int id = wa->id;
  free(wa);

  LOGI("Worker %d starting", id);

  // Create listening socket for this worker (SO_REUSEPORT allows multiple
  // binds)
  int listen_fd = socket(AF_INET, SOCK_STREAM, 0);
  if (listen_fd < 0) {
    LOGE("Worker %d: socket() failed: %s", id, strerror(errno));
    return NULL;
    return NULL;
  }

  int opt = 1;
  if (setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0)
    LOGW("Worker %d: setsockopt(REUSEADDR) failed: %s", id, strerror(errno));
#ifdef SO_REUSEPORT
  if (setsockopt(listen_fd, SOL_SOCKET, SO_REUSEPORT, &opt, sizeof(opt)) < 0)
    LOGW("Worker %d: setsockopt(REUSEPORT) failed: %s", id, strerror(errno));
#endif

  struct sockaddr_in addr = {0};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = INADDR_ANY;
  addr.sin_port = htons(PORT);

  if (bind(listen_fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
    LOGE("Worker %d: bind() failed: %s", id, strerror(errno));
    close(listen_fd);
    return NULL;
  }
  if (listen(listen_fd, BACKLOG) < 0) {
    LOGE("Worker %d: listen() failed: %s", id, strerror(errno));
    close(listen_fd);
    return NULL;
  }
  if (set_nonblock(listen_fd) < 0)
    LOGW("Worker %d: set_nonblock(listen_fd) failed: %s", id, strerror(errno));

  int epfd = epoll_create1(EPOLL_CLOEXEC);
  if (epfd < 0) {
    LOGE("Worker %d: epoll_create1() failed: %s", id, strerror(errno));
    close(listen_fd);
    return NULL;
  }

  struct epoll_event ev;
  ev.events = EPOLLIN | EPOLLET; // edge-triggered accept
  ev.data.ptr = NULL;            // NULL to mean the listening socket
  if (epoll_ctl(epfd, EPOLL_CTL_ADD, listen_fd, &ev) < 0) {
    LOGE("Worker %d: epoll_ctl(add listen_fd) failed: %s", id, strerror(errno));
    close(listen_fd);
    close(epfd);
    return NULL;
  }

  struct epoll_event events[MAX_EVENTS];
  LOGI("Worker %d listening on port %d", id, PORT);

  for (;;) {
    int n = epoll_wait(epfd, events, MAX_EVENTS, -1);
    if (n < 0) {
      if (errno == EINTR)
        continue;
      LOGE("Worker %d: epoll_wait() failed: %s", id, strerror(errno));
      break;
    }
    for (int i = 0; i < n; ++i) {
      struct epoll_event *e = &events[i];

      if (e->data.ptr == NULL) {
        // event on listening socket, accept loop (ET)
        while (1) {
          int c = accept4(listen_fd, NULL, NULL, SOCK_NONBLOCK | SOCK_CLOEXEC);
          if (c < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK)
              break;
            if (errno == EINTR)
              continue;
            LOGE("Worker %d: accept4() failed: %s", id, strerror(errno));
            break;
          }

          LOGD("Worker %d: Accepted new connection fd=%d", id, c);
          // setup conn
          struct conn *conn = conn_create(c);
          if (!conn) {
            LOGE("Worker %d: conn_create() failed for fd=%d", id, c);
            close(c);
            continue;
          }

          // Add to epoll
          struct epoll_event cev;
          cev.events = EPOLLIN | EPOLLET; // watch read (ET)
          cev.data.ptr = conn;
          if (epoll_ctl(epfd, EPOLL_CTL_ADD, c, &cev) < 0) {
            LOGE("Worker %d: epoll_ctl(add client fd=%d) failed: %s", id, c,
                 strerror(errno));
            conn_free(conn);
            continue;
          }
        }
        continue;
      }

      struct conn *c = (struct conn *)e->data.ptr;
      uint32_t flags = e->events;

      // check HUP/ERR
      if (flags & (EPOLLERR | EPOLLHUP)) {
        // Clean up
        LOGW("Worker %d: EPOLLERR/HUP on fd=%d, cleaning up", id, c->fd);
        epoll_ctl(epfd, EPOLL_CTL_DEL, c->fd, NULL);
        conn_free(c);
        continue;
      }

      // try to finish pending writes
      if (flags & EPOLLOUT) {
        int r = drain_write(c);
        if (r == -1) {
          LOGE("Worker %d: drain_write() failed on fd=%d", id, c->fd);
          epoll_ctl(epfd, EPOLL_CTL_DEL, c->fd, NULL);
          conn_free(c);
          continue;
        }
        if (r == 0) {
          // remove EPOLLOUT & keep EPOLLIN|EPOLLET
          struct epoll_event mod = {.events = EPOLLIN | EPOLLET, .data.ptr = c};
          epoll_ctl(epfd, EPOLL_CTL_MOD, c->fd, &mod);
        }
      }

      // Readable: drain reads until EAGAIN
      if (flags & EPOLLIN) {
        ssize_t rr = drain_read_and_echo(c);
        if (rr == 0) {
          LOGI("Worker %d: Client fd=%d closed connection", id, c->fd);
          epoll_ctl(epfd, EPOLL_CTL_DEL, c->fd, NULL);
          conn_free(c);
          continue;
        }
        if (rr < 0) {
          LOGE("Worker %d: drain_read_and_echo() error on fd=%d", id, c->fd);
          epoll_ctl(epfd, EPOLL_CTL_DEL, c->fd, NULL);
          conn_free(c);
          continue;
        }
        // If we created pending writes, ensure EPOLLOUT is enabled
        if (c->wlen > 0) {
          struct epoll_event mod = {.events = EPOLLIN | EPOLLOUT | EPOLLET,
                                    .data.ptr = c};
          epoll_ctl(epfd, EPOLL_CTL_MOD, c->fd, &mod);
        }
      }
    }
  }
  LOGI("Worker %d shutting down", id);
  close(epfd);
  close(listen_fd);
  return NULL;
}

//================================
//================================

int main(void) {
  LOG_INIT();

  LOGI("Initializing server...");
  bump_rlimit();
  LOGI("RLIMIT_NOFILE bumped successfully");

  pthread_t thr[WORKERS];
  for (int i = 0; i < WORKERS; ++i) {
    struct worker_arg *wa = malloc(sizeof(*wa));
    if (!wa) {
      LOGE("Failed to allocate memory for worker args");
      return 1;
    }
    wa->id = i;

    if (pthread_create(&thr[i], NULL, worker_fn, wa) != 0) {
      LOGE("Failed to create thread for worker %d", i);
      return 1;
    }
    LOGD("Worker %d thread created", i);
  }

  LOGI("Server starting with %d workers", WORKERS);

  for (int i = 0; i < WORKERS; ++i)
    pthread_join(thr[i], NULL);

  LOGI("Shutting down server");
  LOG_CLOSE();
  return 0;
}
