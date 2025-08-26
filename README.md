# Multithreaded Epoll Echo Server

A multithreaded TCP echo server using **epoll** with edge-triggered notifications and **non-blocking sockets**, built in C. Includes structured logging via `logger.h` (supports syslog or stderr).

---

## Features

- Handles multiple connections efficiently with **epoll ET** (edge-triggered).
- **Multithreaded**: uses `WORKERS` threads, each with its own listening socket via `SO_REUSEPORT`.
- **Non-blocking I/O** with write queue management.
- Structured logging using `logger.h`:
  - Syslog (`LOGI`, `LOGE`, `LOGD`, `LOGW`)  
  - Fallback to stderr if syslog disabled.
- Configurable maximum file descriptors (`RLIMIT_NOFILE`).
- Safe resource cleanup on connection close or errors.

---

## Requirements

- GCC or Clang
- Linux (for epoll and `SO_REUSEPORT`)
- pthread support

---

## Build

```bash
gcc -Wall -Wextra -pthread -o epoll_server multi_epoll_server.c
``` 

---

## Run 
```bash
./epoll_server
```

---
## Test 
```bash
nc 127.0.0.1 8080
```

---
## Logging 
```bash 
journalctl -t epoll_server -f
# or
tail -f /var/log/syslog
```


