#ifndef LOGGER_H
#define LOGGER_H

#include <stdio.h>
#include <stdarg.h>
#include <syslog.h>
#include <string.h>


#define LOGI(fmt, ...)  LOG("INFO", fmt, ##__VA_ARGS__)
#define LOGE(fmt, ...)  LOG("ERROR", fmt, ##__VA_ARGS__)
#define LOGD(fmt, ...)  LOG("DEBUG", fmt, ##__VA_ARGS__)
#define LOGW(fmt, ...)  LOG("WARNING", fmt, ##__VA_ARGS__)

#define USE_SYSLOG 1   // Set to 0 for stderr logging

#if USE_SYSLOG
    #define LOG_INIT()  openlog("epoll_server", LOG_PID | LOG_CONS, LOG_USER)
    #define LOG_CLOSE() closelog()
    static inline void LOG(const char *level, const char *fmt, ...) {
        int priority = LOG_INFO;
        if (!strcmp(level, "ERROR")) priority = LOG_ERR;
        else if (!strcmp(level, "DEBUG")) priority = LOG_DEBUG;

        va_list args;
        va_start(args, fmt);
        vsyslog(priority, fmt, args);
        va_end(args);
    }
#else
    #define LOG_INIT()  ((void)0)
    #define LOG_CLOSE() ((void)0)
    static inline void LOG(const char *level, const char *fmt, ...) {
        va_list args;
        va_start(args, fmt);
        fprintf(stderr, "[%s] ", level);
        vfprintf(stderr, fmt, args);
        fprintf(stderr, "\n");
        va_end(args);
    }
#endif

#endif // LOGGER_H
