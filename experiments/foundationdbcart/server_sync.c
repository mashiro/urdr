// Record successful sync intervals on this experiment's database files.
#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

static int (*full)(int), (*data)(int);
static int output = -1;

__attribute__((constructor)) static void init(void) {
    full = dlsym(RTLD_NEXT, "fsync");
    data = dlsym(RTLD_NEXT, "fdatasync");
    output = open("/dev/shm/syncs", O_WRONLY | O_CREAT | O_APPEND, 0600);
    if (!full || !data || output < 0) abort();
}

static long long now(void) {
    struct timespec t;
    clock_gettime(CLOCK_REALTIME, &t);
    return t.tv_sec * 1000000000LL + t.tv_nsec;
}

static int timed(int fd, int (*call)(int)) {
    long long start = now();
    int result = call(fd);
    int saved = errno;
    long long end = now();
    char link[64], path[512], line[640];
    snprintf(link, sizeof link, "/proc/self/fd/%d", fd);
    ssize_t n = readlink(link, path, sizeof path - 1);
    if (n > 0) {
        path[n] = 0;
        if (!strncmp(path, "/data/", 6)) {
            int len = snprintf(line, sizeof line, "%lld %lld %d %s %s\n",
                               start, end, result, call == full ? "full" : "data", path);
            if (write(output, line, len) != len) abort();
        }
    }
    errno = saved;
    return result;
}

int fsync(int fd) { return timed(fd, full); }
int fdatasync(int fd) { return timed(fd, data); }
