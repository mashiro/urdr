// Sample two Linux thread leaders and their shared cgroup.
#define _GNU_SOURCE
#include <stdio.h>
#include <fcntl.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

typedef long long num;

static num micros(void) {
    struct timespec ts;
    if (clock_gettime(CLOCK_REALTIME, &ts)) exit(2);
    return ts.tv_sec * 1000000LL + ts.tv_nsec / 1000;
}

static int reader(const char *path) {
    int fd = open(path, O_RDONLY);
    if (fd < 0) exit(2);
    return fd;
}

static char *read_stat(int fd) {
    static char buf[4096];
    ssize_t n = pread(fd, buf, sizeof buf - 1, 0);
    if (n <= 0 || n >= sizeof buf - 1) exit(2);
    buf[n] = 0;
    return buf;
}

static num counter(int fd, const char *label) {
    char *s = strstr(read_stat(fd), label);
    if (!s) exit(2);
    return atoll(s + strlen(label));
}

int main(int argc, char **argv) {
    if (argc != 3) return 2;
    int sched[2], state[2];
    for (int i = 0; i < 2; i++) {
        int pid = atoi(argv[i + 1]);
        if (pid < 1) return 2;
        char path[128];
        snprintf(path, sizeof path, "/proc/%d/schedstat", pid);
        sched[i] = reader(path);
        snprintf(path, sizeof path, "/proc/%d/stat", pid);
        state[i] = reader(path);
    }
    int cpu = reader("/sys/fs/cgroup/cpu.pressure");
    int io = reader("/sys/fs/cgroup/io.pressure");
    int cap = reader("/sys/fs/cgroup/cpu.stat");
    for (;;) {
        num start = micros(), used[2], wait[2], count[2];
        char status[2];
        for (int i = 0; i < 2; i++) {
            if (sscanf(read_stat(sched[i]), "%lld %lld %lld", &used[i], &wait[i], &count[i]) != 3)
                return 2;
            char *close = strrchr(read_stat(state[i]), ')');
            if (!close || !close[1] || !close[2]) return 2;
            status[i] = close[2];
        }
        num ready = counter(cpu, "total=");
        num blocked = counter(io, "total=");
        num limited = counter(cap, "nr_throttled ");
        printf("%lld %lld", start, micros() - start);
        for (int i = 0; i < 2; i++)
            printf(" %lld %lld %lld %c", used[i], wait[i], count[i], status[i]);
        printf(" %lld %lld %lld\n", ready, blocked, limited);
        if (fflush(stdout)) return 2;
        usleep(10000);
    }
}
