#!/bin/sh
# Run only in a fresh disposable trial container with the patched sync.so.
set -eu
mkdir /tmp/data
gcc -O2 -Wall -Werror -x c -o /tmp/check-removal - <<'C'
#define _GNU_SOURCE
#include <assert.h>
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <unistd.h>

int main(void) {
    int dir = open("/tmp/data", O_DIRECTORY | O_RDONLY);
    assert(dir >= 0);
    for (int i = 0; i < 4; i++) {
        const char *p = i == 3 ? "/tmp/other" : "/tmp/data/123.sst";
        int fd = open(p, O_CREAT | O_RDWR, 0600);
        assert(fd >= 0);
        assert(write(fd, "payload", 7) == 7);
        assert(fsync(fd) == 0);
        assert(close(fd) == 0);
        if (i == 1) assert(unlinkat(dir, "123.sst", 0) == 0);
        else if (i == 2) assert(remove(p) == 0);
        else assert(unlink(p) == 0);
        assert(unlink(p) == -1 && errno == ENOENT);
    }
    assert(close(dir) == 0);
}
C
LD_PRELOAD="$PWD/sync.so" /tmp/check-removal
test "$(wc -l </dev/shm/syncs)" -eq 3
test "$(wc -l </dev/shm/removals)" -eq 3
test "$(grep -c ' 7 [0-9]* /tmp/data/123.sst$' /dev/shm/removals)" -eq 3
