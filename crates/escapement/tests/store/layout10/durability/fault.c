// Linux-only file faults for one disposable DuckDB child. The test arms
// one operation after a known engine boundary by creating a marker. Only
// a matching fd in the private test directory can consume that marker.
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/syscall.h>
#include <unistd.h>

static int armed(int fd, const char *suffix) {
    const char *root = getenv("ESCAPEMENT_TEST_LAYOUT10_CRASH_STORE");
    if (!root || !*root) return 0;
    char link[64], path[PATH_MAX], marker[PATH_MAX];
    snprintf(link, sizeof(link), "/proc/self/fd/%d", fd);
    ssize_t n = readlink(link, path, sizeof(path));
    if (n < 0 || n >= sizeof(path)) return 0;
    path[n] = '\0';
    if (strncmp(path, root, strlen(root)) || path[strlen(root)] != '/') return 0;
    if (n < strlen(suffix) || strcmp(path + n - strlen(suffix), suffix)) return 0;
    if (snprintf(marker, sizeof(marker), "%s/arm%s", root, suffix) >= sizeof(marker)) return 0;
    return unlink(marker) == 0;
}

// Obtain a real kernel ENOSPC on the second COPY without filling a shared
// filesystem. Neither existing staged data nor the real disk is modified.
ssize_t pwrite(int fd, const void *buf, size_t len, off_t offset) {
    if (len && armed(fd, ".part")) {
        int full = open("/dev/full", O_WRONLY | O_CLOEXEC);
        if (full < 0) _exit(91);
        ssize_t result = syscall(SYS_write, full, buf, len);
        if (result != -1 || errno != ENOSPC) _exit(92);
        close(full);
        errno = ENOSPC;
        return -1;
    }
    return syscall(SYS_pwrite64, fd, buf, len, offset);
}

// A successful WAL sync followed by either an I/O error or an immediate
// exit tests recovery before the caller can learn that the swap committed.
int fsync(int fd) {
    int rc = syscall(SYS_fsync, fd);
    if (rc == 0 && armed(fd, ".wal")) {
        if (getenv("ESCAPEMENT_TEST_EXIT_ON_SYNC")) _exit(79);
        errno = EIO;
        return -1;
    }
    return rc;
}
