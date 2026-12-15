#define _GNU_SOURCE
#include <fcntl.h>
#include <signal.h>
#include <stdarg.h>
#include <stdlib.h>
#include <string.h>
#include <sys/syscall.h>
#include <unistd.h>

/* Stop after a mutating syscall whose path is under HDFS_WATCH.
 * Java reaches these through libc. The supervisor snapshots, then SIGCONT.
 */

static const char *watch;
static int logfd = -1;
static int watched_fd[8192];

static void init(void) {
    if (watch != NULL) {
        return;
    }
    watch = getenv("HDFS_WATCH");
    if (watch == NULL) {
        watch = "";
    }
    const char *path = getenv("HDFS_WATCH_LOG");
    if (path != NULL) {
        logfd = (int)syscall(SYS_openat, AT_FDCWD, path, O_WRONLY | O_CREAT | O_APPEND, 0644);
    }
}

static int under(const char *path) {
    init();
    return path != NULL && watch[0] != '\0' && strstr(path, watch) != NULL;
}

static int fd_watched(int fd) {
    return fd >= 0 && fd < (int)(sizeof watched_fd / sizeof watched_fd[0]) && watched_fd[fd];
}

static void note_fd(int fd, int yes) {
    if (fd >= 0 && fd < (int)(sizeof watched_fd / sizeof watched_fd[0])) {
        watched_fd[fd] = yes;
    }
}

static void stop_after(const char *op, const char *path) {
    if (logfd >= 0) {
        syscall(SYS_write, logfd, op, strlen(op));
        syscall(SYS_write, logfd, " ", 1);
        if (path != NULL) {
            syscall(SYS_write, logfd, path, strlen(path));
        }
        syscall(SYS_write, logfd, "\n", 1);
    }
    raise(SIGSTOP);
}

static int open_common(int dirfd, const char *path, int flags, mode_t mode) {
    int fd = (int)syscall(SYS_openat, dirfd, path, flags, mode);
    int hit = under(path) || (dirfd != AT_FDCWD && fd_watched(dirfd));
    note_fd(fd, hit);
    if (fd >= 0 && hit && (flags & (O_CREAT | O_TRUNC))) {
        stop_after("openat", path);
    }
    return fd;
}

int open(const char *path, int flags, ...) {
    mode_t mode = 0;
    if (flags & O_CREAT) {
        va_list ap;
        va_start(ap, flags);
        mode = (mode_t)va_arg(ap, int);
        va_end(ap);
    }
    return open_common(AT_FDCWD, path, flags, mode);
}

int open64(const char *path, int flags, ...) {
    mode_t mode = 0;
    if (flags & O_CREAT) {
        va_list ap;
        va_start(ap, flags);
        mode = (mode_t)va_arg(ap, int);
        va_end(ap);
    }
    return open(path, flags, mode);
}

int openat(int dirfd, const char *path, int flags, ...) {
    mode_t mode = 0;
    if (flags & O_CREAT) {
        va_list ap;
        va_start(ap, flags);
        mode = (mode_t)va_arg(ap, int);
        va_end(ap);
    }
    return open_common(dirfd, path, flags, mode);
}

int openat64(int dirfd, const char *path, int flags, ...) {
    mode_t mode = 0;
    if (flags & O_CREAT) {
        va_list ap;
        va_start(ap, flags);
        mode = (mode_t)va_arg(ap, int);
        va_end(ap);
    }
    return openat(dirfd, path, flags, mode);
}

int rename(const char *old, const char *newp) {
    int rc = (int)syscall(SYS_renameat, AT_FDCWD, old, AT_FDCWD, newp);
    if (rc == 0 && (under(old) || under(newp))) {
        stop_after("rename", newp);
    }
    return rc;
}

int renameat(int olddir, const char *old, int newdir, const char *newp) {
    int rc = (int)syscall(SYS_renameat, olddir, old, newdir, newp);
    if (rc == 0 && (under(old) || under(newp) || fd_watched(olddir) || fd_watched(newdir))) {
        stop_after("renameat", newp);
    }
    return rc;
}

int renameat2(int olddir, const char *old, int newdir, const char *newp, unsigned flags) {
    int rc = (int)syscall(SYS_renameat2, olddir, old, newdir, newp, flags);
    if (rc == 0 && (under(old) || under(newp) || fd_watched(olddir) || fd_watched(newdir))) {
        stop_after("renameat2", newp);
    }
    return rc;
}

int unlink(const char *path) {
    int rc = (int)syscall(SYS_unlinkat, AT_FDCWD, path, 0);
    if (rc == 0 && under(path)) {
        stop_after("unlink", path);
    }
    return rc;
}

int unlinkat(int dirfd, const char *path, int flags) {
    int rc = (int)syscall(SYS_unlinkat, dirfd, path, flags);
    if (rc == 0 && (under(path) || fd_watched(dirfd))) {
        stop_after("unlinkat", path);
    }
    return rc;
}

int mkdir(const char *path, mode_t mode) {
    int rc = (int)syscall(SYS_mkdirat, AT_FDCWD, path, mode);
    if (rc == 0 && under(path)) {
        stop_after("mkdir", path);
    }
    return rc;
}

int fsync(int fd) {
    int rc = (int)syscall(SYS_fsync, fd);
    if (rc == 0 && fd_watched(fd)) {
        stop_after("fsync", "-");
    }
    return rc;
}

int fdatasync(int fd) {
    int rc = (int)syscall(SYS_fdatasync, fd);
    if (rc == 0 && fd_watched(fd)) {
        stop_after("fdatasync", "-");
    }
    return rc;
}

int ftruncate(int fd, off_t length) {
    int rc = (int)syscall(SYS_ftruncate, fd, length);
    if (rc == 0 && fd_watched(fd)) {
        stop_after("ftruncate", "-");
    }
    return rc;
}

int close(int fd) {
    int rc = (int)syscall(SYS_close, fd);
    note_fd(fd, 0);
    return rc;
}
