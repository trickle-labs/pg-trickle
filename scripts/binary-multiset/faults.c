// Compile separately. No test controls are linked into the normal executable.
#define _DARWIN_C_SOURCE
#define _POSIX_C_SOURCE 200809L
#define _FILE_OFFSET_BITS 64
#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

static int fault(const char *name) {
    return getenv("FAULT") && !strcmp(getenv("FAULT"), name);
}

static FILE *first_run;

static size_t test_write(const void *p, size_t size, size_t n, FILE *fp) {
    if (!first_run)
        first_run = fp;
    static int first = 1;
    if (fault("generate"))
        raise(SIGTERM);
    if (first && fault("pause")) {
        first = 0;
        fputs("ready\n", stderr);
        if (getchar() != 'g')
            abort();
    }
    if (fault("short")) {
        errno = EIO;
        return fwrite(p, size, n - 1, fp);
    }
    if (fault("full")) {
        errno = ENOSPC;
        return 0;
    }
    return fwrite(p, size, n, fp);
}

static size_t test_read(void *p, size_t size, size_t n, FILE *fp) {
    if (fault("merge") && fp == first_run && n != 4)
        raise(SIGINT);
    if (fault("read") || (fault("run-read") && fp == first_run))
        close(fileno(fp));
    return fread(p, size, n, fp);
}

static int test_sync(int fd) {
    if (fault("corrupt") && pwrite(fd, "!", 1, 4) != 1)
        abort();
    if (fault("truncate") && ftruncate(fd, 3))
        abort();
    if (fault("sync")) {
        errno = EIO;
        return -1;
    }
    return fsync(fd);
}

static int test_create(int dir, const char *name, int flags, mode_t mode) {
    if (fault("permission")) {
        errno = EACCES;
        return -1;
    }
    if (fault("collision") || fault("replace")) {
        int original = -1;
        if (fault("replace")) {
            original = openat(dir, name, flags, mode);
            if (original < 0 || unlinkat(dir, name, 0))
                abort();
        }
        int fd = openat(dir, name, flags, mode);
        if (fd < 0 || write(fd, "keep", 4) != 4 || close(fd))
            abort();
        if (original >= 0)
            return original;
    }
    return openat(dir, name, flags, mode);
}

static ssize_t test_output(int fd, const void *p, size_t n) {
    if (fault("output")) {
        errno = EIO;
        return -1;
    }
    return write(fd, p, fault("partial") ? n - 1 : n);
}

#define write test_output
#define fwrite test_write
#define fread test_read
#define fsync test_sync
#define openat test_create
#define malloc(n) (fault("alloc") ? NULL : malloc(n))
#include "verify.c"
