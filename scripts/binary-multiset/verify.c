// Derived from the normal window.c at 34d5d571. See EVIDENCE.md.
#define _DARWIN_C_SOURCE
#define _POSIX_C_SOURCE 200809L
#define _FILE_OFFSET_BITS 64
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <openssl/evp.h>
#include <openssl/rand.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#define MIB 1048576u
#define MAX_RUNS 64
#define MAX_ROWS 262144
#define ID "\"schema\":1,\"tool\":\"" TOOL_NAME "\",\"source_sha256\":\"" SOURCE_SHA "\""
#define HELP "binary-multiset --fields N --scratch DIR [limits] LEFT RIGHT\n" \
    "Compare two binary COPY files. DIR must be private and owned by you.\n" \
    "Limits (bytes except runs), defaults and maxima:\n" \
    "  --arena 67108864  --record 1048576  --runs 64\n" \
    "  --file 3221225472  --scratch-bytes 6442450944\n" \
    "JSON on stdout. Exit 0 equal, 1 unequal, 2 invalid, 3 resource/I/O.\n"

typedef unsigned char Byte;
typedef struct {
    uint32_t len;
    Byte *p;
} Rec;

typedef struct {
    FILE *fp;
    Rec head;
    uint64_t count, bytes, offset, released;
    Byte digest[32];
    EVP_MD_CTX *hash;
} Run;

typedef struct {
    Run runs[MAX_RUNS];
    unsigned nr;
    uint64_t count, bytes, consumed;
    char sha[65];
} Side;

static uint64_t fields, arena = 64 * MIB, record = MIB, runs = MAX_RUNS;
static uint64_t file_limit = 3072ULL * MIB, scratch_limit = 6144ULL * MIB, scratch_used;
static int root;
static const char *phase = "configuration";

static _Noreturn void fail(int status, const char *reason) {
    fprintf(stderr, "%s: %s\n", phase, reason);
    printf("{" ID ",\"outcome\":\"%s\",\"phase\":\"%s\",\"error\":\"%s\"}\n",
           status == 2 ? "invalid" : "failure", phase, reason);
    fflush(stderr);
    fflush(stdout);
    _Exit(status);
}

static _Noreturn void io_error(const char *reason) {
    perror(reason);
    fail(3, reason);
}

static void options(int argc, char **argv) {
    struct {
        const char *name;
        uint64_t *value;
        uint64_t max;
        int seen;
    } limits[] = {
        {"--fields", &fields, INT16_MAX, 0},
        {"--arena", &arena, arena, 0},
        {"--record", &record, record, 0},
        {"--runs", &runs, runs, 0},
        {"--file", &file_limit, file_limit, 0},
        {"--scratch-bytes", &scratch_limit, scratch_limit, 0},
    };
    const char *dir = NULL;
    if (argc < 7 || argc % 2 == 0)
        fail(2, "expected options followed by LEFT RIGHT, see --help");
    for (int i = 1; i < argc - 2; i += 2) {
        const char *arg = argv[i + 1];
        if (!dir && !strcmp(argv[i], "--scratch")) {
            dir = arg;
            continue;
        }
        size_t j = 0;
        while (j < sizeof limits / sizeof *limits && strcmp(argv[i], limits[j].name))
            j++;
        if (j == sizeof limits / sizeof *limits || limits[j].seen++)
            fail(2, "unknown or repeated option");
        if (strspn(arg, "0123456789") != strlen(arg))
            fail(2, "expected decimal integer");
        errno = 0;
        uint64_t n = strtoull(arg, NULL, 10);
        if (errno || !n || n > limits[j].max)
            fail(2, "option outside bounds");
        *limits[j].value = n;
    }
    if (!dir || !*dir || dir[strlen(dir) - 1] == '/' || !fields ||
        record > arena || record < 2 + 4 * fields)
        fail(2, "require --scratch DIR, --fields N and room for a complete row");
    root = open(dir, O_DIRECTORY | O_NOFOLLOW | O_RDONLY);
    if (root < 0)
        io_error("open scratch directory");
    struct stat info;
    if (fstat(root, &info))
        io_error("stat scratch directory");
    if (info.st_uid != geteuid() || (info.st_mode & 0777) != 0700)
        fail(2, "scratch directory must be owned and mode 0700");
}

static FILE *scratch(void) {
    uint64_t token;
    if (RAND_bytes((Byte *)&token, sizeof token) != 1)
        fail(3, "scratch name generation");
    char name[64];
    snprintf(name, sizeof name, ".binary-multiset-%ld-%016" PRIx64, (long)getpid(), token);
    // Only the empty file has a name. Defer termination through unlink.
    sigset_t all, previous;
    sigfillset(&all);
    if (sigprocmask(SIG_BLOCK, &all, &previous))
        io_error("block signals");
    int fd = openat(root, name, O_RDWR | O_CREAT | O_EXCL | O_NOFOLLOW, 0600);
    if (fd < 0)
        io_error("create scratch run");
    struct stat owned, entry;
    if (fstat(fd, &owned) || fstatat(root, name, &entry, AT_SYMLINK_NOFOLLOW))
        io_error("stat scratch run");
    if (owned.st_dev != entry.st_dev || owned.st_ino != entry.st_ino || owned.st_nlink != 1)
        fail(3, "scratch entry changed");
    if (unlinkat(root, name, 0))
        io_error("unlink scratch run");
    if (sigprocmask(SIG_SETMASK, &previous, NULL))
        io_error("restore signals");
    FILE *fp = fdopen(fd, "w+b");
    if (!fp)
        io_error("open scratch stream");
    return fp;
}

static EVP_MD_CTX *start_hash(void) {
    EVP_MD_CTX *hash = EVP_MD_CTX_new();
    if (!hash || !EVP_DigestInit_ex(hash, EVP_sha256(), NULL))
        fail(3, "initialize SHA-256");
    return hash;
}

static void update(EVP_MD_CTX *hash, const void *data, size_t n) {
    if (!EVP_DigestUpdate(hash, data, n))
        fail(3, "update SHA-256");
}

static void finish(EVP_MD_CTX *hash, Byte *digest) {
    if (!EVP_DigestFinal_ex(hash, digest, NULL))
        fail(3, "finish SHA-256");
    EVP_MD_CTX_free(hash);
}

static int cmp(const void *a, const void *b) {
    const Rec *l = a, *r = b;
    int d = memcmp(l->p, r->p, l->len < r->len ? l->len : r->len);
    return d ? d : (int)l->len - (int)r->len;
}

static void discard(FILE *fp, uint64_t offset, uint64_t len) {
#ifdef POSIX_FADV_DONTNEED
    (void)posix_fadvise(fileno(fp), (off_t)offset, (off_t)len, POSIX_FADV_DONTNEED);
#else
    (void)fp;
    (void)offset;
    (void)len;
#endif
}

static void spill(Side *s, Rec *v, size_t n) {
    if (!n)
        return;
    if (s->nr == runs)
        fail(3, "run limit");
    qsort(v, n, sizeof(*v), cmp);
    Run *r = &s->runs[s->nr++];
    r->fp = scratch();
    EVP_MD_CTX *hash = start_hash();
    for (size_t j = 0; j < n; j++) {
        uint32_t len = v[j].len;
        if (fwrite(&len, 1, 4, r->fp) != 4 || fwrite(v[j].p, 1, len, r->fp) != len ||
            ferror(r->fp))
            io_error("write run");
        update(hash, &len, 4);
        update(hash, v[j].p, len);
        r->count++;
        r->bytes += 4 + len;
    }
    finish(hash, r->digest);
    if (fflush(r->fp) || fsync(fileno(r->fp)) || fseeko(r->fp, 0, SEEK_SET))
        io_error("flush or rewind run");
    discard(r->fp, 0, 0);
}

static void read_input(Side *s, FILE *fp, EVP_MD_CTX *hash, Byte *p, size_t n) {
    if (n > file_limit - s->bytes)
        fail(3, "input file limit");
    if (fread(p, 1, n, fp) != n) {
        if (ferror(fp))
            io_error("read input");
        fail(2, "truncated COPY");
    }
    update(hash, p, n);
    s->bytes += n;
}

static void check_end(FILE *fp, int status) {
    int c = fgetc(fp);
    if (ferror(fp))
        io_error("read at EOF");
    if (c != EOF || !feof(fp))
        fail(status, "unexpected trailing bytes");
    if (fclose(fp))
        io_error("close file");
}

static void collect(Side *s, const char *path) {
    int fd = open(path, O_RDONLY | O_NONBLOCK | O_NOFOLLOW);
    if (fd < 0)
        io_error("open input");
    struct stat info;
    if (fstat(fd, &info))
        io_error("stat input");
    if (!S_ISREG(info.st_mode))
        fail(2, "expected regular input file");
    if (info.st_size < 0 || (uint64_t)info.st_size > file_limit)
        fail(3, "input file limit");
    FILE *fp = fdopen(fd, "rb");
    if (!fp)
        io_error("open input stream");
    EVP_MD_CTX *hash = start_hash();
    static const Byte magic[19] = "PGCOPY\n\377\r\n";
    Byte header[19];
    read_input(s, fp, hash, header, sizeof header);
    if (memcmp(header, magic, sizeof header))
        fail(2, "invalid COPY signature, flags or extension");

    size_t capacity = arena / (2 + 4 * fields);
    if (capacity > MAX_ROWS)
        capacity = MAX_ROWS;
    Byte *buf = malloc(arena), *row = malloc(record);
    Rec *v = malloc(sizeof(*v) * capacity);
    if (!buf || !row || !v)
        fail(3, "allocate sort buffers");
    size_t used = 0, n = 0;
    uint64_t side_bytes = 0;
    for (;;) {
        read_input(s, fp, hash, row, 2);
        uint16_t nf;
        memcpy(&nf, row, 2);
        if (nf == UINT16_MAX)
            break;
        if (ntohs(nf) != fields)
            fail(2, "unexpected field count");
        uint32_t len = 2;
        for (unsigned i = 0; i < fields; i++) {
            if (record - len < 4)
                fail(2, "record limit");
            read_input(s, fp, hash, row + len, 4);
            uint32_t size;
            memcpy(&size, row + len, 4);
            size = ntohl(size);
            len += 4;
            if (size == UINT32_MAX)
                continue;
            if (size > INT32_MAX)
                fail(2, "invalid negative field length");
            if (size > record - len)
                fail(2, "record limit");
            read_input(s, fp, hash, row + len, size);
            len += size;
        }
        if (len + 4 > file_limit - side_bytes || len + 4 > scratch_limit - scratch_used)
            fail(3, "run file or scratch limit");
        side_bytes += 4 + len;
        scratch_used += 4 + len;
        if (len > arena - used || n == capacity) {
            spill(s, v, n);
            n = used = 0;
        }
        memcpy(buf + used, row, len);
        v[n++] = (Rec){len, buf + used};
        used += len;
        s->count++;
    }
    check_end(fp, 2);
    if (s->bytes != (uint64_t)info.st_size)
        fail(2, "input size changed");
    Byte digest[32];
    finish(hash, digest);
    for (size_t i = 0; i < sizeof digest; i++)
        snprintf(s->sha + 2 * i, 3, "%02x", digest[i]);
    spill(s, v, n);
    free(v);
    free(row);
    free(buf);
}

static void advance(Run *r) {
    if (!r->count) {
        if (r->bytes)
            fail(3, "run byte count mismatch");
        Byte digest[32];
        finish(r->hash, digest);
        if (memcmp(digest, r->digest, sizeof digest))
            fail(3, "run digest mismatch");
        if (r->offset != r->released)
            discard(r->fp, r->released, 0);
        check_end(r->fp, 3);
        r->fp = NULL;
        free(r->head.p);
        return;
    }
    uint32_t len;
    if (fread(&len, 1, 4, r->fp) != 4 || len < 2 + 4 * fields ||
        len > record || len + 4 > r->bytes)
        fail(3, "invalid or unreadable run length");
    r->head.p = realloc(r->head.p, len);
    if (!r->head.p)
        fail(3, "allocate merge head");
    if (fread(r->head.p, 1, len, r->fp) != len)
        fail(3, "read run");
    update(r->hash, &len, 4);
    update(r->hash, r->head.p, len);
    r->offset += len + 4;
    if (r->offset - r->released >= MIB) {
        uint64_t end = r->offset / MIB * MIB;
        discard(r->fp, r->released, end - r->released);
        r->released = end;
    }
    r->head.len = len;
    r->count--;
    r->bytes -= len + 4;
}

static Run *least(Side *s) {
    Run *best = NULL;
    for (unsigned i = 0; i < s->nr; i++) {
        Run *r = &s->runs[i];
        if (r->fp && (!best || cmp(&r->head, &best->head) < 0))
            best = r;
    }
    return best;
}

#define SIDE "{\"sha256\":\"%s\",\"rows\":%" PRIu64 ",\"bytes\":%" PRIu64 ",\"runs\":%u}"
#define STATS(s) (s).sha, (s).count, (s).bytes, (s).nr

int main(int argc, char **argv) {
    if (signal(SIGPIPE, SIG_IGN) == SIG_ERR)
        return 3;
    if (argc == 2 && !strcmp(argv[1], "--help"))
        return fputs(HELP, stdout) < 0 || fflush(stdout) ? 3 : 0;
    if (argc == 2 && !strcmp(argv[1], "--version"))
        return puts("{" ID "}") < 0 || fflush(stdout) ? 3 : 0;
    if (fcntl(STDOUT_FILENO, F_GETFL) < 0 || fcntl(STDERR_FILENO, F_GETFL) < 0)
        return 3;
    options(argc, argv);
    Side sides[2] = {0};
    for (int i = 0; i < 2; i++) {
        phase = i ? "right" : "left";
        collect(&sides[i], argv[argc - 2 + i]);
    }
    if (close(root))
        io_error("close scratch directory");

    phase = "merge";
    for (int i = 0; i < 2; i++) {
        for (unsigned j = 0; j < sides[i].nr; j++) {
            Run *r = &sides[i].runs[j];
            r->hash = start_hash();
            advance(r);
        }
    }
    Side *a = &sides[0], *b = &sides[1];
    uint64_t missing = 0, extra = 0;
    for (;;) {
        Run *l = least(a), *r = least(b);
        if (!l && !r)
            break;
        int d = !l ? 1 : !r ? -1 : cmp(&l->head, &r->head);
        if (d < 0)
            missing++;
        if (d > 0)
            extra++;
        if (d <= 0) {
            advance(l);
            a->consumed++;
        }
        if (d >= 0) {
            advance(r);
            b->consumed++;
        }
    }
    if (a->consumed != a->count || b->consumed != b->count)
        fail(3, "incomplete merge");

    int unequal = missing || extra;
    char json[1024];
    // End at the closing brace so even a one-byte short write is invalid JSON.
    int size = snprintf(json, sizeof json,
        "{" ID ",\"outcome\":\"%s\",\"left\":" SIDE ",\"right\":" SIDE
        ",\"missing\":%" PRIu64 ",\"extra\":%" PRIu64 ",\"scratch_bytes\":%" PRIu64
        ",\"fields\":%" PRIu64 ",\"limits\":{\"arena\":%" PRIu64
        ",\"record\":%" PRIu64 ",\"runs\":%" PRIu64 ",\"file\":%" PRIu64
        ",\"scratch_bytes\":%" PRIu64 "}}",
        unequal ? "unequal" : "equal", STATS(*a), STATS(*b), missing, extra,
        scratch_used, fields, arena, record, runs, file_limit, scratch_limit);
    if (size < 0 || (size_t)size >= sizeof json)
        fail(3, "format result");
    ssize_t written = write(STDOUT_FILENO, json, size);
    if (written != size) {
        if (written < 0)
            perror("write result");
        else
            fputs("short result write\n", stderr);
        return 3;
    }
    return unequal;
}
