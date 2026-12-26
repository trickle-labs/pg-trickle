// Linux cgroup v2. Run as PID 1 in an isolated disposable container.
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <sched.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/statvfs.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#define CHECK(x) do { if (!(x)) { dprintf(2,"watch failed line %d: %s\n",__LINE__,#x); _exit(92); } } while (0)
#define M 1048576ULL
#define MS 1000000ULL
#define N 512
typedef unsigned long long U;
typedef struct {
    U seq, start, end, current, peak, swap, file, anon, dirty, writeback;
    U max, oom, killed, cpu, read, written, free, checksum;
} Sample;
typedef struct {
    _Atomic U head, tail, heartbeat;
    _Atomic int stop, done;
    Sample rows[N];
} Ring;

static U now(void) {
    struct timespec t;
    CHECK(!clock_gettime(CLOCK_MONOTONIC,&t));
    return t.tv_sec*1000000000ULL+t.tv_nsec;
}

static void read_one(int fd, char *buf) {
    ssize_t n=pread(fd,buf,65536,0);
    CHECK(n>0 && n<65536 && buf[n-1]=='\n');
    buf[n]=0;
}

static U number(const char *p) {
    char *end;
    errno=0;
    U n=strtoull(p,&end,10);
    CHECK(p[0]>='0' && p[0]<='9' && !errno && (*end=='\n'||*end==' '));
    return n;
}

static U field(const char *buf,const char *name) {
    size_t n=strlen(name);
    for (const char *p=buf; p && *p; p=strchr(p,'\n')+1)
        if (!strncmp(p,name,n) && p[n]==' ') return number(p+n+1);
    CHECK(0);
}

static U io_total(const char *buf,const char *name) {
    U total=0;
    while ((buf=strstr(buf,name))) {
        buf+=strlen(name);
        total+=number(buf);
    }
    return total;
}

static U checksum(const Sample *s) {
    U hash=14695981039346656037ULL;
    const unsigned char *p=(const unsigned char *)s;
    for(size_t i=0;i<sizeof(*s)-sizeof(U);i++) hash=(hash^p[i])*1099511628211ULL;
    return hash;
}

static void sample(Ring *r, const char *fault) {
    cpu_set_t cpus;
    CPU_ZERO(&cpus);
    CPU_SET(0,&cpus);
    CHECK(!sched_setaffinity(0,sizeof cpus,&cpus));
    const char *files[]={"memory.current","memory.peak","memory.swap.current",
        "memory.stat","memory.events","cpu.stat","io.stat","memory.max","memory.swap.max"};
    int fd[9], dir=open("/sys/fs/cgroup",O_RDONLY|O_DIRECTORY);
    char buf[65537];
    for(int i=0;i<9;i++) CHECK((fd[i]=openat(dir,files[i],O_RDONLY))>=0);
    read_one(fd[7],buf); CHECK(number(buf)==6656*M);
    read_one(fd[8],buf); CHECK(number(buf)==0);
    U next=now();
    Sample prev={0};
    for(U i=0;;i++) {
        int last=r->stop;
        Sample s={.seq=i,.start=now()};
        if(i==3 && !strcmp(fault,"stall")) usleep(150000);
        if(i==3 && !strcmp(fault,"missing")) close(fd[4]);
        if(i==3 && !strcmp(fault,"lost")) s.seq++;
        read_one(fd[0],buf); s.current=number(buf);
        read_one(fd[1],buf); s.peak=number(buf);
        read_one(fd[2],buf); s.swap=number(buf);
        read_one(fd[3],buf);
        s.file=field(buf,"file"); s.anon=field(buf,"anon");
        s.dirty=field(buf,"file_dirty"); s.writeback=field(buf,"file_writeback");
        read_one(fd[4],buf);
        s.max=field(buf,"max"); s.oom=field(buf,"oom"); s.killed=field(buf,"oom_kill");
        read_one(fd[5],buf); s.cpu=field(buf,"usage_usec");
        // io.stat lists devices only after the first accounted block I/O.
        ssize_t len=pread(fd[6],buf,65536,0);
        CHECK(len>=0 && len<65536);
        buf[len]=0;
        CHECK(!len || (buf[len-1]=='\n' && strstr(buf," rbytes=") && strstr(buf," wbytes=")));
        s.read=io_total(buf," rbytes="); s.written=io_total(buf," wbytes=");
        struct statvfs v;
        CHECK(!fstatvfs(STDIN_FILENO,&v));
        s.free=(U)v.f_bavail*v.f_frsize;
        s.end=now();
        s.checksum=checksum(&s);
        CHECK(i-r->tail<(!strcmp(fault,"overflow") ? 2 : N));
        r->rows[i%N]=s;
        r->head=i+1;
        r->heartbeat=s.end;
        CHECK(s.free>32768*M && s.current && s.peak && s.peak<5632*M && !s.swap && !s.max && !s.oom && !s.killed);
        CHECK(s.peak>=prev.peak && s.cpu>=prev.cpu && s.read>=prev.read && s.written>=prev.written);
        CHECK(s.end-s.start<=100*MS && (!i || (s.end-prev.end<=100*MS && s.start-prev.start<=100*MS)));
        prev=s;
        if(last) break;
        next+=20*MS;
        struct timespec t={next/1000000000ULL,next%1000000000ULL};
        CHECK(!clock_nanosleep(CLOCK_MONOTONIC,TIMER_ABSTIME,&t,NULL));
    }
    r->done=1;
}

static void drain(Ring *r, const char *path) {
    FILE *f=fopen(path,"wbx");
    CHECK(f);
    U i=0;
    for(;;) {
        int done=r->done;
        U end=r->head;
        for(;i<end;i++) {
            Sample s=r->rows[i%N];
            CHECK(s.seq==i && checksum(&s)==s.checksum);
            CHECK(fwrite(&s,sizeof s,1,f)==1);
            r->tail=i+1;
        }
        CHECK(!fflush(f) && !fsync(fileno(f)));
        if(done) break;
        usleep(125000);
    }
    CHECK(!fclose(f));
}

int main(int argc,char **argv) {
    CHECK(argc>=4 && getpid()==1);
    Ring *r=mmap(NULL,sizeof *r,PROT_READ|PROT_WRITE,MAP_SHARED|MAP_ANONYMOUS,-1,0);
    CHECK(r!=MAP_FAILED);
    int root=open("/",O_DIRECTORY|O_RDONLY);
    CHECK(root>=0 && dup2(root,STDIN_FILENO)>=0);
    pid_t sampler=fork();
    CHECK(sampler>=0);
    if(!sampler) {
        sample(r,argv[2]); return 0;
    }
    U start=now();
    while(!r->heartbeat) {CHECK(now()-start<100*MS);usleep(1000);}
    pid_t writer=fork();
    CHECK(writer>=0);
    if(!writer) {drain(r,argv[1]);return 0;}
    pid_t job=fork();
    CHECK(job>=0);
    if(!job) {
        cpu_set_t cpus;
        CPU_ZERO(&cpus);
        for(int i=1;i<10;i++) CPU_SET(i,&cpus);
        CHECK(!sched_setaffinity(0,sizeof cpus,&cpus));
        CHECK(dup2(open("/dev/null",O_RDONLY),STDIN_FILENO)>=0);
        execvp(argv[3],argv+3);
        _exit(91);
    }
    int alive=3;
    while(alive) {
        int status;
        pid_t p=waitpid(-1,&status,WNOHANG);
        CHECK(p>=0);
        if(p) {
            CHECK(WIFEXITED(status) && WEXITSTATUS(status)==0);
            if(p==job) r->stop=1;
            if(p==sampler || p==writer) CHECK(r->done);
            if(p==job || p==sampler || p==writer) alive--;
        }
        U last=r->heartbeat;
        CHECK(r->done || now()-last<=100*MS);
        usleep(1000);
    }
    CHECK(r->done && r->head==r->tail);
    return 0;
}
