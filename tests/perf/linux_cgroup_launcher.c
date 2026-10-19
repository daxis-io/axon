/* Qualification proposal: birth in the measured cgroup; controller stays outside. */
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <grp.h>
#include <inttypes.h>
#include <linux/capability.h>
#include <linux/close_range.h>
#include <linux/magic.h>
#include <linux/sched.h>
#include <poll.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mount.h>
#include <sys/prctl.h>
#include <sys/statfs.h>
#include <sys/statvfs.h>
#include <sys/syscall.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

extern char **environ;
struct ready {
    int stage, error, pid, uid, gid, nnp;
    uint64_t effective, permitted, inheritable, ambient, at_ns;
    char cgroup[512];
};

static uint64_t now_ns(void) {
    struct timespec t;
    if (clock_gettime(CLOCK_MONOTONIC, &t)) _exit(125);
    return (uint64_t)t.tv_sec * 1000000000 + t.tv_nsec;
}

static void failed(int fd, struct ready *r, int stage) {
    r->stage = stage; r->error = errno; r->at_ns = now_ns();
    ssize_t sent;
    do { sent = write(fd, r, sizeof(*r)); } while (sent < 0 && errno == EINTR);
    _exit(125);
}

int main(int argc, char **argv) {
    if (argc < 5 || strcmp(argv[3], "--") || argv[4][0] != '/') return 125;
    /* Clear the controller's inherited spawn-time cancellation mask. */
    sigset_t mask;
    if (sigemptyset(&mask) || sigprocmask(SIG_SETMASK, &mask, NULL)) return 125;
    char *end;
    long group_arg = strtol(argv[1], &end, 10);
    if (*end || group_arg < 3 || group_arg > 1048576) return 125;
    long receipt_arg = strtol(argv[2], &end, 10);
    if (*end || receipt_arg < 3 || receipt_arg > 1048576 || receipt_arg == group_arg) return 125;
    int group_fd = (int)group_arg, receipt_fd = (int)receipt_arg;
    struct statfs fs;
    if (fstatfs(group_fd, &fs) || fs.f_type != CGROUP2_SUPER_MAGIC) return 125;
    int pipe_fd[2];
    if (pipe2(pipe_fd, O_CLOEXEC)) return 125;
    struct clone_args args = { .flags = CLONE_INTO_CGROUP | CLONE_NEWNS,
                              .exit_signal = SIGCHLD, .cgroup = (uint64_t)group_fd };
    uint64_t requested = now_ns();
    pid_t child = (pid_t)syscall(SYS_clone3, &args, sizeof(args));
    if (child < 0) {
        dprintf(receipt_fd, "{\"error\":\"clone3\",\"errno\":%d}\n", errno);
        return 125;
    }
    if (!child) {
        /* No interpreter state or allocator is inherited: this is a single-threaded native helper. */
        struct ready r = { .pid = getpid() };
        close(pipe_fd[0]);
        int fd = open("/proc/self/cgroup", O_RDONLY | O_CLOEXEC);
        if (fd < 0) failed(pipe_fd[1], &r, 1);
        ssize_t n = read(fd, r.cgroup, sizeof(r.cgroup)-1);
        close(fd);
        if (n <= 0 || n == (ssize_t)sizeof(r.cgroup)-1) { errno = EOVERFLOW; failed(pipe_fd[1], &r, 2); }
        r.cgroup[n] = 0;
        if (setsid() < 0) failed(pipe_fd[1], &r, 3);
        if (mount(NULL, "/", NULL, MS_REC | MS_PRIVATE, NULL)) failed(pipe_fd[1], &r, 4);
        if (mount("/sys/fs/cgroup", "/sys/fs/cgroup", NULL, MS_BIND, NULL)) failed(pipe_fd[1], &r, 5);
        if (mount(NULL, "/sys/fs/cgroup", NULL, MS_BIND | MS_REMOUNT | MS_RDONLY, NULL)) failed(pipe_fd[1], &r, 6);
        if (prctl(PR_SET_KEEPCAPS, 0, 0, 0, 0)) failed(pipe_fd[1], &r, 7);
        if (prctl(PR_CAP_AMBIENT, PR_CAP_AMBIENT_CLEAR_ALL, 0, 0, 0)) failed(pipe_fd[1], &r, 8);
        if (setgroups(0, NULL) || setresgid(65534, 65534, 65534) || setresuid(65534, 65534, 65534))
            failed(pipe_fd[1], &r, 9);
        struct __user_cap_header_struct header = { .version = _LINUX_CAPABILITY_VERSION_3, .pid = 0 };
        struct __user_cap_data_struct caps[2] = {{0}, {0}};
        if (syscall(SYS_capset, &header, caps) || syscall(SYS_capget, &header, caps)) failed(pipe_fd[1], &r, 10);
        r.effective = (uint64_t)caps[0].effective | ((uint64_t)caps[1].effective << 32);
        r.permitted = (uint64_t)caps[0].permitted | ((uint64_t)caps[1].permitted << 32);
        r.inheritable = (uint64_t)caps[0].inheritable | ((uint64_t)caps[1].inheritable << 32);
        for (int cap = 0; cap < 64; cap++) {
            int active = prctl(PR_CAP_AMBIENT, PR_CAP_AMBIENT_IS_SET, cap, 0, 0);
            if (active < 0 && errno == EINVAL) break;
            if (active < 0) failed(pipe_fd[1], &r, 11);
            if (active) r.ambient |= (uint64_t)1 << cap;
        }
        if (prctl(PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0)) failed(pipe_fd[1], &r, 12);
        r.uid = getuid(); r.gid = getgid(); r.nnp = prctl(PR_GET_NO_NEW_PRIVS, 0, 0, 0, 0);
        if (r.uid != 65534 || r.gid != 65534 || r.nnp != 1 || r.effective || r.permitted || r.inheritable || r.ambient) {
            errno = EPERM; failed(pipe_fd[1], &r, 13);
        }
        if (statfs("/sys/fs/cgroup", &fs) || !(fs.f_flags & ST_RDONLY)) {
            errno = EROFS; failed(pipe_fd[1], &r, 14);
        }
        if (syscall(SYS_close_range, 3u, ~0u, CLOSE_RANGE_CLOEXEC)) failed(pipe_fd[1], &r, 15);
        r.at_ns = now_ns();
        if (write(pipe_fd[1], &r, sizeof(r)) != (ssize_t)sizeof(r)) _exit(125);
        execve(argv[4], &argv[4], environ);
        failed(pipe_fd[1], &r, 16);
    }
    close(pipe_fd[1]);
    struct ready r[2] = {{0}};
    size_t received = 0;
    uint64_t deadline = now_ns() + 5000000000;
    int invalid = 0;
    for (;;) {
        struct pollfd poll_fd = { .fd = pipe_fd[0], .events = POLLIN | POLLHUP };
        uint64_t at = now_ns();
        if (at >= deadline) { invalid = 1; break; }
        int ms = (int)((deadline - at)/1000000);
        int p = poll(&poll_fd, 1, ms > 0 ? ms : 1);
        if (p < 0 && errno == EINTR) continue;
        if (p <= 0 || received == sizeof(r)) { invalid = 1; break; }
        ssize_t n = read(pipe_fd[0], (char *)r + received, sizeof(r)-received);
        if (n < 0 && errno == EINTR) continue;
        if (n < 0) { invalid = 1; break; }
        if (!n) break;
        received += (size_t)n;
    }
    close(pipe_fd[0]);
    uint64_t handshake = now_ns();
    if (invalid || received != sizeof(r[0]) || r[0].stage || r[0].pid != child) {
        int stage = received >= 2*sizeof(r[0]) ? r[1].stage : r[0].stage;
        int error = received >= 2*sizeof(r[0]) ? r[1].error : r[0].error;
        dprintf(receipt_fd, "{\"error\":\"bootstrap\",\"stage\":%d,\"errno\":%d,\"invalid_handshake\":%s}\n", stage, error, invalid ? "true" : "false");
        kill(child, SIGKILL);
        while (waitpid(child, NULL, 0) < 0 && errno == EINTR) {}
        return 125;
    }
    /* The inherited cgroup path is restricted to kernel-safe alphanumeric path components. */
    for (char *p = r[0].cgroup; *p; p++) {
        if (!((*p >= 'a' && *p <= 'z') || (*p >= 'A' && *p <= 'Z') || (*p >= '0' && *p <= '9') ||
              *p == '/' || *p == ':' || *p == '-' || *p == '_' || *p == '.' || *p == '\n')) {
            kill(child, SIGKILL); waitpid(child, NULL, 0); return 125;
        }
        if (*p == '\n') *p = 0;
    }
    if (dprintf(receipt_fd, "{\"clone_into_cgroup\":true,\"child_pid\":%d,\"uid\":%d,\"gid\":%d,"
                "\"cap_eff\":%" PRIu64 ",\"cap_prm\":%" PRIu64 ",\"cap_inh\":%" PRIu64 ",\"cap_amb\":%" PRIu64 ","
                "\"no_new_privs\":%d,\"cgroup_read_only\":true,\"born_cgroup\":\"%s\\n\","
                "\"clone_requested_ns\":%" PRIu64 ",\"ready_ns\":%" PRIu64 ",\"exec_handshake_ns\":%" PRIu64 "}\n",
                child, r[0].uid, r[0].gid, r[0].effective, r[0].permitted, r[0].inheritable, r[0].ambient,
                r[0].nnp, r[0].cgroup, requested, r[0].at_ns, handshake) < 0 || fsync(receipt_fd)) {
        kill(child, SIGKILL); waitpid(child, NULL, 0); return 125;
    }
    close(receipt_fd); close(group_fd);
    int status;
    while (waitpid(child, &status, 0) < 0) if (errno != EINTR) return 125;
    if (WIFEXITED(status)) return WEXITSTATUS(status);
    return WIFSIGNALED(status) ? 128 + WTERMSIG(status) : 125;
}
