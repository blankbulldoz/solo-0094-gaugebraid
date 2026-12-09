/*
 * gauge-volume-shim - 受限留证卷的确定性介质替身
 *
 * 用途：验收容器通常没有 CAP_SYS_ADMIN，无法挂载 88 KiB 的 tmpfs；
 * 又常常没有 Docker，无法用 `--mount size=` 复现真实的盘满。本替身以
 * LD_PRELOAD 拦截写证进程里的 write(2)，把 `GAUGE_VOLUME_ROOT` 子树视为一块
 * 固定字节预算的介质。预算耗尽时 write 返回 ENOSPC，与真实写满卷的行为一致。
 *
 * 约束：
 *   - 只统计普通文件，且只统计 root 之下；忽略符号链接和目录本身。
 *   - 只截断 root 之内 fd 的写入，进程其它 I/O（stdout、日志）不受影响。
 *   - 预算是卷容量，不是配额：已用字节按目录求和，和真实卷一样可被删除释放。
 *   - 逐次写入最多给出剩余字节，再下一次写才返回 ENOSPC；这逼真地留下半片，
 *     使接收端必须自行回滚截断。
 *   - 装载时需同时设置 GAUGE_VOLUME_ROOT 与 GAUGE_VOLUME_BYTES，
 *     两者缺一即完全不拦截，避免误伤正常进程。
 *
 * 编译：cc -O2 -fPIC -shared -o libgaugevolume.so gauge-volume-shim.c -ldl
 * 说明：本文件只在演练中作介质替身；接收站自身不含任何本替身逻辑。
 */
#define _GNU_SOURCE
#include <dirent.h>
#include <dlfcn.h>
#include <errno.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>

typedef ssize_t (*write_fn)(int, const void *, size_t);

static write_fn real_write;
static char root_path[PATH_MAX];
static long long budget_bytes = -1;
static int ready;
static __thread int guard;

static void boot(void) {
    if (ready) return;
    ready = 1;
    real_write = (write_fn)dlsym(RTLD_NEXT, "write");
    const char *root = getenv("GAUGE_VOLUME_ROOT");
    const char *budget = getenv("GAUGE_VOLUME_BYTES");
    root_path[0] = '\0';
    if (root && realpath(root, root_path) == NULL) root_path[0] = '\0';
    if (budget) budget_bytes = atoll(budget);
}

static int inside(int fd) {
    char link[64];
    char target[PATH_MAX];
    int name = snprintf(link, sizeof link, "/proc/self/fd/%d", fd);
    (void)name;
    ssize_t got = readlink(link, target, sizeof target - 1);
    if (got <= 0) return 0;
    target[got] = '\0';
    size_t size = strlen(root_path);
    return strncmp(target, root_path, size) == 0 &&
           (target[size] == '/' || target[size] == '\0');
}

static long long sum_dir(const char *dir, int depth) {
    if (depth > 8) return 0;
    DIR *stream = opendir(dir);
    if (!stream) return 0;
    long long total = 0;
    struct dirent *entry;
    while ((entry = readdir(stream)) != NULL) {
        if (entry->d_name[0] == '.') continue;
        char child[PATH_MAX];
        if (snprintf(child, sizeof child, "%s/%s", dir, entry->d_name) >= (int)sizeof child)
            continue;
        struct stat info;
        if (lstat(child, &info) != 0) continue;
        if (S_ISREG(info.st_mode)) total += info.st_size;
        else if (S_ISDIR(info.st_mode)) total += sum_dir(child, depth + 1);
    }
    closedir(stream);
    return total;
}

ssize_t write(int fd, const void *buf, size_t count) {
    boot();
    if (!real_write) {
        errno = ENOSYS;
        return -1;
    }
    if (!root_path[0] || budget_bytes < 0 || guard || !inside(fd))
        return real_write(fd, buf, count);
    guard = 1;
    long long used = sum_dir(root_path, 0);
    guard = 0;
    long long room = budget_bytes - used;
    if (room <= 0) {
        errno = ENOSPC;
        return -1;
    }
    size_t allowed = (long long)count > room ? (size_t)room : count;
    return real_write(fd, buf, allowed);
}
