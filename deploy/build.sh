#!/bin/sh
# 构建交班演练用的两件东西：
#   1. 受限介质的写证替身 libgaugevolume.so（无 CAP_SYS_ADMIN 时用）
#   2. 接收站镜像 gaugebraid:local（有 Docker 时用）
# 用法：deploy/build.sh [--no-image]
set -eu

here=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
root=$(dirname "$here")
out=${GAUGE_SHIM_DIR:-$here/build}
mkdir -p "$out"

compiler=""
for candidate in gcc cc clang; do
    if command -v "$candidate" >/dev/null 2>&1; then
        # 试编译一次，排除只接受无参调用的包装脚本。
        if printf 'int main(void){return 0;}\n' | "$candidate" -x c -o "$out/.compiler-probe" - >/dev/null 2>&1; then
            compiler=$candidate
            rm -f "$out/.compiler-probe"
            break
        fi
    fi
done
if [ -z "$compiler" ]; then
    echo "缺少可用的 C 编译器（gcc/cc/clang），无法构建受限介质替身" >&2
    exit 1
fi

"$compiler" -O2 -fPIC -shared -o "$out/libgaugevolume.so" "$here/gauge-volume-shim.c" -ldl
echo "已构建 $out/libgaugevolume.so（$compiler）"

if [ "${1:-}" = "--no-image" ]; then
    echo "按要求跳过镜像构建"
elif command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1; then
    docker build -f "$root/Dockerfile" -t gaugebraid:local "$root"
    echo "已构建镜像 gaugebraid:local"
else
    echo "未检测到可用 Docker；演练改走本地受限替身路径" >&2
fi
