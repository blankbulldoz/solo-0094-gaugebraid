# 受限卷上线演练与放行判断

本目录给接班人在 Linux 容器里做一次可复现的上线演练，回答两个不能混为一谈的问题：

* **服务可访问** —— `/live`、`/medium`、`/evidence`、`/probes/{probe}` 是否都能 200 读通；
* **批段的原始留证还能提交** —— 正常留证档位下新批段能否继续写出可读的原始帧。

两者在介质写满时会分开：服务照常响应读请求，但写证批段返回 `503 evidence_io`。
放行判断以**探针回执、聚合分布、最新可读原始帧**三项各自作答，健康读 200 不构成原始留证放行。

## 一键演练

```sh
deploy/build.sh                       # 编译受限介质替身；有 Docker 时顺带构建镜像
python3 deploy/drill.py               # 默认写到 deploy/out/run-<时间>/
python3 deploy/drill.py --report /tmp/my-drill --keep
```

退出码 0 表示所有完整性检查通过且达到预期放行范围（本场景应为“仅聚合放行”）。
非 0 时 `report.json` 里仍有完整的失败定位信息。

### 演练做了什么

| 阶段 | 动作 | 判据 |
| --- | --- | --- |
| 受限卷发批段 | 探针 `shoal-a` 连续提交 512 样本批段（88 KiB 卷，单片 64 KiB，`bundle`） | 直到明确收到 `503 evidence_io`，记录失败序号与 HTTP 体 |
| 失败归因 | 读留证片字节、帧号、已接纳帧的应占字节 | 判断失败发生在**轮转新片**还是**追加当前片**；卷余量是否小于下一帧 |
| 暗中推进复核 | 对比失败前后探针快照、留证片、`/medium` 计数 | 游标、拍窗、帧号、片字节必须全部不变；同序号复投仍在介质层 503 |
| 充足卷对照 | 同一负载、同一 64 KiB 单片、64 MiB 卷 | 同序号批段必须 201 且写出可读原始帧，排除业务拒绝 |
| 在线复活 | `POST /publish` 切到 `quiet`，从失败序号重投 | 201、样本数一致、`evidence_frame` 为 `null`、帧计数不增长、原样重投幂等 |
| 恢复压测 | 独立探针 `bench-x` 连续 30 个 64 样本批段 | 全部 201；接单 p95 ≤ 80 ms |
| 三项依据 | 回执 / 聚合（逐样本重建直方图比对）/ `/evidence` 最新可读帧 | 三项分别 pass/fail，不相互替代 |
| 交班留痕 | 报告、回执、最新帧摘要、留证片副本、`/live` 实例标识 | 供 `deploy/recheck.py` 复验 |

### 受限介质怎么来的

容器里通常没有 `CAP_SYS_ADMIN`，挂不了 88 KiB 的 tmpfs，也常常没有 Docker。
`drill.py` 因此按顺序选择：

1. `root` 且 `mount -t tmpfs -o size=...` 成功 → 真实 tmpfs；
2. 否则用 `deploy/gauge-volume-shim.c` 编译出的 `libgaugevolume.so`：
   `LD_PRELOAD` 只拦截**写证进程内、留证卷目录下**的 `write(2)`，
   把该目录当作固定字节预算的介质；预算耗尽时返回 `ENOSPC`，
   与真实写满卷一致（先给出剩余字节，下一次写才失败，逼接收端自行截断回滚）。
   进程的 stdout、日志等其它 I/O 不受影响。

报告里的 `medium` 字段会写明本次用的是 `tmpfs` 还是 `ld-preload-volume`。
两条路径都走同一个接收站二进制和真实 HTTP 入口；替身只改变介质容量，不改变站内逻辑。

有 Docker 时的等价做法（镜像已按 `Dockerfile` 构建，用真实 tmpfs 卷替代替身）：

```sh
docker run --rm -p 127.0.0.1:8734:8734 --name gaugebraid-lab \
  --mount type=tmpfs,destination=/tmp/gaugebraid,tmpfs-size=90112 \
  gaugebraid:local
```

此时可先用 README 的 `operator drive` 发批段观察 503，再手工执行
`POST /publish` 复活；`drill.py` 的自动归因依赖直接读留证片，走容器路径时改由
`/evidence` 与 `/medium` 复核（归因粒度会粗一些，其余判据相同）。

## 放行判断怎么读

`verdict.txt` 与 `report.json` 的 `verdict` 段：

* `service_accessible` —— 健康读是否全通；
* `raw_evidence_committable` —— 复活后是否有**新的**原始帧可提交（`evidence_frame` 非空且帧号增长）；
* `aggregation_preserved` —— 失败批段没有并入聚合，且分布与逐样本重建一致；
* `aggregation_release_allowed` —— 完整性、回执、聚合、p95、对照卷全部通过；
* `evidence_release_allowed` —— 只有确实出现新的可读原始帧（或明确换卷复演）才为 true。

介质写满、健康读仍 200 的典型结论是：

```
放行判断：仅聚合放行
  服务可访问：通过
  原始留证可提交：不通过（卷余量 < 帧字节）
  ...
  本次仅恢复聚合；原始留证不放行，需换卷后重新演练
```

也就是说：**值班员可以在线恢复接单，但不能据此宣称原始留证已恢复。**
要恢复原始留证，换足量卷后重新发布 `bundle`/`forensic` 并从失败序号起复演一遍。

## 复验在线实例

交接材料里的 `/live` 实例标识、回执、最新帧摘要可用于事后复验：

```sh
python3 deploy/recheck.py deploy/out/run-*/recheck.json --origin http://127.0.0.1:8734
```

逐项核对 `instance`、`pid`、`linux.start_ticks`、探针回执、`/medium` 帧与字节计数、
`/evidence` 最新帧号/序号/内容 sha256；全部相符退出 0，否则 1 并打印差异。

## 前置条件与限制

* Python 3.12+，无第三方依赖；测试 `--port 0` 由操作系统选空闲端口。
* 替身需要 `gcc`/`cc`/`clang` 之一；无编译器时只能走 tmpfs（需 root）或 Docker `--mount`。
* 拍窗与回执是进程内状态，进程重启后不恢复；复验必须对**同一启动身份**做。
* 演练默认清理临时卷；`--keep` 保留整目录，`report.json` 与留证片副本始终落在 `--report` 目录。
* 这是部署演练与放行判断，不是自动化测试套件；验收仍以 `python3 -m gaugebraid.operator verify all` 为准。

## 文件

| 文件 | 作用 |
| --- | --- |
| `build.sh` | 构建受限介质替身；探测编译器，Docker 可用时构建镜像 |
| `gauge-volume-shim.c` | 写证卷的字节预算 `LD_PRELOAD` 替身（ENOSPC） |
| `drill.py` | 演练主程序：受限卷、对照卷、复活、压测、放行报告 |
| `recheck.py` | 按交接报告复验在线实例身份、回执与最新原始帧 |
| `out/` | 默认报告目录（已 gitignore） |
