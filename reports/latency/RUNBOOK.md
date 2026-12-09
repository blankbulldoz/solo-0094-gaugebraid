# 批段放大长尾实验手册（可复测）

## 1. 问题陈述与结论

同一台 Linux 接收站在探针把批段放大到每批 512 样本后出现客户端长尾，值班员同时看到工作台
直方图里的业务时延（样本里的 `micros`）也在变化，担心是被测磁盘本身抖动。

本实验用同一台主机、同一种持久卷、同一套固定样本序列，把四类事实分开测量后给出结论：

| 事实 | 来源 | 结论 |
| --- | --- | --- |
| 客户端接单延迟 | 请求发出到读完回执的毫秒计时 | 512 样本时随档位拉开；8 样本时不拉开 |
| 业务时延 `micros` | 批段内样本字段 | 固定序列，两档完全相同，直方图逐桶一致 |
| 服务进程 | `/live` 的 pid/instance/start_ticks/Linux 计数 | 热处置前后同一进程，计数连续 |
| 介质行为 | `/medium` 帧数、字节、`sync_calls` 与 `/evidence` 原始帧 | 差异由每帧 `fsync` 次数解释，写入字节与帧语义两档相同 |

**根因不是磁盘抖动，而是 `forensic` 档的同步粒度随帧长放大**：

- `segment.append_frame` 在 `forensic` 档每 `SYNC_STRIDE = 512` 字节 `fsync` 一次，
  `bundle` 档每帧只 `fsync` 一次（`gaugebraid/segment.py`）。
- 实测帧长：8 样本帧 493 字节、512 样本帧 23313 字节。
- 因此 512 样本帧每帧 `forensic` 同步 46 次、`bundle` 同步 1 次；
  8 样本帧两档都只同步 1 次。
- 三个探针 × 36 批 = 108 单：512 样本 `forensic` 累计 4968 次同步，
  其余三种组合都是 108 次。该数字由 `/medium` 的 `sync_calls` 差值直接给出，
  与按帧长/步长的推算逐单元一致（矩阵 30 项检查全部通过）。

**可在服务内原地缓解的部分**：在同一进程内 `POST /pulse/v1/publish` 把档位从
`forensic` 切到 `bundle`。不重启、不断连接、不改变帧格式与语义，只把每帧多次同步
收敛为每帧一次。处置后 108 单 p95 稳定低于 60 ms（实测 25–33 ms），
接单总数、直方分布与原始留证均可用同等输入复核。

## 2. 适用范围

### 适用

- 长尾跟随**批段大小与档位**出现：帧长超过 512 字节后，`forensic` 的同步次数
  随帧长线性增长；切 `bundle` 后每帧固定一次同步。
- 可以接受"整帧一次落盘"的持久性粒度。`bundle` 仍对每一帧做 `fsync`，
  崩溃语义是"完整帧或无该帧"，只是不再保证大批段写入途中的分段持久化。
- 介质本身可写、无 I/O 错误。处置期间留证全程 `writable=true`，帧数继续累计。

### 不适用 / 需要别的判断

- **8 样本（或任何帧长 ≤ 512 字节的批段）工况**：两档每帧都只同步一次，
  切换没有同步次数收益。`small-batch-8.json` 显示两档 p95 差异在调度噪声范围内
  （两次运行方向甚至相反），此时处置收益不成立，不应把延迟变化归因于档位。
- **介质真实故障**：若 `/medium` 报 `writable=false` 或写入返回 503 `evidence_io`，
  切档位无法修复，按既有设计只能发布 `quiet` 继续聚合（进程生命周期内保守禁用写证），
  并更换/修复卷后重启新进程。
- **网络与 HTTP 栈开销**：服务端每请求 `Connection: close`，客户端每单新建 TCP 连接，
  这部分延迟与档位无关，8 样本下的几毫秒主要来自它。
- **绝对延迟数值的跨环境外推**：本报告数值测自当前 OrbStack overlay 卷
  （见各报告 `volume` 段的主机名、内核、块大小与容量）。换卷类型（tmpfs、本地盘、
  网络盘）后 `fsync` 单价不同，应在目标卷上用同一命令重测；结构性结论
  （同步次数比 46:1、8 样本无差异）只依赖帧长与 512 字节步长，与卷无关。

## 3. 仅看客户端长尾无法判断的事项

客户端计时把 HTTP 连接、排队、聚合、编码、写入、`fsync`、回包全部混在一个数字里，
无法单独归因。以下判断必须结合服务端与介质观测：

1. **是磁盘抖动还是服务内同步策略**：客户端长尾本身区分不了。需要 `/medium.sync_calls`
   与帧长推算对照——若同步次数与档位严格匹配且字节数相同，差异来自同步粒度而非介质。
2. **业务时延是否真的变差**：`micros` 是探针上报的被测操作时延，与接单路径无关。
   必须用固定序列的逐批 `micros` 摘要和工作台直方指纹核对；本实验中两档指纹逐桶相同。
3. **处置是否改变了进程身份或丢了在途单**：必须用 `/live` 的 `instance`、`pid`、
   `linux.start_ticks` 核对同一进程，并检查 `outcomes` 与每单 `revision`。
4. **原始留证是否仍完整**：客户端 201 只代表受理，必须用 `/medium`（帧数/字节/片数）
   与 `/evidence`（帧内探针、序号、摘要、样本数）核对，并可读 docket 目录下的 NDJSON。
5. **重放返回的是不是原代次结果**：必须比对重放回执与原回执的 `revision`、
   `evidence_frame`、`digest`，而不能只看 HTTP 200。

## 4. 复测方法

全部命令在仓库根目录执行，Python 3.12+、无第三方依赖。

```sh
# 一条命令跑完三个实验并刷新 reports/latency/ 下三份 JSON 报告
python3 -m gaugebraid.latency_lab all

# 也可以分步执行
python3 -m gaugebraid.latency_lab matrix   # 8/512 × bundle/forensic 四单元对照
python3 -m gaugebraid.latency_lab treat    # 512 样本同进程 forensic->bundle 热处置
python3 -m gaugebraid.latency_lab small    # 8 样本同进程两档对照
python3 -m gaugebraid.latency_lab verify   # 用固化负载起新实例独立复核处置结论
```

实验台只通过公开 HTTP 入口驱动接收站；每个单元用独立临时 docket 目录、
固定 `--segment-kib 128` 与相同初始策略（`max_inflight=6, max_samples=512`）。
运行目录在 `.gaugebraid-data/latency-lab/`（已 gitignore，结束即清理）；
报告写入 `reports/latency/` 并随仓库保留。

### 固定负载与同源关系

- 负载由 `gaugebraid.demo.batch(sequence, count, tick=0, noise=探针序号)` 确定性生成，
  探针固定 `rill-a/rill-b/rill-c`，各发 36 批。
- 8 样本组的每一批直接取对应 512 批段的前 8 条（报告 `head8_reuses_512_prefix=true`，
  并有 `micros_head8` 前缀核对）。
- 每份报告含 `overall_digest` 与逐批 `sample_digest`、`micros` 最小/最大/合计；
  `verify` 会重新生成负载并比对摘要，再以新实例复核接单总数、p95 目标与重放幂等。

## 5. 验收对照（本次运行）

### 512 样本矩阵（`reports/latency/matrix.json`）

| 档位 | p50 ms | p95 ms | worst ms | 同步次数 | 写入字节 |
| --- | --- | --- | --- | --- | --- |
| bundle | 约 16 | 约 25 | 约 34 | 108 | 2,518,461 |
| forensic | 约 86–93 | 约 96–121 | 约 102–147 | 4,968 | 2,518,461 |

两档直方指纹、共同保留帧业务内容、写入字节完全一致；30/30 检查通过。
数值随机器负载浮动，结构关系（46 倍同步差、字节相同）稳定。

### 512 样本热处置（`reports/latency/treatment-512.json`）

- 处置前 `forensic`（代次 1）108 单全部 201、实收 55,296 样本、4,968 次同步；
- 同进程发布 `bundle` 生成代次 2，`instance/pid/start_ticks` 不变；
- 处置后 108 单全部 201、实收 55,296 样本、108 次同步，p95 ≤ 60 ms（实测 25–33 ms）；
- 全程留证可写，帧累计 216；处置前已接纳批段在轮转覆盖前重放，返回 **200 +
  原代次 1 + 原帧号 + 原 digest**（`replay_before_treatment`），处置后批段重放同样幂等；
- `verify` 子命令以全新实例复跑，负载摘要一致，p95 目标再次达成。

### 8 样本工况（`reports/latency/small-batch-8.json`）

- 两阶段各 108 单、各 108 次同步（`same_sync_calls=true`）；
- 两档 p95 差值在 ±2.5 ms 内且方向不稳定，属调度噪声，**处置收益不成立**；
- 8 样本负载与 512 负载前 8 条逐条同源，可直接对照。

## 6. 服务端观测改动说明

为让"同步阶段"可由介质观测直接核对、而不是从客户端耗时反推，做了两处最小改动，
不改变任何帧格式或写入语义：

- `gaugebraid/segment.py`：`append_frame` 返回本帧实际 `fsync` 次数；
- `gaugebraid/journal.py`：累计 `sync_calls` 并在 `GET /medium` 输出。

既有 6 组工作流检查（`python3 -m gaugebraid.operator verify all`）全部仍通过。
