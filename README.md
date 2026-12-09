# 脉栅 · Gaugebraid

脉栅接收块设备读、写和刷盘的时延样本。存储值班员用浏览器复核按来源维护的拍窗，可以在采集端持续投递期间调整留证档位，并观察同一进程的接单、留证和系统计数。

## 启动和体验

Python 3.12 及以上，无第三方 Python 依赖。建议在 Linux 上复测运行态计数。

```sh
python3 -m gaugebraid
```

打开 `http://127.0.0.1:8734`。另一终端运行样本采集，再在工作台选择 `rill-a`：

```sh
python3 -m gaugebraid.operator drive --batches 36 --samples 256
```

默认绑定回环地址。工作台与采集接口面向本机和可信实验网络；远程接入需由部署环境提供身份认证及传输保护。`--data` 为留证工作目录。每个进程在里面创建独立子目录，轮转裁剪只作用于本次目录，结束后原始证据可独立保存。拍窗和回执属于进程内状态。`--segment-kib` 默认为 128，允许 64–8192。

隔离 Linux 实例：

```sh
docker build -t gaugebraid:local .
docker run --rm --name gaugebraid-lab -p 127.0.0.1:8734:8734 gaugebraid:local
```

在浏览器发布策略后，用相同的 `drive` 参数重测。客户端输出 HTTP 结果、实收样本、接纳代次、p95、最慢批段及前后系统快照。系统 I/O 计数为整个进程累计量。写入 Linux 文件系统缓存、介质落盘与客户端耗时的关系取决于卷类型和当前压力。切换前后用 `process.instance`、`pid` 和可用时的 `linux.start_ticks` 共同核对进程身份。

## HTTP 操作

接口前缀 `/pulse/v1`，所有写操作提交 `application/json`。GET 读取已确定的状态。

| 方法和入口 | 输入或输出 |
| --- | --- |
| `GET /live` | 进程、探针表、活跃批段、当前及最近策略 |
| `GET /probes/{probe}` | 最新回执、封线、保留拍窗、桶上界 |
| `POST /probes/{probe}/batches` | `sequence` 从 1 连续递增，`samples` 含 1–512 个样本。初次接纳 201，最近原样重投 200，语义冲突 409，接纳饱和 429 |
| `POST /probes/{probe}/frontier` | `{"frontier":64}`，关闭 64 拍之前的窗口 |
| `GET /medium` | 滚动留证字节数、帧数、片数及单片上限 |
| `GET /evidence?limit=8` | 保留的原始帧尾部。`limit` 可取 1–16，按帧号递增 |
| `POST /probes/{probe}/handoff` | `{"sequence":9,"samples":[...]}`，只读核对旧批段是否已接纳，并给出 `next_sequence` |
| `POST /publish` | `{"expected":1,"profile":{"mode":"quiet","max_inflight":6,"max_samples":512}}` |
| `POST /restore` | `{"expected":2}`，以新代次复原上一份配置 |

首个批段示例：

```sh
curl --fail-with-body -sS http://127.0.0.1:8734/pulse/v1/probes/bench-x/batches \
  -H 'Content-Type: application/json' \
  --data '{"sequence":1,"samples":[{"tick":0,"operation":"read","micros":83}]}'
```

支持 `read`、`write`、`flush`。`tick` 为探针事件拍，整数 `0..1099511627775`，终止封线可取上界加 1。窗口是 `[start,end)`。时延 `micros` 为 `0..60000000`，各桶上界含等号，最后一桶收集超过最大上界的样本。拍窗未出现的操作没有样本。探针之间的拍号默认互不对齐。业务时延描述被测操作，客户端延迟描述采集服务接单。

档位 `quiet` 只聚合，`bundle` 写入并同步完整原始批段，`forensic` 细化大批段的同步粒度。两个留证档位产生同语义的 NDJSON 帧。每片不拆分批段，保留最近两片，轮转期间创建新片时最多短暂占用第三片空间。若当前片写入遇到介质错误，接收端可以发布 `quiet` 继续聚合，进程生命周期内会保守禁用写证。业务拒绝可按 `error` 字段识别；断线后先读探针回执再判断下一序号。留证帧号和探针序号分别独立，关闭留证不会推进帧号。

### 交接核验

探针掉线重连后，本机游标可能已越过那笔尚未确认的旧批段，而 `/probes/{probe}` 只保留最新回执。`POST /probes/{probe}/handoff` 用探针、旧序号和原始批段内容做只读判定，不接纳、不留证、不改拍窗或游标：

| `verdict` | `basis` | 含义 |
| --- | --- | --- |
| `accepted` | `receipt` | 该序号即最新回执，内容一致 |
| `accepted` | `retained_frame` | 旧序号，原始留证帧仍在保留片内且内容一致 |
| `conflict` | `receipt_conflict` / `retained_conflict` | 同序号但内容不同 |
| `awaited` | `awaited` / `ahead` | 未接纳；`awaited` 正是下一序号，`ahead` 为跳序 |
| `unknown` | `frame_rotated` / `no_raw_frame` / `out_of_scope` / `frame_unreadable` / `not_observed` | 无原始字节可再比对 |

`accepted` 为三态：`true` 已接纳且内容一致，`false` 已接纳但内容不同或尚未接纳，`null` 无从判定。`sequence_accepted` 说明该序号是否已被本机游标越过；`next_sequence` 给出下一笔起点。`unknown` 时 `evidence` 仍报告可知范围：`retained_frames`（可读帧号区间）、`known_sequences`（该探针已知序号区间）、`frames_written`、`segments` 与 `writable`。可用 `python3 -m gaugebraid.operator verify cover` 复测 bundle、轮出后和 `quiet` 三种工况；每种工况在另一来源持续投递时做 30 次核验，客户端 p95 须不超过 80 ms。

## 工作流验证

```sh
python3 -m compileall -q gaugebraid
python3 -m gaugebraid.operator verify all
```

生产工作流检查使用隔离临时路径和真实 HTTP 请求，涵盖工作台、批段重投、封线、留证轮转、交接核验、同进程策略切换及接纳饱和。另可用 `python3 -m gaugebraid.operator drive --probes bench-x --batches 40 --samples 512` 在已运行实例上连续投递，再用工作台「交接核验」或同一入口复核。演练前后用 `/live` 的 `process.instance`、`pid` 与 `linux.start_ticks` 对齐同一实例。自动化测试留待后续。
