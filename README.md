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
| `GET /probes/{probe}/context?sequence=…&index=…&before=12&after=12` | 慢操作原始上下文，按探针原始提交顺序返回，缺口标明原因 |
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

## 慢操作原始上下文查阅

值班员排查读写毛刺时，用 `GET /probes/{probe}/context` 按探针原始提交顺序取回同一慢点前后的原始样本。慢操作身份由批段序号 `sequence` 与批段内样本下标 `index` 确定，`before`、`after` 分别取慢点前后的样本条数（默认各 12，单边 0–24，前后合计不超过 24，含慢点单次最多返回 25 条原始样本）。

返回的 `samples` 严格按该探针的原始提交顺序排列，每条带 `position`（`before`/`slow`/`after`）、所属批段、下标、帧号、接纳代次与原始 `tick`/`operation`/`micros`。任何无法连续取得的区间都在 `gaps` 中标明原因并截断，缺口两侧的样本不会被当作相邻样本拼接：

- `evidence_quiet`：该区间在 `quiet` 档位接纳，回执 `evidence_frame` 为 `null`，没有原始帧；慢点本身处于该区间时返回 404。
- `evidence_rotated`：该区间所在留证片已被轮转删除；慢点本身已轮出时返回 404。
- `evidence_boundary`：已到该探针进程内已知的提交边界。
- `evidence_budget`：本次查询从介质读取的原始留证达到 256 KiB 上限，剩余上下文未读取。
- `evidence_pruned`：区间早于进程内留证账目的有界保留范围，证据不足。

`read` 字段给出本次实际读取字节数、预算、读到的帧数与片数，单次查询读取的原始留证总计不超过 256 KiB（跳过的行同样计入字节）。查询与档位变化都在同一实例完成，查询期间采集端继续接单、帧号继续推进；再次查询同一慢点时其帧号与上下文保持稳定。用 192 样本批段、慢点放在批段首或尾、前后各 12 条的演练见 `python3 -m gaugebraid.operator verify context`。

## 工作流验证

```sh
python3 -m compileall -q gaugebraid
python3 -m gaugebraid.operator verify all
```

生产工作流检查使用隔离临时路径和真实 HTTP 请求，涵盖工作台、批段重投、封线、留证轮转、同进程策略切换、接纳饱和以及慢操作原始上下文（跨批段、跨留证片、相邻慢点重叠、`quiet` 无采样与旧片轮出两类缺口、256 KiB 读取预算和查询期间持续接单）。自动化测试留待后续。
