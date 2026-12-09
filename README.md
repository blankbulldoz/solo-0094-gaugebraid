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
| `POST /publish` | `{"expected":1,"profile":{"mode":"quiet","max_inflight":6,"max_samples":512}}` |
| `POST /restore` | `{"expected":2}`，以新代次复原上一份配置 |
| `POST /observation/start` | `{"candidate_mode":"forensic","budget_kib":16384}`，开启在线对照，候选档位只写独立目录 |
| `POST /observation/stop` | `{"mode":"finish"}` 等齐已入队写证后关闭；`{"mode":"cancel"}` 中途取消，未写部分计入缺口 |
| `GET /observation?session=1` | 对照台账：每探针进入数、完成数、原始样本量、候选帧与正式帧挂接、缺口区间 |
| `GET /observation/evidence?session=1&limit=8` | 读回候选介质上的原始 NDJSON 帧 |

首个批段示例：

```sh
curl --fail-with-body -sS http://127.0.0.1:8734/pulse/v1/probes/bench-x/batches \
  -H 'Content-Type: application/json' \
  --data '{"sequence":1,"samples":[{"tick":0,"operation":"read","micros":83}]}'
```

支持 `read`、`write`、`flush`。`tick` 为探针事件拍，整数 `0..1099511627775`，终止封线可取上界加 1。窗口是 `[start,end)`。时延 `micros` 为 `0..60000000`，各桶上界含等号，最后一桶收集超过最大上界的样本。拍窗未出现的操作没有样本。探针之间的拍号默认互不对齐。业务时延描述被测操作，客户端延迟描述采集服务接单。

档位 `quiet` 只聚合，`bundle` 写入并同步完整原始批段，`forensic` 细化大批段的同步粒度。两个留证档位产生同语义的 NDJSON 帧。每片不拆分批段，保留最近两片，轮转期间创建新片时最多短暂占用第三片空间。若当前片写入遇到介质错误，接收端可以发布 `quiet` 继续聚合，进程生命周期内会保守禁用写证。业务拒绝可按 `error` 字段识别；断线后先读探针回执再判断下一序号。留证帧号和探针序号分别独立，关闭留证不会推进帧号。

## 在线对照

值班员考虑切换留证档位时，可以在不动正式策略的前提下开启一次在线对照：正式路径仍按当前档位接单和留证，对照侧把**实际接纳成功**的批段按候选档位（如 `forensic`）写入进程数据目录下独立的 `observation/` 子目录。对照有自己的帧号、片段、预算和台账，不推进正式帧号，也不改变回执、拍窗分布、接纳额度和 `/medium` 统计；候选写证由场次专属线程执行，正式接单线程只入队，客户端延迟不承担候选介质的同步开销。确认重投不进入对照。

- `POST /observation/start` 开启场次，同一时间只允许一个进行中的场次，重复开启返回 409。
- `POST /observation/stop` 支持两种关闭：`finish` 等齐已入队的候选写证，全部逐笔完成；`cancel` 中途取消，队列中尚未写证的批段立即计入缺口。
- 候选介质达到预算或写入失败后场次进入停写状态，正式接单继续全数成功；台账按探针给出 `attempted`、`completed`、`original_samples` 以及 `missing_ranges`（连续闭区间），取消或介质满时仍能逐笔核对未获得候选结果的范围，每个候选帧都挂接同批的正式 `evidence_frame` 与摘要。
- `GET /observation/evidence` 可直接读回候选 NDJSON 帧，与同批正式留证按摘要和样本量核对。
- 工作台「在线对照」面板可在线开启、等齐关闭或中途取消，并实时显示每探针的完成与缺口范围。

`python3 -m gaugebraid.operator verify shadow` 在同一服务进程内演练：开启对照三路各 36 批 512 样本、关闭观测同输入复测、观测中途取消、候选介质满四种情形，并核对正式接单全数成功、客户端 p95 不超过 150 ms、正式留证只反映实际接纳的批段。

## 工作流验证

```sh
python3 -m compileall -q gaugebraid
python3 -m gaugebraid.operator verify all
```

生产工作流检查使用隔离临时路径和真实 HTTP 请求，涵盖工作台、批段重投、封线、留证轮转、同进程策略切换、接纳饱和及在线对照（开启/关闭复测/中途取消/候选介质满）。自动化测试留待后续。
