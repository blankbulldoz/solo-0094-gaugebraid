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

首个批段示例：

```sh
curl --fail-with-body -sS http://127.0.0.1:8734/pulse/v1/probes/bench-x/batches \
  -H 'Content-Type: application/json' \
  --data '{"sequence":1,"samples":[{"tick":0,"operation":"read","micros":83}]}'
```

支持 `read`、`write`、`flush`。`tick` 为探针事件拍，整数 `0..1099511627775`，终止封线可取上界加 1。窗口是 `[start,end)`。时延 `micros` 为 `0..60000000`，各桶上界含等号，最后一桶收集超过最大上界的样本。拍窗未出现的操作没有样本。探针之间的拍号默认互不对齐。业务时延描述被测操作，客户端延迟描述采集服务接单。

档位 `quiet` 只聚合，`bundle` 写入并同步完整原始批段，`forensic` 细化大批段的同步粒度。两个留证档位产生同语义的 NDJSON 帧。每片不拆分批段，保留最近两片，轮转期间创建新片时最多短暂占用第三片空间。若当前片写入遇到介质错误，接收端可以发布 `quiet` 继续聚合，进程生命周期内会保守禁用写证。业务拒绝可按 `error` 字段识别；断线后先读探针回执再判断下一序号。留证帧号和探针序号分别独立，关闭留证不会推进帧号。

## 工作流验证

```sh
python3 -m compileall -q gaugebraid
python3 -m gaugebraid.operator verify all
```

生产工作流检查使用隔离临时路径和真实 HTTP 请求，涵盖工作台、批段重投、封线、留证轮转、同进程策略切换及接纳饱和。自动化测试留待后续。

## 接单与封线竞态验收

`accept` 对已经运行中的服务执行一次可重复的竞态验收，值班员不需要停站：

```sh
python3 -m gaugebraid.operator accept --origin http://127.0.0.1:8734
python3 -m gaugebraid.operator accept --origin http://127.0.0.1:8734 --detail
```

- 起点从 `/probes/bench-x` 的当前封线、末次回执以及 `/live` 的生效留证档位和进程实例读取，不假设空实例；同一服务可以反复执行，两次之间不会互相污染。
- 每轮用当前封线作为批段首个拍号提交 128 个样本，并把封线推进到恰好等于样本之后（`frontier + 64`），从而同时覆盖「批段先到、封线后到」与「封线先到、批段后到」两种顺序，再复演一次封线恰好相等的提交。
- 并发轮让批段与封线通过两个线程同时提交；先后只按服务回执和实际入账分布判定，不看客户端哪条响应先收到。若两笔请求区间没有真实重叠，结论会明确说明「没有以真实到达先后作判定」，而不是装作已经覆盖。
- 每轮都会核对：接单回执内容与摘要、被拒批段不改变分布也不推进序号、封窗样本总量、下一笔合法序号、精确重投不重复计数；留证档位可查时，还会按回执指向的帧号核对原始留证，轮出保留范围的帧单独标注。`quiet` 档明确给出「只核对采集成功，无可查原始留证」。
- 演练期间另一路持续向 `bench-y`（可换）提交；结束时用同一实例标识核对它的回执序号与分布是否同步前进。
- 默认 30 轮、整套 15 秒上限；预算不足时以 `budget_exhausted` 给出明确结论。状态取值为 `pass`、`pass_without_evidence`、`fail`、`budget_exhausted`、`precheck_failed`、`unreachable`，进程退出码 0 只对应前两者。
- `--probe`、`--side`、`--rounds`、`--samples`、`--budget`、`--timeout` 可调；`--detail` 输出每轮请求与核对明细。

