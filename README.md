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
| `GET /live` | 进程、探针表、活跃批段、当前及最近策略、各次切换的排空与最终帧边界 |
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

### 切换排空与最终帧边界

每次实际代次变更都会在 `/live` 的 `cutovers` 中登记一笔切换记录，回答“旧档位最后可能写入的留证是否已经确定”：

- `state`：`draining` 表示发布时纳入的旧代次在途接单尚有 `remaining` 笔；全部按原策略完成或明确失败后翻转为 `settled`，此后旧档位不可能再出现留证帧。
- `last_old_frame`：旧代次接单真实写入的最大帧号，即这次变更的最终帧边界；旧档位本身不写证（如从 `quiet` 切出）时保持 `null`，与“尚未确定”区分。重放不产生帧，也不会移动边界。
- `finished` / `failed`：旧接单的两类明确终态；失败同样释放接纳名额并让切换确定，不会留下永久排空中的记录。
- 同配置重投不生成新代次，也不生成切换记录；无旧在途的切换登记即为 `settled`。

工作台“切换排空”面板按代次展示状态徽标、剩余单数与最终帧。判定完成只依赖进程内记账，票据结束与记账在同一把锁内提交，因此从最后一笔旧接单回执返回到首次读到 `settled` 只有一次查询的延迟。

## 工作流验证

```sh
python3 -m compileall -q gaugebraid
python3 -m gaugebraid.operator verify all
```

生产工作流检查使用隔离临时路径和真实 HTTP 请求，涵盖工作台、批段重投、封线、留证轮转、同进程策略切换及接纳饱和。`cutover` 演练用六路探针各 100 个 512 样本批段持续压入，先在 `/live` 观察到至少三笔 `forensic` 在途接单再发布 `quiet`，并以不超过 10 ms 的间隔轮询，校验最后旧回执到首次 `settled` 不超过 80 ms、最终帧边界与回执和留证尾部一致；对照轮保留一笔旧接单验证不会提前完成，再原地复原验证两次切换的完成条件互不混算。为把“最后一笔旧接单”确定性地留在客户端手中，演练实例仅在设置 `GAUGEBRAID_DRILL_GATE` 与 `GAUGEBRAID_DRILL_PROBE` 环境变量时启用接单保持闸门，默认部署不受影响。自动化测试留待后续。
