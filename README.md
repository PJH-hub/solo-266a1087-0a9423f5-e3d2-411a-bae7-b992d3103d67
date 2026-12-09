# 单线计件页 · Flask + 本地 WAL（可撤销误换班 + 离线补报）

产线不停，值班员误点「换班」后，班产量被拆到两张班单里。本项目提供一个 Flask
单线计件页面：**报件数、开首班/换班、按班号查产量、按误开的班号撤销那次换班、
按 CSV 把工位离线产量补回原班**。
所有写操作先写本地 WAL 并 `fsync`，**落盘才确认**；并发报数与换班严格按
WAL 落盘顺序归班；撤销只合并误分界两侧的两张原班单，且幂等、可在半写崩溃后重做。
离线补报以 `(工位号, 工位内流水号)` 为身份去重，整份清单一条 WAL 帧原子落盘。

## 1. 场景与语义（与需求逐条对应）

样例故事（`samples/reproduce.py` 自动造数并断言）：

```
S00 更早的正常班  产量 10
  └─(正常换班)→ S01 在产班  报 12+8 = 20
        └─(★误点换班，误分界 b1)→ S02 误开的班单  报 5
              └─(之后的正常换班 b2)→ S03 当前班  报 7
```

- 撤销时填写**误开的班号 `S02`**：系统找到创建 `S02` 的那条分界 `b1`
  （`S01 → S02`），只给 `S01`、`S02` 打合并标记，合并产量 `20+5=25`。
- `S00`（分界之前）与 `S03`（之后的正常换班）**产量原样不动**，当前班仍是 `S03`，产线不中断。
- 用两张原班单编号 `S01`、`S02` 分别查询，都能看到：
  - `前班号`：`S01` 的前班是 `S00`；`S02` 的前班是 `S01`（响应同时给中英文字段）；
  - `合并后产量`：都是 `25`，以及成员明细 `S01 直接 20 + S02 直接 5`。
- 重复撤销 `S02`：返回 `idempotent=true`、`wal_bytes=0`，**不再写 WAL、不再加数**，合并记录仍只有一条。

半写强退故事（故事 B，班号 `T00..T03`，合计 48）：

1. 对 `T02` 触发故障注入：一笔完整的 `MERGE` 帧只写前一半字节（实测 197 字节帧写 98 字节），
   不 fsync、不应用，进程立即被 `SIGKILL`（退出码 `-9`）。
2. **挂原数据卷重启**：恢复扫描读到整个 WAL（实测 1210 字节），发现半帧长度/内容不完整，
   在最后一个有效帧处截断尾部（实测截断 98 字节），回放 9 条已确认记录。
3. 重启后仍见 `T01=24`、`T02=6` 两个原班（无合并），已确认计件合计 48 一笔不少；
   对 `T02` 重新撤销成功，合并 `T01+T02=30`。
4. 再次重启：WAL 回放 10 条帧（9 业务 + 1 MERGE），**已确认的合并仍然有效**。

离线补报故事（故事 C，本机一键脚本的第 C-1/C-2/C-3 阶段）：

- 值班员在页面选择 CSV 文件（或直接粘贴），每行四列：**工位号、工位内流水号、原班号、件数**；
  整份清单作为**一条** `BACKFILL` 帧一次写全并 `fsync`，落盘才确认。
- 原班若已并入前班，补报仍计入**原班的直接产量**；用两张班单号查询，合并产量
  （= 两侧 PIECE 之实时求和）随之更新。
- 身份 =（工位号 + 工位内流水号）。已入账的记录重传时识别为「已入账」，不再加数；
  两份清单并发提交时，重叠记录也只计一次。
- 同一身份对应不同班号或件数、或清单含未知班号，页面指出问题行（含 CSV 行号），
  **整份退回、不落盘**；清单格式错误（表头缺列、列数不足）同样整份退回。
- 核对清单的慢解析在全局锁**之外**完成；核对与落盘期间，其他工位仍可报件、
  值班员仍可换班（这些写入按 WAL 落盘顺序排序）。
- 补报响应逐行标注「本次新增」/「已入账」，并给出本次实际写入字节。
- 补报途中强退（`POST /api/debug/crash-half-backfill`）：`BACKFILL` 帧只写一半即 `SIGKILL`；
  挂原卷重启后半帧被截断，**本次拟新增的记录要么全在、要么全无**；
  重传同一份清单时，先前已入账的记录仍能识别，不会被重复计。

页面顶部四张指标卡直接展示：

- **本次启动恢复读到的字节数**（`/api/stats` → `recovery.read_bytes`，并附有效帧数、截断尾部字节）；
- **最近一次确认写入数据卷的实际字节数**（每次 POST 响应的 `wal_bytes`，即实际 `os.write` 字节，含帧头/JSON/CRC）；
- 本进程累计写入字节、WAL 文件当前大小；
- 页面下方「WAL 确认写入流水」表逐笔列出序号、操作、目标、实际字节、时间。

## 2. 快速开始（Docker Compose，主路径）

要求：Docker Engine + Docker Compose v2。

```bash
# 一键：构建、启动、跑三个复现故事（含半写强退与多次重启）
./samples/docker_demo.sh

# 或只启动服务，手工打开页面
docker compose up -d --build
# 页面： http://127.0.0.1:8000/
# 健康： http://127.0.0.1:8000/api/health
# 看日志：docker compose logs -f piece-line
# 清理：  docker compose down -v
```

- 数据持久化在命名卷 `piece-line-wal-data`，容器内挂载到 `/data`，WAL 文件为 `/data/wal.log`。
- Compose 已设置 `FAULT_INJECTION=1`，页面底部出现「⑤ 样例故障注入」卡片，
  可调 `POST /api/debug/crash-half-undo` 或 `POST /api/debug/crash-half-backfill`
  （这两个接口都会杀死服务进程，属预期）。
- `restart: "no"` 是刻意的：半写现场要保留到样例脚本执行
  `docker compose restart piece-line` 挂原卷重启；`docker_demo.sh` 已自动编排
  「播种→强退→`restart`→核对→再 `restart`→持久核对」，并为补报故事重跑同样的
  「播种→半写强退→`restart`→重传核对」。

`docker_demo.sh` 也支持 `BASE_URL`、`PYTHON` 环境变量；脚本的客户端只用 Python 标准库，
宿主机有 Python 3 即可运行各阶段断言。

## 3. 无 Docker 的本机运行（等价样例）

```bash
# 脚本会用 uv（若有）或 python3 -m venv 创建 .venv 并安装 Flask，
# 然后真实启动 Flask 子进程、真实写 WAL/fsync、真实 SIGKILL 并以同一数据目录重启。
./samples/run_local.sh

# 或手动：
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
.venv/bin/python samples/reproduce.py local --workdir .sample-run
```

核心语义核对（不依赖 Flask/pytest，系统 Python 也能跑，120 项断言）：

```bash
python3 -I tests/check_core.py
# CORE CHECKS PASSED
```

`samples/reproduce.py` 的分步阶段（供自定义编排）：

```bash
python3 samples/reproduce.py scenario-a          --base-url http://127.0.0.1:8000
python3 samples/reproduce.py scenario-b-seed     --base-url http://127.0.0.1:8000
docker compose restart piece-line
python3 samples/reproduce.py scenario-b-verify   --base-url http://127.0.0.1:8000
docker compose restart piece-line
python3 samples/reproduce.py scenario-b-persist  --base-url http://127.0.0.1:8000

python3 samples/reproduce.py scenario-c          --base-url http://127.0.0.1:8000
python3 samples/reproduce.py scenario-c-seed     --base-url http://127.0.0.1:8000
docker compose restart piece-line
python3 samples/reproduce.py scenario-c-verify   --base-url http://127.0.0.1:8000
```

## 4. HTTP API

所有写接口接受 `application/json`（也接受表单）；响应均为 JSON，中文键别名与英文键并存。

| 方法 | 路径 |  body  | 说明 |
|---|---|---|---|
| GET | `/` | — | 单页界面 |
| GET | `/api/health` | — | 健康、PID、数据目录、WAL 大小、恢复读字节、故障注入开关 |
| GET | `/api/stats` | — | 字节指标、恢复统计、最近写入流水、补报计数 |
| GET | `/api/state` | — | 完整快照（班单/分界/合并/补报/统计） |
| GET | `/api/shifts` | — | 全部班单视图（含前/后班号、直接产量、合并产量） |
| GET | `/api/shifts/<班号>` | — | 单个班单详情；班号为已合并的原单号时自动解析到合并结果 |
| GET | `/api/merges` | — | 全部撤销合并记录 |
| GET | `/api/backfills` | — | 全部离线补报批次（每条只含本次新增行） |
| POST | `/api/open` | `{"shift_no":"S00","note":""}` | 开第一张班单（线体已有班单后请用换班） |
| POST | `/api/report` | `{"qty":12,"ref":"可选备注"}` | 向**当前 active 班**报件；归班在 WAL 临界区内确定 |
| POST | `/api/change`（别名 `/api/change-shift`） | `{"new_shift_no":"S02","note":""}` | 换班，新建唯一班号与分界 `from→to` |
| POST | `/api/undo` | `{"shift_no":"S02"}` | 按**误开的新班号**撤销创建它的分界，幂等 |
| POST | `/api/backfill` | CSV 文件 / CSV 文本 / 行数组，见下 | 离线补报清单，整份一条 WAL 帧原子落盘 |
| POST | `/api/debug/crash-half-undo` | `{"shift_no":"T02"}` | 仅 `FAULT_INJECTION=1`：半写 MERGE 后 SIGKILL |
| POST | `/api/debug/crash-half-backfill` | `{"rows":[...]}` | 仅 `FAULT_INJECTION=1`：半写 BACKFILL 后 SIGKILL |

`POST /api/backfill` 的三种提交方式：

1. `multipart/form-data`，文件字段名 `file`（CSV，UTF-8 / GBK/GB18030 均可）；
2. `Content-Type: text/csv`（或 `text/plain`），请求体即 CSV；
3. JSON：`{"csv": "工位号,...\n..."}` 或 `{"rows":[{"station":"W1","serial":"A1","shift_no":"S02","qty":4,"line":2}, ...]}`。

CSV 首行表头可有可无（中英文列名均可识别，列顺序可调）；每行四列
**工位号、工位内流水号、原班号、件数**。行号即 CSV 物理行号。

补报成功响应关键字段：

```json
{
  "ok": true, "action": "backfill", "idempotent": false,
  "backfill_id": "BF...", "seq": 9, "wal_bytes": 324, "fsync": true,
  "rows_total": 3, "rows_new": 3, "rows_already": 0, "total_qty": 19,
  "shift_totals": {"S02": 10, "S01": 9},
  "rows": [
    {"line": 2, "station": "W1", "serial": "A0001", "shift_no": "S02",
     "qty": 4, "status": "new", "label": "本次新增"},
    {"line": 3, "station": "W1", "serial": "A0002", "shift_no": "S02",
     "qty": 4, "status": "already", "label": "已入账"}
  ],
  "message": "..."
}
```

全部行都已入账时返回 `idempotent: true`、`wal_bytes: 0`（不写 WAL、不重复加数）。
整份退回时返回 400，错误体带 `rows`（每个问题行含 `line` 与 `message`），例如：

```json
{"ok": false, "error": {"code": "BackfillRejected", "status": 400,
 "message": "清单中有无法入账的行，整份未写入",
 "rows": [{"line": 3, "message": "未知班号 NOPE（...）",
           "station": "W2", "serial": "B1", "shift_no": "NOPE", "qty": 6}]}}
```

写响应公共字段：`ok`、`seq`（WAL 序号）、`wal_bytes`（本次实际写入字节；幂等重复撤销/补报为 `0`）、
`fsync`（true/false）。错误响应：`{"ok":false,"error":{"code":"Conflict|NotFound|BackfillRejected|StoreError","message":...}}`
，状态码 400/404/409。

查询响应示例（`GET /api/shifts/S02`，撤销后）关键字段：

```json
{
  "shift_no": "S02", "canonical_shift_no": "S01", "merged_alias": true,
  "status": "已并入 S01", "is_current": false,
  "own_output": 5, "output": 25, "merged_output": 25,
  "prev_shift_no": "S01", "next_shift_no": "S03",
  "merge": {"merge_id":"MG...","boundary_id":"BD...","front_shift_no":"S01",
            "back_shift_no":"S02","front_output":20,"back_output":5,"merged_output":25},
  "merged_members": [{"shift_no":"S01","own_output":20},{"shift_no":"S02","own_output":5}],
  "班号": "S02", "前班号": "S01", "后班号": "S03",
  "本班直接产量": 5, "合并后产量": 25, "状态": "已并入 S01"
}
```

## 5. WAL 与崩溃一致性设计

- **帧格式**（大端）：`magic "PWAL"(4) + body_len u32 + payload(JSON UTF-8) + crc32 u32`，
  `body_len = len(payload)+4`；CRC 覆盖 `magic+len+payload`。
- **确认路径**：业务操作在进程内唯一锁内完成
  `确定归班/目标 → 分配连续 seq → 编码帧 → os.write 循环写全 → os.fsync → 回放内存状态 → 返回字节数`。
  因此「落盘顺序」就是锁内 `os.write` 的顺序；并发报件与换班不会交错出第二份归属，
  每笔 `PIECE` 只携带一个 `shift_no`，只累加进一个班。
- **记录类型**：`OPEN`（首班）、`CHANGE`（换班分界 `id/from/to`）、
  `PIECE`（`shift_no/qty`，不可变事件，产量按事件汇总）、`MERGE`（合并标记，幂等）、
  `BACKFILL`（`id/rows[]`，每条只含本次新增行）。合并**不搬运件数**，合并产量 = 两侧
  PIECE 事件之和，所以重复执行天然不会加数；接口层对同一 `boundary_id` 的重复撤销
  直接返回旧合并、不追加记录。
- **离线补报的原子性**：整份清单在锁内核对完毕后，把**全部新增行**编码进**一条**
  `BACKFILL` 帧，循环 `os.write` 写全 → `os.fsync` → 才 `_apply` 回放内存并返回。
  因而「落盘才确认」；任一问题行则整份退回、不写帧。半写帧在恢复时按现有
  CRC/长度校验整帧丢弃，本次新增要么全在、要么全无。
- **补报身份与幂等**：`(工位号, 工位内流水号) → (班号, 件数)` 索引由 WAL 回放重建；
  已入账身份在提交时直接判定「已入账」，不追加、不加数。同一身份若对应不同班号/件数
  （跨清单或清单内），整份退回并指出行号。该索引与班单、合并一样只源于 WAL，
  重启后行为一致。
- **锁外解析**：CSV 解析和初步格式校验在全局锁外完成；只有最后的身份/班号核对与落盘
  持锁，因此大清单核对期间产线报件与换班不被阻塞（它们按 WAL 顺序排在补报帧前/后）。
- **恢复**：顺序读帧并校验长度上限、magic、短读、CRC、JSON；
  遇到第一个不完整/损坏帧即停止，把文件 `ftruncate` 到最后一个有效帧末尾并 `fsync`，
  然后按序 `apply` 全部有效记录。半笔撤销/补报帧因此被丢弃，而它之前所有已 fsync 的记录都回放。
- **重启语义**：WAL 是唯一事实源；进程重启（含容器 `restart`、SIGKILL 后重启）都从同一
  `/data/wal.log` 恢复。已确认的 MERGE / BACKFILL 是完整帧，重启后必然回放生效；
  半写的 BACKFILL 帧整帧丢弃，本次新增记录不会部分生效。
- **字节统计**：`wal_bytes` 取 `os.write` 返回值累加（实际进入数据卷写入路径的字节，
  通常等于帧长）；`recovery.read_bytes` 取恢复时实际 `os.read` 字节累计；
  另记录 `valid_frames` 与 `tail_truncated_bytes`。

## 6. 目录结构

```
.
├── Dockerfile                 # python:3.11-slim + Flask，/data 卷，内置 healthcheck
├── docker-compose.yml         # 服务 + 命名卷 piece-line-wal-data + FAULT_INJECTION
├── requirements.txt           # Flask==3.0.3
├── .dockerignore
├── app/
│   ├── __init__.py            # create_app 懒加载（核心模块可不依赖 Flask 导入）
│   ├── __main__.py            # python -m app 启动（host/port/ DATA_DIR 环境变量）
│   ├── wal.py                 # 帧编码/CRC、追加+fsync、恢复校验与半写截断、字节计数
│   ├── csv_backfill.py        # 补报 CSV 解析（表头别名/GBK/行号）与问题行归类
│   ├── store.py               # 状态机、归班/换班/幂等撤销/离线补报/并发锁/强退注入
│   ├── web.py                 # Flask 路由与 JSON 错误处理
│   ├── templates/index.html   # 单页
│   └── static/{styles.css,app.js}
├── samples/
│   ├── reproduce.py           # 标准库 HTTP 客户端 + 三故事断言；local 自启/崩溃/重启编排
│   ├── docker_demo.sh         # Compose 全流程样例（已在等价环境跑通）
│   └── run_local.sh           # 无 Docker 时建 venv 跑 reproduce.py local
└── tests/
    └── check_core.py          # 120 项核心语义核对（WAL/半写/幂等/持久/并发/补报）
```

## 7. 交付前实际验证记录（本构建环境）

构建沙箱为 Debian 12、Python 3.11.2，**没有安装 Docker/Containerd 且无 sudo**，
因此无法在此真正 `docker build/up`；Dockerfile 与 compose 已做 YAML 解析与逐行核对，
Compose 编排脚本用一个把 `compose up/restart/down` 映射为真实 Flask 进程+同一数据目录的
`docker` 垫片**原样执行了 `samples/docker_demo.sh`，退出码 0**。以下均为真实执行结果：

1. `python3 -I tests/check_core.py`（系统 Python，无 Flask）：**120 项核对全部 PASS**，
   覆盖帧往返字节数、半 MERGE 截断恢复、重启后两班仍在/合计不少、撤销合并、
   双单号前班号/合并产量、他班照旧、重复撤销 0 写入、二次重启合并持久、
   10 线程×20 报件 + 5 并发换班、参数校验；并新增补报覆盖：补回原班、原班已并入时
   合并产量实时更新、整份重传/部分重叠/清单内重复去重、跨清单与清单内身份冲突及
   未知班号整份退回（指出行号、0 写入）、两份清单并发重叠只计一次、
   半写 BACKFILL 强退后“全无”且重传识别已入账、CSV 表头/无表头/GBK/列数不足行号、
   以及大清单锁外解析期间 30 笔报件 + 2 次换班照常完成。
2. 本机 `samples/reproduce.py local`（Flask 3.0.3，真实进程 + 真实 WAL/fsync + SIGKILL）：
   **29 + 4 + 17 + 5 + 22 + 4 + 11 = 92 项断言全部 PASS，`LOCAL SAMPLE DEMO OK`**；
   故事 C 中 CSV 补报 19 件落盘、重传 0 字节、撤销后合并产量 44→补报后 49、
   问题行 line=3 整份退回、并发 40 行提交 30 新增 + 10 已入账且 S02=80；
   补报半帧强退退出码 `-9`，重启后截断 129 字节、新增 2 行全无，重传 1 已入账 + 2 新增。
3. 真实启动 Flask 后 `curl` 验证：`GET /` 200、`/static/app.js`、`/static/styles.css` 200；
   `/api/backfill` 的文件上传（multipart）、`text/csv` 请求体、JSON `rows` 三种方式均跑通；
   未知班号返回 400 且 `error.rows[0]` 带行号与字段；`/api/backfills` 正确列出补报批次。
   `scenario-a` / `scenario-b-*` / `scenario-c*` 分步 CLI 均可独立运行。
4. Compose 编排脚本已更新为 8 个阶段（含故事 C 的补报与半写强退/重启），
   `bash -n` 通过；因为本沙箱无 Docker，编排用等价进程垫片核对。
5. `bash -n` 两个 shell 脚本通过；`node --check app/static/app.js` 通过；
   所有 Python 文件 `py_compile` 通过；`docker-compose.yml` 经 PyYAML 解析并断言
   端口/卷/环境变量正确。

## 8. 已知限制 / 未完成事项

- **未在本沙箱执行真实 Docker 构建与容器运行**（环境无 Docker 守护进程、无 root/sudo）。
  Compose/Dockerfile 逻辑与 `docker_demo.sh` 编排已用等价进程垫片和本机 Flask 全流程验证；
  在有 Docker 的机器上首次 `docker compose up --build` 会从 PyPI 安装 `Flask==3.0.3`
  （构建网络需可访问 PyPI 或配置镜像源）。
- 应用使用 Flask 内置多线程开发服务器（单进程 + 进程内锁），满足本任务的单线、样例与
  中小并发场景；若要多副本/多进程水平扩展，需要把 WAL 换成共享存储或加文件锁/外部队列，
  当前架构假设「一个服务进程挂载一个数据卷」，这与 Docker Compose 单服务+命名卷一致。
- 故障注入接口仅在 `FAULT_INJECTION=1` 时注册可用；生产部署不要开启该变量。
- 未做用户认证/权限与多产线隔离；需求只涉及单线（补报清单中的“工位”只是行标识，
  不引入多线隔离）。补报身份索引随 WAL 增长，单份清单上限 5000 行、单帧上限 1 MiB；
  超大历史量需要拆分成多份清单或归档旧 WAL。
- 时间戳为 UTC ISO-8601，页面按浏览器本地时区显示；班号为字符串、唯一、最长 40 字符；
  补报的工位号最长 40、流水号最长 80 个字符。
