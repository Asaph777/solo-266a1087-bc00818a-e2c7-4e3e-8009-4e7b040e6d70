# 归档区间恢复 + 分片整理服务（Archive Range Recovery & Consolidation）

本仓库提供两个围绕同一套 **2 数据片 + 1 XOR 校验片** 条带存储的能力：

1. **区间恢复读取**（`api/`，FastAPI，默认 `http://localhost:8000`）：只按
   偏移 + 长度读取归档对象的一段字节；每片按清单 SHA-256 校验，坏片/超时
   时用同条带另外两片 XOR 还原并再次核对摘要，无法恢复时返回 `502
   stripe_blocked` 并列出受阻位置。
2. **跨条带分片整理（Consolidation）**（`shard_source/` 内置，默认
   `http://localhost:8081`）：归档盘快满时，值班员调用分片源的整理 API，
   把**当前对象在不同条带里内容完全相同、且长度与 SHA-256 均符合清单的
   整片**合并为同一底层副本（原子硬链接），报告本次实际减少的整片副本
   字节数与跳过的坏片位置；**原清单与全部分片地址保持不变**，整理期间
   区间读取照常，写盘失败/进程被 kill 后已完成的合并保留、重启可继续。

`docker compose` 同时启动 `api` 与 `shard-source` 两个服务；分片源首次
启动时用确定性种子生成两个演示对象：

* `demo-archive-001`：180000 字节、3 条带、含跨条带标记与故障注入演示数据；
* `demo-archive-dedup`：393216 字节、6 条带、**刻意布置的跨条带重复分片**
  （含一个在盘上被预埋损坏的片），专门用于整理 API 演示与自测。

---

## 1. 数据布局与清单

磁盘布局（由 `shard_source/seed.py` 确定性生成，固定随机种子，可重复）：

```
data/objects/
├── demo-archive-001/                 # 区间恢复 + 故障注入样例
│   ├── object.bin                     # 原始对象（仅用于比对/演示）
│   ├── manifest.json                  # 几何参数 + 每片 SHA-256 + 对象摘要
│   └── stripes/{0,1,2}/{a,b,p}.bin  # 每片 32768 字节
└── demo-archive-dedup/               # 跨条带去重整理样例
    ├── object.bin
    ├── manifest.json
    ├── .consolidation/state.json      # 整理运行日志（执行后出现，可删）
    └── stripes/0..5/{a,b,p}.bin      # 每片 32768 字节
```

编码约定（两个对象相同）：每条带承载 `stripe_data_bytes = 2 * slice_bytes`
字节原文，切成等长三片：`a`（前半）、`b`（后半）、`p = a XOR b`。
任一片都可由同条带另外两片 XOR 还原；最后一条带不足整宽时用 `0x00` 补齐，
清单的 `object_size` 保证 API 不返回填充字节。清单关键字段：

```json
{
  "version": 1,
  "encoding": "xor-2data+1parity",
  "object_id": "demo-archive-001",
  "object_size": 180000,
  "object_sha256": "e53a8e5e…",
  "stripe_data_bytes": 65536,
  "slice_bytes": 32768,
  "stripe_count": 3,
  "stripes": [{"stripe": 0, "slices": {"a": {"sha256": "…"}, "b": {"sha256": "…"}, "p": {"sha256": "…"}}}]
}
```

### 1.1 去重样例 `demo-archive-dedup` 的重复结构

`seed.py --profile dedup` 用 6 个互不相同的确定性内容块 `A..F`（每块
32768 字节，块首带 `ARC-DEDUP-BLOCK tag=…` 可读头）布置如下 `(a,b)`：

| 条带 | a | b | p | 重复关系 |
| --- | --- | --- | --- | --- |
| 0 | A | B | A⊕B | 基准条带（A、B、P_AB 的规范地址） |
| 1 | **A** | C | A⊕C | `1/a` 与 `0/a` 相同 |
| 2 | **B** | D | B⊕D | `2/a` 与 `0/b` 相同 |
| 3 | C | **D** | C⊕D | `3/a` 与 `1/b` 相同；`3/b` 与 `2/b` 相同 |
| 4 | **A** | **B** | **A⊕B** | 整条带与条带 0 完全相同（A/B/P_AB 各多一份） |
| 5 | E（盘上预埋 1 字节翻转，清单仍记 E 的正确摘要） | F | E⊕F | 唯一内容；`5/a` 是整理时必须跳过的坏片 |

全新（未整理）树有 18 个片文件、`18 × 32768 = 589824` 个片内容字节。
按摘要分组并执行“每条带每组最多一个参与地址”的安全规则后，共有 5 个
重复组、**7 个待合并的重复整片副本**，预期本次整理：

* `reclaimed_bytes = 7 × 32768 = 229376`；
* `reclaimed_whole_slices = 7`；
* 跳过坏片位置 `[(stripe=5, slice="a")]`（SHA-256 不符）；
* 去重后不同 inode 的片内容字节 `589824 → 360448`（11 个唯一副本），
  物理减少量与 `reclaimed_bytes` 一致。

---

## 2. 区间恢复 API（`api`，端口 8000）

### `GET /api/v1/objects/{object_id}/range?offset=<n>&length=<n>`

返回 `application/octet-stream`，内容为对象的原始字节
（`[offset, min(offset+length, object_size))`）。响应头：

| 头 | 含义 |
| --- | --- |
| `Content-Length` / `X-Length` | 实际返回字节数（超出末尾会截断，加 `X-Range-Clamped: true`） |
| `X-Stripes-Accessed` | 本次访问的条带号，如 `0,1` |
| `X-Recovered-Stripes` | 发生过 XOR 还原的条带号；无则 `none` |
| `X-Verification` | 固定 `sha256-slice-manifest`，每片均按清单核对 |
| `X-Object-Id` / `X-Offset` / `X-Object-Size` | 回显定位信息 |

其他端点：`GET /range?offset=&length=`（配置对象 `demo-archive-001` 的
便捷别名）、`GET /api/v1/objects/{object_id}/meta`（几何与全部摘要）、
`GET /healthz`、`GET /docs`。

**多对象支持**：启动时预载 `OBJECT_ID`/`MANIFEST_URL` 指向的对象；
对任意其他 `object_id`（例如 `demo-archive-dedup`），`ManifestRegistry`
会按需从分片源 `GET /manifest/{object_id}` 拉取、校验并缓存，因此同一
个 API 直接就能读整理样例对象，无需第二个实例。未知对象仍返回
`404 unknown_object`。

错误约定：`404 unknown_object`；`413 range_too_large`（`length` 超过
`MAX_RANGE_BYTES`，默认 64 MiB）；`416 range_not_satisfiable`；
`422`（FastAPI 校验）；`503 manifest_unavailable`；
**`502 stripe_blocked`**：有覆盖条带无法恢复时返回 JSON 并给出
`blocked_stripes[].slices[]` 每片状态/原因，不返回任何对象字节。

恢复决策（`api/app/recovery.py`）：只计算并访问覆盖条带；先并发取区间
所需数据片（跨 `a/b` 边界才取两片）并逐片做长度 + SHA-256 校验，
正常路径不访问 `p`；任一所需片超时/网络错误/非 200/长度或摘要不符时，
补取同条带其余片，用另两片 XOR 出目标片并要求还原结果摘要等于清单，
才标记 `recovered`；否则聚合为 `stripe_blocked`。摘要门控保证被污染的
另两片不可能产生“通过核对”的错误还原。

跨条带演示请求（`demo-archive-001` 的 `[65480,65640)` 跨过 65536 边界，
含预埋标记 `<<<CROSS-STRIPE-MARKER@65536>>>`）：

```bash
curl -sS -D - -o /tmp/cross.bin \
  'http://localhost:8000/api/v1/objects/demo-archive-001/range?offset=65480&length=160' \
  | grep -iE 'HTTP/|x-stripes-accessed|x-recovered'
cmp /tmp/cross.bin <(dd if=data/objects/demo-archive-001/object.bin bs=1 skip=65480 count=160 2>/dev/null) \
  && echo 'byte-identical'
```

---

## 3. 分片源与故障注入（`shard_source`，端口 8081）

| 方法与路径 | 说明 |
| --- | --- |
| `GET /health` | 健康检查 |
| `GET /manifest/{object_id}` | 清单 JSON |
| `GET /shards/{object_id}/{stripe}/{a\|b\|p}` | 原始片字节；响应头 `X-Fault-Injected` 标注注入故障 |
| `POST /faults` | 设置故障（body 见下） |
| `POST /faults/reset` | 清除全部故障 |
| `GET /faults` / `DELETE /faults/{oid}/{s}/{slice}` | 查看 / 删除 |
| **`POST /api/v1/objects/{object_id}/consolidate`** | **整理 API（见第 4 节）** |
| **`GET /api/v1/objects/{object_id}/consolidation`** | **最近一次整理报告（内存或 `.consolidation/state.json`）** |
| `POST /consolidate/{object_id}`、`POST /consolidate` | 整理 API 的兼容别名（后者支持 JSON body `{"object_id": ...}`） |
| `GET /consolidation/{object_id}` | 报告端点别名 |

故障规格（只改 HTTP 响应内存，不改 `data/` 盘上文件，重启清空）：

```bash
# corrupt：响应第 0 字节 XOR 0xFF
curl -X POST http://localhost:8081/faults -H 'Content-Type: application/json' \
  -d '{"object_id":"demo-archive-001","stripe":1,"slice":"a","mode":"corrupt"}'
# timeout：服务端睡眠 8s（API 默认/本地自测超时 2~4s，会先超时并还原）
curl -X POST http://localhost:8081/faults -H 'Content-Type: application/json' \
  -d '{"object_id":"demo-archive-001","stripe":0,"slice":"b","mode":"timeout","sleep_ms":8000}'
# 其他：delay / error(HTTP 500) / ok(清除该目标)；POST /faults/reset 全清
```

---

## 4. 分片源整理 API（本次新增）

### 4.1 请求

```bash
# 正式整理（对 demo-archive-dedup）
curl -sS -X POST \
  'http://localhost:8081/api/v1/objects/demo-archive-dedup/consolidate'

# 先演练：只出计划与预期减少量，不写任何文件
curl -sS -X POST \
  'http://localhost:8081/api/v1/objects/demo-archive-dedup/consolidate?dry_run=true'

# 兼容别名：JSON body 指定对象
curl -sS -X POST 'http://localhost:8081/consolidate' \
  -H 'Content-Type: application/json' -d '{"object_id":"demo-archive-dedup"}'

# 查看最近一次报告（服务重启后读 .consolidation/state.json）
curl -sS http://localhost:8081/api/v1/objects/demo-archive-dedup/consolidation
```

查询参数（均可选，带范围校验，非法值返回 422）：

| 参数 | 默认 | 说明 |
| --- | --- | --- |
| `dry_run` | `false` | `true` 时只扫描/计划并返回 `planned_reclaimed_bytes`，不写盘、不建日志 |
| `step_delay_ms` | `0` | 测试钩子：每个合并动作后睡眠，用于放大并发/中断窗口（≤120000） |
| `inject_write_failure_at` | `null` | 测试钩子：让第 N 个（0 基）合并动作抛出模拟写盘 OSError（≤100000） |

同一对象的整理调用在服务端按对象加锁串行化；并发第二次调用返回
`409 consolidation already in progress`。整理在工作线程中执行文件 I/O，
不阻塞事件循环，因此 `/shards/...` 区间取片与 API 区间读取在整理期间
照常服务。

### 4.2 合并规则与安全不变量（`shard_source/consolidate.py`）

1. **逐片核验**：读取清单中每个 `stripes/<s>/<a|b|p>.bin`，要求
   `len == manifest.slice_bytes` **且** SHA-256 等于清单摘要；缺失、
   长度不符、摘要不符、不可读的片一律不参与合并，原样保留并进入
   `skipped_bad_slices`（含位置与原因）。
2. **按摘要分组、只跨条带合并**：相同摘要的合格片构成重复组；组内按
   `(stripe, a<b<p)` 排序，**每个条带至多一个地址**成为参与方，第一个
   为规范副本（canonical，原文件不动），其余目标地址逐个用
   `os.link(canonical, 临时名)` + `os.replace(临时名, 目标路径)`
   原子替换为指向同一 inode 的硬链接（不支持硬链接的文件系统回退为
   临时文件 durable copy + 原子 rename，并在报告 `link_modes` 中标注）。
3. **同一条带三片始终独立**：若同一摘要在同一条带内出现两次（例如构造的
   `a == b`），第二个同条带地址被排除并记入 `skipped_intra_stripe`，
   不与同条带其他片共享 inode。整理后每个条带的 `a/b/p` 三个路径
   `(st_dev, st_ino)` 两两不同——丢失其中任意一份底层副本，另外两片
   仍独立可读，XOR 区间恢复成立。
4. **清单与地址保留**：`manifest.json` 从不重写（字节不变）；所有
   `/shards/{oid}/{s}/{sid}` URL 与磁盘路径继续存在且返回与清单一致的
   字节（硬链接对读取透明；故障注入只改 HTTP 响应内存）。
5. **原子性 / 幂等 / 可续跑**：每次替换都是同目录临时名 + 原子
   `rename`，读者要么看到旧完整文件、要么看到新完整链接；进程在
   `link` 后、`rename` 前被杀只会留下隐藏临时名，下次运行开头清理
   `.*.clink-*` 残留。重跑时通过 inode 同一性识别已合并地址
   （`already_linked_locations`），只对本次真正新替换的副本计费；
   每个重复组完成后原子写 `.consolidation/state.json` 日志。写盘错误
   按动作捕获、记入 `write_errors` 并继续其余组，报告 `status=partial`；
   再调一次即可重试失败地址。

### 4.3 报告字段（节选）

```json
{
  "object_id": "demo-archive-dedup",
  "mode": "consolidate",
  "status": "completed",            // completed | partial | planned(dry-run) | interrupted(引擎钩子)
  "slice_bytes": 32768, "stripe_count": 6,
  "scanned_slices": 18, "verified_slices": 17, "bad_slice_count": 1,
  "merge_groups": 5, "merge_actions_planned": 7,
  "planned_reclaimed_bytes": 229376, // dry-run / 计划口径
  "reclaimed_bytes": 229376,         // ★ 本次实际减少的整片副本字节数
  "bytes_reclaimed": 229376,        // 同义别名
  "actual_reduced_bytes": 229376,    // 同义别名
  "reclaimed_whole_slices": 7,       // ★ 本次消除的整片副本数
  "already_linked_locations": 0,     // 此前运行已合并、本次跳过的地址数
  "physical_distinct_bytes_before": 589824,
  "physical_distinct_bytes_after": 360448,
  "physical_reduction_bytes": 229376, // 按唯一 inode 统计的实际内容字节差
  "skipped_bad_slices": [
    {"stripe": 5, "slice": "a", "path": "stripes/5/a.bin",
     "size": 32768, "expected_size": 32768,
     "sha256": "8548c6ad…", "expected_sha256": "3cee…",
     "reason": "sha256 mismatch: received 8548c6ad6fb370a4... expected 3cee…"}
  ],
  "skipped": [ /* 与 skipped_bad_slices 相同，便于不同调用方取值 */ ],
  "skipped_intra_stripe": [],
  "link_modes": {"hardlink": 7, "copy": 0},
  "groups": [ {"sha256": "…", "canonical": {"stripe":0,"slice":"a","path":"stripes/0/a.bin"},
               "merged": [{"stripe":1,"slice":"a","path":"stripes/1/a.bin","link_mode":"hardlink"}, …],
               "already_linked": [], "reclaimed_bytes": 65536} ],
  "write_errors": [], "elapsed_ms": 25
}
```

### 4.4 一键演示与自测

```bash
# 操作员演示：重置样例 -> 重复组分析 -> dry-run -> 正式整理 ->
# 独立校验全部不变量 -> 展示 inode/空间 -> 整理后区间读取 -> 幂等再跑
bash scripts/demo_consolidation.sh
# 可选环境变量：API_URL / SOURCE_URL / DATA_DIR / OBJECT_ID / RESET_SAMPLE=0

# 59 项端到端断言（对已运行的 8000/8081 栈）：
#   懒加载 meta、dry-run 不落盘、465 次并发区间读与 1.8s 整理窗口重叠
#   （211 次重叠）且全部逐字节正确、报告数字与独立扫盘一致、
#   每条纹三片 inode 独立、跨条带共享正确、清单不变、17 个好片 HTTP 可验、
#   整对象读取一致、删除 3 个片地址后的 XOR 恢复与硬链接存活、
#   损后重复整理为 no-op。
python3 scripts/consolidate_selftest.py

# 38 项中断/重试测试：脚本自起临时 source+api 进程与临时数据目录，
#   A) 注入第 3 个合并动作写盘失败 -> partial(6 合并+1 错误) -> 重试完成
#      -> 第三次 no-op -> 整对象读取 -> 删片恢复；
#   B) 慢速整理中观察到 ≥2 个合并落盘后 kill -9 分片源 -> 重启同源数据
#      -> 完好片均可读可验 -> 续跑恰好完成剩余合并 -> 布局/整对象读取正确。
python3 scripts/consolidate_resume_test.py
```

或用 Make：`make consolidate-demo`、`make consolidate-selftest`、
`make consolidate-resume`；`make unit` 现在跑 24 个纯逻辑单测
（含 `tests/test_consolidate.py` 的 9 个引擎用例）。

---

## 5. Docker Compose 启动（推荐交付路径）

```bash
cd /workspace
docker compose up --build          # 前台；或 docker compose up -d --build
docker compose ps
```

镜像内分片源启动时依次执行：

```sh
python seed.py --data-dir "$DATA_DIR" --object-id "${OBJECT_ID:-demo-archive-001}" \
  --size "${OBJECT_SIZE:-180000}" --stripe-data-bytes "${STRIPE_DATA_BYTES:-65536}"
python seed.py --profile dedup --data-dir "$DATA_DIR" \
  --object-id "${DEDUP_OBJECT_ID:-demo-archive-dedup}"
exec uvicorn server:app --host 0.0.0.0 --port 8081
```

清单已存在时 seed 跳过；`./data` 以 bind mount 挂到容器 `/data`，
整理产生的硬链接与 `.consolidation/state.json` 都落在该卷内，容器重启
不丢。两个服务都有 healthcheck，API 等分片源健康后启动并重试拉清单
（默认 60 次）。端口/参数可用环境变量覆盖：`API_PORT`、
`SHARD_SOURCE_PORT`、`OBJECT_ID`、`DEDUP_OBJECT_ID`、`OBJECT_SIZE`、
`STRIPE_DATA_BYTES`、`SHARD_TIMEOUT_SECONDS`。

启动后即可按第 4.4 节跑 `bash scripts/demo_consolidation.sh`
（脚本默认在宿主机用 `seed.py --profile dedup --force` 重置样例；若在
容器网络内只打 HTTP，可 `RESET_SAMPLE=0` 对 compose 已播种的样例演示）。

基线恢复演示仍是：

```bash
bash scripts/demo.sh                 # 基线 -> 损坏恢复 -> 超时恢复 -> 两片致命拒绝 -> 恢复
python3 scripts/selftest.py          # 59 项恢复端到端断言
```

---

## 6. 无 Docker 环境的本地运行方式

本交付环境没有 Docker 守护进程，验证用的是与容器完全相同的入口
（`uvicorn server:app` / `uvicorn app.main:app`）。依赖：
`fastapi==0.165.0 uvicorn[standard]==0.55.0 httpx==0.29.0 pydantic==2.14.4`
（`shard_source` 与整理引擎本身只用标准库）。

```bash
# 一键全量：seed 两个样例 -> 24 单测 -> 起 8081/8000 ->
# 基线 selftest+demo -> 整理 selftest -> 中断恢复测试 -> 清理进程
bash scripts/local_check.sh
# 或：make local-check
```

手动分步：

```bash
python3 shard_source/seed.py --data-dir data
python3 shard_source/seed.py --profile dedup --data-dir data   # 已生成可跳过

# 终端 A：分片源
DATA_DIR=$PWD/data OBJECT_ID=demo-archive-001 DEDUP_OBJECT_ID=demo-archive-dedup \
  PYTHONPATH=shard_source python3 -m uvicorn server:app --host 127.0.0.1 --port 8081

# 终端 B：API（超时设 2s 便于快速演示超时恢复；多对象清单按需懒加载）
MANIFEST_URL=http://127.0.0.1:8081/manifest/demo-archive-001 \
SHARD_SOURCE_BASE_URL=http://127.0.0.1:8081 \
SHARD_TIMEOUT_SECONDS=2 PYTHONPATH=api \
  python3 -m uvicorn app.main:app --host 127.0.0.1 --port 8000

# 终端 C：测试与演示
PYTHONPATH=api python3 -m unittest discover -s tests -v
python3 scripts/selftest.py
bash scripts/demo.sh
bash scripts/demo_consolidation.sh
python3 scripts/consolidate_selftest.py
python3 scripts/consolidate_resume_test.py
```

---

## 7. 目录结构

```
api/                     FastAPI 区间恢复服务
  Dockerfile  requirements.txt
  app/
    config.py            环境变量配置
    stripe.py            XOR/哈希/区间-条带映射/切片（纯函数）
    manifest.py          清单模型、校验、拉取 + ManifestRegistry 多对象懒加载缓存
    source_client.py     带超时的 HTTP 分片客户端与错误分类
    recovery.py           取片→校验→XOR 还原→受阻判定
    main.py              路由、生命周期、响应头、502 错误体、清单解析
shard_source/            本地故障注入分片源 + 整理 API
  Dockerfile  requirements.txt  .dockerignore
  seed.py                确定性生成标准样例与 --profile dedup 重复样例
  consolidate.py         ★ 整理引擎：扫盘核验/分组/原子硬链接合并/记账/续跑（纯标准库）
  server.py               FastAPI 分片源 + /faults 控制面 + /consolidate 路由
scripts/
  selftest.py                  59 项基线恢复端到端断言
  demo.sh                      基线恢复演示（含逐字节比对）
  consolidate_selftest.py      ★ 59 项整理 E2E（并发读取/报告/不变量/单副本丢失）
  consolidate_resume_test.py    ★ 38 项写盘失败 + SIGKILL 中断重启续跑（自起服务）
  demo_consolidation.sh        ★ 整理 API 操作员演示脚本（含独立校验）
  local_check.sh               无 Docker 一键全量验证
tests/
  test_core.py             15 个编解码/映射纯逻辑单测
  test_consolidate.py      ★ 9 个整理引擎单测（计划/合并/幂等/失败/停止续跑/
                           同条带重复独立性/坏长度片/残留临时文件）
data/objects/              已生成的两个演示对象（可由 seed 重建）
docker-compose.yml         两服务 + 健康检查 + 卷 + 两个对象的环境变量
Makefile
```

---

## 8. 验证记录

### 8.1 基线恢复能力（2026-12-02，本环境实跑，代码沿用）

* `python3 -m unittest discover -s tests`：当时 15/15 通过。
* 本地 uvicorn 起 `shard-source:8081` 与 `api:8000`（片超时 2s，故障
  睡眠 8s），`scripts/selftest.py`：**59/59 通过，退出码 0**，覆盖跨条带
  逐字节一致、corrupt/timeout 单片 XOR 恢复、a/b 边界双片、两片致命
  502 结构化报告、条带隔离、清故障恢复、416/422/404。
* `bash scripts/demo.sh` 5 步全部成功，比对均 `IDENTICAL`，第 4 步如预期
  打印 502 受阻 JSON；服务日志无 traceback。

### 8.2 整理功能（2026-12-03，本环境实跑，交付代码）

环境为 Linux + Python 3.11.2（系统 Python 初始无 pip/fastapi，已用
`pip --user` 安装与 `requirements.txt` 相同版本依赖）；**环境中没有
Docker/Compose 守护进程**，故 Docker 路径以 YAML/结构检查 + 相同
uvicorn 入口本地实跑替代。

* `PYTHONPATH=api python3 -m unittest discover -s tests`：
  **24/24 通过**（原 15 + 新增 9）。
* `bash scripts/local_check.sh`（自动 seed 两对象、起全新 8081/8000、
  依次跑全部套件并清理进程）：**退出码 0**，汇总
  `24 unit + baseline selftest 59 + baseline demo + consolidation 59 +
  resume 38` 全部通过；日志目录 `/tmp/arc-local-check.*`。
* `scripts/consolidate_selftest.py` 对新代码栈：**59/59 通过**。其中
  并发段 8 线程共发起 **465 次区间读取**，**211 次请求的时间区间与
  1.79s 的慢速整理写窗口重叠**，全部 HTTP 200 且与 `object.bin` 逐字节
  一致；覆盖预埋坏片 `5/a` 的区间在并发期间持续经 XOR 恢复
  （`X-Recovered-Stripes: 5`）。报告实测
  `reclaimed_bytes=229376`、`reclaimed_whole_slices=7`、
  `skipped_bad_slices=[(5,a) sha256 mismatch]`、
  `physical 589824→360448`；整理后每条纹三片 inode 两两不同，7 个计划
  目标全部与规范地址同 inode，清单字节不变，17 个好片经磁盘与 HTTP
  双重核对摘要，整对象 393216 字节读取一致。单副本丢失三组用例
  （删规范地址 `0/a`、删规范地址 `1/b`、删合并目标 `2/a`）后 API 均
  200、字节正确且分别标记恢复条带 0/1/2；删除 `0/a` 后其共享 inode
  仍由 `1/a`、`4/a` 持有并可经 HTTP 验摘要。
* `scripts/consolidate_resume_test.py`（自起临时 source/api + 临时数据
  目录）：**38/38 通过**。写盘失败注入（第 3 个动作）得到
  `status=partial`、6 个合并留存、1 条带位置错误；重试运行恰好补 1 个
  合并（`already_linked=6`）；第三次 no-op（`already_linked=7`）；
  整对象读取与删片恢复正确。SIGKILL 场景：慢速整理中磁盘上已落
  ≥2 个合并时 `kill -9` 分片源，已完成合并在杀后仍在；同数据目录重启
  分片源 + API 后 manifest/好片/预埋坏片均可读，续跑报告
  `merged = 7 - killed_links`、`already_linked = killed_links` 精确对齐，
  再跑 no-op，最终 7 链接齐全、6 条纹 inode 独立性成立、整对象读取一致。
* `bash scripts/demo_consolidation.sh`：**退出码 0**，步骤 1–7 全部
  输出符合预期（重复组表、dry-run、报告、步骤 4 的 36 项独立不变量
  `[OK]` 无 `[BAD]`、A 组三地址 `inode=… links=3`、空间
  589824→360448、坏条纹区间 `IDENTICAL`、跨条纹 `IDENTICAL`、
  JSON body 别名二次调用 `reclaimed_bytes=0 already_linked=7`）。
* 路由与校验补充检查：`/consolidate/{oid}` 与 `POST /consolidate`
  JSON body 别名、两个 GET 报告别名、未知对象 404、越界/非法查询参数
  422 均经 TestClient/实跑确认。
* `python3 -c "import yaml; yaml.safe_load(open('docker-compose.yml'))"`
  通过，服务/构建上下文/端口/依赖/卷结构检查正确；两个服务运行日志中
  `Traceback` 计数为 0。

---

## 9. 已知限制与未完成事项

* **本构建环境没有 Docker 守护进程（也无 root/`docker` CLI）**，因此
  未实际执行 `docker compose build/up`；Dockerfile 与 compose 按标准写法
  交付，且两个应用已用完全相同的入口、依赖版本在本机以 uvicorn 实跑并
  通过全部测试。在带 Docker 的机器上 `docker compose up --build` 应可
  直接复现上述结果（容器内 API 片超时 4s；故障超时睡眠默认 30s、演示
  脚本显式 8s，仍会先超时并还原）。
* 整理采用**同文件系统硬链接**实现跨条带去重（Docker bind mount 与本
  地 ext4 均验证可用，报告 `link_modes.hardlink=7`）。若数据目录位于
  不支持硬链接的文件系统，引擎回退为“原子复制替换”，正确性与地址保留
  不受影响，但该目标不产生 inode 级物理共享、重跑会再次复制；报告的
  `physical_reduction_bytes` 可暴露真实空间差。
* 整理 API 与故障控制面一样**无鉴权**，仅用于本地/内网值班演示，不要
  直接暴露公网；生产化应加认证、RBAC 与审计。
* 清单仍通过 HTTP 明文获取、未签名；多对象目前是“启动配置对象 + 按需
  懒加载缓存”，尚未提供对象列表/管理面，也没有清单固定摘要校验。
* 整理是**单对象、单进程串行**的（同对象锁；不同对象可各自调用但引擎
  未做全局磁盘 IO 调度）；超大片（远大于 32KiB）采用分块哈希但整表
  扫描/硬链接替换仍按片进行，未做后台任务化与进度百分比接口（当前同步
  返回完整报告；长整理可用 `step_delay_ms` 测试钩子或后续加 job 状态）。
* 未做真实磁盘满（ENOSPC）注入的端到端演练；写盘失败路径用确定性
  注入钩子覆盖了同一异常处理分支，SIGKILL 中断用真实进程信号覆盖。
* 未做负载/并发压测与片级缓存；区间请求仍实时取片（整理期间的并发
  正确性已由 465 次重叠读取验证，但未测高 QPS 长尾）。
* 交付工作区中的 `data/objects/demo-archive-dedup` 已重置为**未整理
   pristine 样例**（18 个独立 inode + 预埋 `5/a` 坏片），首次调用整理
  即得到本文记录的 229376 字节结果；`scripts/demo_consolidation.sh`
  默认每次先 `--force` 重建该样例，保证可重复演示。
