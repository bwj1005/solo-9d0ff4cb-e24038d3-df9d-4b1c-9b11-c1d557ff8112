# 价目表恢复台（price-recovery）

Flask + SQLite 的小型恢复页：内置样例商品与调价批次，可以批量给商品设价或增减价格，选中一个已提交的调价批次即可撤销。金额一律按**整数分**计。

## 启动

```bash
docker compose up --build -d
open http://127.0.0.1:8000     # 或直接 curl
docker compose logs -f        # 查看访问日志
```

样例库落在一个命名卷 `prices-data` 上（SQLite WAL）。想看「恢复前 → 恢复后」对比、或回到最初的样例状态：

```bash
docker compose down -v && docker compose up --build -d   # 重建样例库
```

本机没有 Docker 时也可以直接用 Python 起（依赖仅 Flask/gunicorn）：

```bash
python3 -m venv .venv && .venv/bin/pip install flask gunicorn
DATABASE=./data/prices.db .venv/bin/gunicorn -w 2 --threads 4 -b 0.0.0.0:8000 app:app
```

## 样例数据

| SKU | 商品 | 基础价 | 现价 |
| --- | --- | --- | --- |
| CUP-001 | 轻氧保温杯 | ¥32.00 | ¥27.00 |
| EAR-002 | 降噪蓝牙耳机 | ¥89.00 | ¥92.00 |
| SPK-003 | 便携蓝牙音箱 | ¥56.00 | ¥169.00 |
| KEY-004 | 机械键盘 87 键 | ¥129.00 | ¥129.00 |
| LMP-005 | 护眼台灯 | ¥45.00 | ¥35.00 |

预置 3 个已提交批次：

1. `#1 误提交 · 台灯点错小数位`：音箱设为 ¥199.00，台灯 +¥50.00（这是要撤销的误提交）
2. `#2 后补录入 · 促销回调`：音箱 −¥30.00，台灯 −¥60.00
3. `#3 后补录入 · 周末活动`：保温杯 −¥5.00，耳机 +¥3.00

- **撤销 #2 → 成功**：跳过 #2 后重放 #1、#3，音箱 ¥199.00、台灯 ¥95.00（恢复后结果页同时列出恢复前/后价格）。
- **撤销 #1 → 整批退回**：跳过 #1 后 #2 的台灯 −¥60.00 落在基础价 ¥45.00 上得到 −¥15.00，整次恢复回滚，现价、流水原样。
- 批次 **#1 #2 #3** 的顺序是刻意安排的：只要先撤销 #2（消费掉样例库唯一一次成功额度）再撤销其它批次就会被拒绝；先撤销 #1 的整批退回**不消耗**成功额度，所以同一库上可以依次演示两种结果。

## 语义与实现

### 金额

- 所有金额字段（基础价、调价值、现价）都是 SQLite `INTEGER` 的**分**；页面展示用 `divmod` 输出 `¥x.xx`，不经过浮点。
- API 只接受 JSON 整数或整数字符串（`"1234"`）；`12.5`、`true`、`-100`（作为「设为」/「增减」输入）都会被 400 拒绝。

### 批量调价

页面表单/`POST /api/batches` 两处入口共用 `db.create_batch`：

- 三种指令：`set`（设为指定价）、`increase`（现价 +N）、`decrease`（现价 −N），或 `items` 逐商品指令。
- 提交前在同一个写事务中重放全部已提交批次，**先校验整批结果**：任一商品为负则整批 400 拒绝，不写任何流水。
- 批次写入后 `batches.status = 'committed'`；流水表 `adjustments` 只增不删。

### 撤销 / 恢复计算

撤销不是删除，而是**跳过选中批次、重放其余已提交批次**的重算：

1. **预演阶段（只读）**：按当前流水排掉选中批次算一遍，提前给出结果。
2. **生效阶段（`BEGIN IMMEDIATE` 写事务）**：在事务内重新取快照——
   - 冻结 `snapshot_batch_id = MAX(batches.id)`，重放 `id <= snapshot` 且排除选中批次的全部批次；
   - 因此**恢复计算期间提交的调价**（只要在生效事务前提交成功）都会被纳入重算，其余调价严格照原指令执行；
   - 若任一商品为负：整次恢复回滚，不写 `undo_results`、不把批次置为 `revoked`，现价与流水照旧（审计表 `undo_attempts` 另记一条 `rolled_back`）；
   - 校验通过才把批次 `revoked` 并写入 `undo_results`。
3. 并发：提交与撤销都用 SQLite 写锁串行化；撤销的预演与生效之间允许并发提交，生效事务一定能看到它们。

### 样例库只允许成功撤销一批

- `undo_results` 表上建了 `UNIQUE INDEX undo_results_single ON undo_results((1))`，加上主键 `batch_id`，数据库层面最多一行成功结果。
- 成功撤销一批后：
  - **同批重交**：命中 `undo_results` 缓存，返回首次成功结果的完整快照（`status: "cached"`，不写任何价格/流水）；
  - **撤销其它批次**：409 拒绝（`status: "rejected"`，审计表记一笔）。

## 演练台：正式库的可写副本

正式纠错前，值班员可以在**演练台**（主页右上角「进入演练台」，路由 `/drill`）用当前正式价目库试一遍补录和撤销，所有演练写入只落在副本里，绝不触碰正式库。

### 副本如何构建

- 点「创建/刷新演练副本」会从正式 SQLite 库用**在线 backup API** 整库复制一份可写副本（`drill/drill-<代>.db`）。
- 复制在源库的一个读事务快照内完成：**复制开始前已提交的商品、调价流水、撤销回执（`undo_results`）与审计记录来自同一已提交状态**；WAL 下读标记不阻塞正式库，**复制期间正式库照常读写**，复制窗口内新提交的正式调价不会串入本次副本（下次刷新才带入）。
- 复制先写**临时文件**，通过 `integrity_check`、外键校验、行数/指纹比对后才 `os.replace` 原子改名并切换 `current.json` 指针——**新副本建好才接替旧副本；复制或校验失败只删临时文件，旧副本仍可读可写**。
- 每次成功刷新 `generation` 加一；旧副本若无在途写入立即回收，若仍被在途请求钉住则等其收尾后回收。

### 换版与在途写入的安全边界

- 演练页每个表单都带隐藏域 `epoch`（= 当前代际）。**换库后，旧页面携带旧 epoch 的演练写入一律 409 退回**（HTML 渲染提示、JSON 返回 `details.code = stale_epoch`），不会产生任何写入。
- 演练写入在受理时通过 `pin_for_write(epoch)` **钉住具体副本文件路径**：换版前已受理的请求继续持有旧副本路径，其写事务只能在旧副本**收尾**（或被 SQLite 退回），物理上不可能落到新副本或正式库；钉住期间旧副本文件不删除，最后一个钉住释放后才回收。
- 演练页的调价（`/drill/pricing`、`/api/drill/batches`）与撤销（`/drill/undo/<id>`、`/api/drill/undo/<id>`）复用与正式页完全相同的 `db.create_batch` / `recovery.undo_batch` 逻辑，只是目标库换成被钉住的副本。

### 演练相关接口

| 方法/路径 | 说明 |
| --- | --- |
| `GET /drill` | 演练台页面（副本状态、价目、流水、撤销、审计，表单带 epoch） |
| `POST /drill/refresh` | 表单方式创建/刷新副本（可带 `copy_pause_ms`、自测用 `fault`） |
| `POST /drill/pricing` | 演练调价（表单，带 `epoch`） |
| `POST /drill/undo/<id>` | 演练撤销（表单，带 `epoch`、`pause_ms`） |
| `GET /api/drill/status` | 当前副本代际/是否构建中 |
| `POST /api/drill/refresh` | 创建/刷新副本；`copy_pause_ms` 撑开复制窗口，`fault=backup|verify` 注入故障（需 `DRILL_ENABLE_FAULTS=1`） |
| `GET /api/drill/state` | 当前副本完整状态快照 |
| `POST /api/drill/batches` | 演练调价（JSON，带 `epoch`） |
| `POST /api/drill/undo/<id>` | 演练撤销（JSON，带 `epoch`） |
| `GET /api/drill/undo-attempts` | 副本内撤销审计记录 |

`scripts/drill_e2e.py` 对运行中的实例跑演练全流程（创建、演练写隔离、复制窗口内正式调价、复制失败保留旧副本、换版旧 epoch 退回与在途不串库）：

```bash
python3 scripts/drill_e2e.py http://127.0.0.1:8000
```

> 部署形态：副本代际是**进程内状态**，因此容器用单 worker 多线程（gunicorn `--workers 1 --threads 8`）；SQLite 写本就由 `BEGIN IMMEDIATE` 串行化，单 worker 不损失写入吞吐，刷新互斥另用 `flock` 兜底。

## 页面与接口

| 方法/路径 | 说明 |
| --- | --- |
| `GET /` | 价目表、批量调价表单、调价流水与撤销按钮、恢复结果卡片、审计记录 |
| `POST /pricing` | HTML 表单提交（`title`, `mode`, `product_ids[]`, `amount_cents`） |
| `POST /undo/<batch_id>` | HTML 撤销（可带 `pause_ms` 模拟计算耗时），结果页展示前/后价格 |
| `GET /api/state` | 完整状态 JSON（商品、批次、是否已成功撤销过） |
| `POST /api/batches` | JSON 建批次；负价返回 400 |
| `POST /api/undo/<id>` | JSON 撤销；支持 `pause_ms` 制造「计算中」窗口 |
| `GET /api/undo-attempts` | 撤销审计记录 |
| `GET /healthz` | 容器健康检查 |

`scripts/e2e.py` 可对运行中的实例跑完整演示：

```bash
python3 scripts/e2e.py http://127.0.0.1:8000 all
```

## 测试

```bash
pip install -r requirements.txt
PYTHONPATH=. python3 -m pytest tests -q
```

覆盖：整数分解析与拒绝、三种调价方式、负价整批拒绝、撤销跳过选中批次、整批退回、单次成功额度、同批重交缓存、计算期间并发提交纳入重算、计算期间提交导致重放负价整批退回、HTML/JSON 路由；以及 `tests/test_drill.py` 的演练副本一致性快照、复制窗口内正式库可写、复制/校验失败保留旧副本、换版旧 epoch 退回、在途写入只在旧副本收尾且不串新副本/正式库、重启接管代际、刷新互斥。

## 文件

- `db.py`：schema、样例数据、金额解析、重放、批次写入
- `recovery.py`：撤销 / 恢复计算（预演 + 生效事务、缓存、单次额度）
- `drill.py`：演练副本管理（在线 backup 快照、原子换版、epoch 钉住、旧副本回收）
- `app.py`：Flask 路由与模板过滤器（正式台 + 演练台）
- `templates/index.html`、`templates/drill.html`、`templates/_partials.html`、`static/`：页面与共用宏
- `Dockerfile`, `docker-compose.yml`, `requirements.txt`
- `tests/`, `scripts/e2e.py`（恢复演示）、`scripts/drill_e2e.py`（演练演示）
