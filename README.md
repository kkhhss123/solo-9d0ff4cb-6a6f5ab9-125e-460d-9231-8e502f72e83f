# 冷存录波包调阅平台（Flask + Docker Compose）

检修员复核振动异常时反复调阅冷存录波包的演示平台：内置 5 份带 SHA-256 校验值的
样例冷包，支持申请调阅、下载、归还，恢复过程可暂停/继续，可模拟冷包损坏，
并实时查看调阅单状态与热卷用量。调阅页右上角提供**演练复位**按钮，复位与
新申请/慢下载的交错行为已做代际隔离与额度台账（见下文“复位竞态修复”）。

## 目录结构

```
app/
  app.py               # Flask 应用（页面 + JSON API + 后台恢复线程 + 复位代际管理）
  templates/index.html # 调阅台页面（2 秒自动刷新，含复位按钮与残留占用表）
  requirements.txt
  Dockerfile
docker-compose.yml     # 一键启动
tests/
  test_flow.py                 # 原有端到端实测脚本（场景 A–D，27 项检查）
  test_reset_interleave.py     # 复位 × 新申请/慢下载交错实测（场景 E1–E5，39 项检查）
```

## 启动

```bash
docker compose up --build
# 打开 http://localhost:8080
```

环境变量（compose 中已给默认值）：

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `HOT_QUOTA_BYTES` | 67108864（64 MiB） | 热卷字节限额 |
| `RESTORE_CHUNK_BYTES` | 1048576（1 MiB） | 恢复分块大小 |
| `RESTORE_CHUNK_DELAY` | 0.15 | 每块恢复耗时（秒），模拟冷盘慢速恢复 |
| `RESET_ADMISSION_WAIT` | 20 | 复位期间新申请最长等待秒数，超时返回 503 提示重试 |
| `RESET_CANCEL_JOIN` | 8 | 复位等待旧恢复线程退出的最长秒数，超时兜底强清 |

冷盘（`/data/cold`）与热卷（`/data/hot`）用 named volume 持久化；冷包原件与
`manifest.json` 校验清单首次启动时生成，之后直接加载。热卷内按代际存放：
`/data/hot/gen-<epoch>/<包号>.bin` 与 `<包号>.bin.<副本id>.part`，每次复位
epoch +1 并使用全新代际目录。

## 规则实现

- **冷盘保留原件**：恢复只是从冷盘读出拷贝，原件永不改动；“模拟损坏”只是在
  恢复读取时注入坏块，用于演示校验失败。
- **同包并发调阅合用一次恢复**：恢复进行中或已就绪的同包申请，直接挂到同一
  热副本上，只计一份占用；校验通过后各单调阅同一文件下载。
- **热卷按字节限额**：副本在恢复开始即按整包大小预留计入占用（拷贝中也占额）。
- **装不下时回收闲置副本**：按最久未用顺序回收“无未归还调阅单”的就绪副本；
  有未归还单的副本一律保留；回收完仍放不下则拒绝申请（HTTP 409）。
- **恢复失败**：删除 `.part` 残件并释放本次预留占用；等这份副本的调阅单置为
  “失败”并带校验错误信息；其他已可下载的调阅单不受影响。
- **暂停/继续**：恢复中的副本可暂停（进度停滞、占用保留），再继续；暂停等待
  是可中断的，复位取消信号到达时立即退出。
- **归还**：调阅单归还后副本转为闲置，可被自动/手动回收；若此时仍有慢下载
  占用，则回收延后到下载结束/断开，占用在此之前继续计额。

## 复位竞态修复（本次改动核心）

修复前 `POST /api/reset` 先在锁内清空内存字典，再在锁外 `shutil.rmtree(HOT_DIR)`：
清理与新受理、后台恢复、慢下载之间没有任何协调，会出现“新单已显示可下载、文件却被
上一轮清理删掉”“复位清空了额度账但慢下载仍占着文件、页面把这部分算成空闲”等问题。
现在的复位是一套**代际 + 租约 + 残留台账**机制：

1. **代际目录隔离**：每轮复位切换到 `HOT_DIR/gen-<epoch>/` 新目录；旧轮清理只
   作用于旧代际目录，路径上不可能删掉复位后新受理的单和副本。复位还会扫掉无账内
   副本的旧 `gen-*` 目录（含游离 `.part`），仍有残留副本的旧目录在其清理后再删空目录。
2. **复位与受理串行**：新增 `lifecycle` 锁，`reset_all()` 与 `create_order()` 互斥。
   复位期间到达的新申请在锁上等待（默认最多 20s），复位完成后进入新一代按剩余额度
   受理；超时返回 `503 {"retryable": true}`，页面表单显示“请稍后重试”。
3. **旧恢复必停且清理，暂停中的也退出**：每份副本带 `threading.Event` 取消信号；
   恢复循环的暂停等待与分块节流都用 `event.wait()`，信号一到立即醒并退出，
   worker 自行删除 `.part` 并把副本移出额度账；复位侧 `join` 后还有兜底强清。
4. **旧单立即失效，在途下载可收完**：复位清空当前 `orders`，复位后对旧单号发起
   下载一律 404；下载视图在锁内登记租约 `dl_active` 并**显式打开文件句柄**，
   用流式 Response 发送，生成器 `finally` 在正常收完或客户端断开时释放租约。
   即使旧文件被解除目录项，已打开的句柄仍能把内容完整读完（实测 SHA-256 一致）。
5. **残留继续计热卷用量**：复位时所有旧副本（同一 dict 对象）转入 `retired` 台账，
   `used_bytes = 当前 copies 预留 + retired 预留`。旧副本只要仍在写入、被下载占用
   （`dl_active>0`）或尚未清理，就继续按整包大小计入；只有恢复取消清理完成、
   或最后一个下载租约释放后，才删文件、出台账、放额度。页面用量条与
   `/api/status` 的 `used_bytes/active_bytes/lingering_bytes` 同口径。
6. **复位后按剩余额度受理**：受理的限额判断与回收循环都走含残留的
   `used_bytes_locked()`；残留的慢下载副本不属于当前代际、不会被新申请的回收逻辑
   误回收。例如 64MiB 限额下复位时仍有 40MiB 慢下载，则只能再受理 24MiB 新单
   （合计恰好 64MiB），32MiB 申请返回 409。
7. **页面复位按钮**：调阅页右上角红色“演练复位”按钮，带确认对话框（说明旧单失效、
   在途下载可收完、残留仍计额），表单 `POST /reset` 与 `/api/reset` 共用同一
   `reset_all()` 内核，复位后 flash 提示本轮残留字节数。热卷用量区新增
   “当前轮次 / 复位回收残留”拆分说明与“复位 / 回收残留”表格（原因、进度、占用、
   下载连接数），热副本表新增“下载连接”列。
8. **部署并发保证**：`Dockerfile` 的 gunicorn 启动命令显式指定
   `--worker-class gthread --threads 16 --timeout 600`（原先仅靠 `--threads`
   隐式切换），确保慢下载占住工作线程时状态查询与复位仍可并发处理。

## 页面与 API

页面：热卷用量条（含残留拆分）、复位按钮、冷包表（申请调阅/模拟损坏）、
热副本表（暂停/继续/回收/下载连接）、复位残留表、调阅单表（下载/归还）。

JSON API：`GET /api/status`（新增 `epoch`、`active_bytes`、`lingering_bytes`、
`lingering_copies[].downloads_active/retired_reason/epoch`）、`POST /api/orders`
（复位忙超时返回 503 `retryable`）、`POST /api/orders/<id>/return`、
`POST /api/packages/<id>/corrupt`、`POST /api/copies/<id>/pause`、
`POST /api/reset`（返回 `{ok, epoch, cancelled_copies, lingering_bytes,
lingering_copies}`），下载走 `GET /orders/<id>/download`。
页面动作路由：`POST /reset`（复位按钮）、`POST /orders`、
`POST /orders/<id>/return`、`POST /copies/<id>/pause`、
`POST /copies/<id>/evict`。

## 实测

```bash
pip install requests
BASE_URL=http://localhost:8080 python3 tests/test_flow.py
BASE_URL=http://localhost:8080 python3 tests/test_reset_interleave.py
```

`test_flow.py` 覆盖场景 A 同包并发、B 恢复失败、C 限额/回收/拒绝、D 暂停/继续；
`test_reset_interleave.py` 覆盖：

- **E1** 暂停中的恢复遇复位：进度停滞基准成立，复位 0.00s 返回，
  `lingering_bytes=0`，旧线程退出、`.part` 清理、额度归零；
- **E2** 40MiB 慢下载跨复位正常收完：复位响应与 status 均报
  `lingering=40MiB/1 份`；旧单再下载 404；按剩余额度受理 24MiB 新单后
  `used=64MiB`，再申 32MiB/8MiB 均 409；旧下载收完后 SHA-256 与清单一致
  （41,943,040 字节），残留释放、`used` 回到新单 24MiB，新单下载校验一致；
- **E3** 32MiB 慢下载跨复位后客户端断开：断开前 `lingering=32MiB`，
  断开后轮询到 `used=lingering=0`，旧单 404，随后全额受理 8MiB 新单并下载一致；
- **E4** 慢下载期间归还并手动回收：副本转入残留账（`retired_reason=evict`、
  `downloads_active=1`），8MiB 持续计额；下载收完校验一致后延后回收、额度归零；
- **E5** 复位风暴（约 50 次/秒）与两个申请线程连续交错 6 秒、先停复位再停申请：
  全程无 5xx/异常；最后一轮 8 张幸存 READY 单全部下载且 SHA-256 一致
  （最终一轮记录：受理 1313 单、限额 409 拒绝 745 次，均为正常限额行为）；
  落盘检查：数百轮复位后热卷只剩当前代际目录与最后一份 16MiB 副本，无 `.part` 残留。

最近一次在本仓库工作区的实测结果：

| 脚本 | 结果 |
| --- | --- |
| `tests/test_flow.py`（A–D） | 退出码 0，27/27 检查 PASS |
| `tests/test_reset_interleave.py`（E1–E5） | 退出码 0，39/39 检查 PASS |

实测方式说明：当前交付沙箱内没有 Docker 守护进程（无 `docker`/`docker compose`
可执行文件且无 root 安装），因此未能在此环境实际执行 `docker compose up --build`。
上述结果是用与 `Dockerfile` 最终 CMD 完全一致的
`gunicorn --worker-class gthread --workers 1 --threads 16 --timeout 600 app:app`
启动、并使用 `docker-compose.yml` 中相同的环境变量
（`HOT_QUOTA_BYTES=67108864`、`RESTORE_CHUNK_BYTES=1048576`、
`RESTORE_CHUNK_DELAY=0.15`）与 8080 端口实测得到；Python 3.11 + Flask 3.1.3 +
gunicorn 27（容器内 Dockerfile 按 `flask>=3,<4`、`gunicorn>=21,<24` 安装）。
页面另做了带残留数据的渲染核对：复位按钮、确认文案、轮次号、残留表格、
用量拆分说明均正常渲染，`POST /reset` 表单 302 后 flash 正确显示。

## 注意与余项

- 调阅单/热副本状态保存在进程内存中，故须单进程运行（gunicorn 已固定
  `--workers 1` + gthread 16 线程）；重启后热卷在模块初始化时清空、调阅单不保留。
- `POST /api/reset` 与页面 `POST /reset` 会作废全部当前单据并切换热卷代际，
  仅用于演示与实测；跨复位仍在传输的旧下载靠文件句柄收完，其占用在租约释放前
  持续计额——这是刻意保留的账实一致语义。
- 余项：在具备 Docker 的环境执行一次 `docker compose up --build` 并按
  浏览器点击“演练复位”做人工走查（自动化已覆盖同一条 `/reset` 内核与页面渲染）；
  若要把慢下载演示做得更直观，可在演示机上用 `curl` 慢速拉取
  （`curl --limit-rate 256k ...`）后再点复位，观察残留表与用量条在下载结束/
  断开后的变化。
