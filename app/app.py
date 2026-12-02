#!/usr/bin/env python3
"""冷存录波包调阅平台（演示版）。

检修员复核振动异常时反复调阅冷存录波包：
- 冷盘保留原件，内置若干带 SHA-256 校验值的样例冷包；
- 申请调阅 → 从冷盘恢复（拷贝）到热卷并校验，校验通过后共用热副本下载；
- 同包并发调阅合用一次恢复 / 一份热副本；
- 热卷按字节限额，恢复中的副本同样计入占用；
- 空间不足时自动回收闲置副本（有未归还调阅单的副本必须保留），腾不出空间则拒绝申请；
- 恢复失败（如冷包损坏校验不过）清掉残件和本次占用，等这份副本的调阅单报错，
  其他已可下载的调阅单不受影响；
- 支持暂停/继续恢复、模拟冷包损坏、查看调阅单状态与热卷用量；
- 演练复位（POST /api/reset 或页面按钮 POST /reset）按“代际”隔离：
  * 每轮复位切换到新的热卷代际目录 HOT_DIR/gen-<epoch>/，旧轮清理只删旧代际文件，
    绝不会误删复位后新受理的单和副本；
  * 复位与受理通过 lifecycle 锁串行：复位期间新申请等待，等不到则返回 503 提示重试；
  * 旧恢复线程全部收到取消信号（暂停中的线程也会立刻退出），残件由线程/复位兜底清理；
  * 复位成功后旧单立即失效，不能再发起新下载；已经开始的下载持有独立文件句柄，
    可以继续收完；
  * 仍在写入、被慢下载占用或尚未清理的旧副本转入 retired 继续计入热卷用量，
    下载结束/断开或清理完成后才释放额度；复位后新申请按“剩余额度”受理。
"""
import hashlib
import json
import os
import random
import shutil
import threading
import time
import uuid
from datetime import datetime

from flask import (Flask, Response, abort, flash, jsonify, redirect,
                   render_template, request, url_for)

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
COLD_DIR = os.environ.get("COLD_DIR", os.path.join(BASE_DIR, "data", "cold"))
HOT_DIR = os.environ.get("HOT_DIR", os.path.join(BASE_DIR, "data", "hot"))
HOT_QUOTA_BYTES = int(os.environ.get("HOT_QUOTA_BYTES", str(64 * 1024 * 1024)))
CHUNK_BYTES = int(os.environ.get("RESTORE_CHUNK_BYTES", str(1024 * 1024)))
CHUNK_DELAY = float(os.environ.get("RESTORE_CHUNK_DELAY", "0.1"))
# 复位期间新申请最多等待多久；旧恢复线程取消后最多等多久（兜底强清）
ADMISSION_WAIT_TIMEOUT = float(os.environ.get("RESET_ADMISSION_WAIT", "20"))
CANCEL_JOIN_TIMEOUT = float(os.environ.get("RESET_CANCEL_JOIN", "8"))
DOWNLOAD_CHUNK_BYTES = 256 * 1024

# 内置样例冷包：(包号, 名称, 大小 MiB)
SAMPLE_PACKAGES = [
    ("VIB-2026-0001", "1号机组轴承座振动录波", 8),
    ("VIB-2026-0002", "2号机组汽轮机振动录波", 16),
    ("VIB-2026-0003", "3号给水泵振动录波", 24),
    ("VIB-2026-0004", "4号磨煤机振动录波", 32),
    ("VIB-2026-0005", "5号送风机振动录波", 40),
]

ORDER_STATE_LABELS = {
    "RESTORING": "恢复中",
    "READY": "可下载",
    "FAILED": "失败",
    "RETURNED": "已归还",
}
COPY_STATE_LABELS = {"RESTORING": "恢复中", "READY": "就绪"}
ACTIVE_ORDER_STATES = ("RESTORING", "READY")  # 未归还（仍占用副本）的调阅单状态
CANCELLED_ERROR = "恢复已取消（演练复位）"

app = Flask(__name__)
app.secret_key = os.environ.get("SECRET_KEY", "cold-archive-demo")

# lock 保护下面全部内存状态；lifecycle 只用于复位 vs 受理的串行化（锁序：lifecycle -> lock）
lock = threading.RLock()
lifecycle = threading.Lock()

packages = {}  # 包号   -> {id,title,size,sha256,path,corrupted}（跨复位保留，损坏标记每轮清除）
copies = {}    # 当前代际副本 id -> copy
orders = {}    # 当前代际单号   -> {id,package_id,copy_id,state,error,created_at,downloads}
retired = {}   # 旧代际/回收剥离但仍占额的副本 id -> copy（慢下载中、取消清理中、回收延后）

epoch = 1  # 热卷代际号：每次复位 +1，文件放在 HOT_DIR/gen-<epoch>/


def now_str():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def safe_remove(path):
    """ best-effort 删除文件，不存在/被占用都不抛（Linux 下打开中的文件可 unlink）。 """
    if not path:
        return
    try:
        os.remove(path)
    except OSError:
        pass


def gen_dir_for(ep):
    return os.path.join(HOT_DIR, f"gen-{ep}")


def seed_cold_storage():
    """在冷盘生成内置样例冷包和校验清单（已存在则直接加载）。"""
    os.makedirs(COLD_DIR, exist_ok=True)
    manifest_path = os.path.join(COLD_DIR, "manifest.json")
    if not os.path.exists(manifest_path):
        manifest = {}
        for pid, title, mib in SAMPLE_PACKAGES:
            size = mib * 1024 * 1024
            fname = f"{pid}.bin"
            rng = random.Random(pid)  # 内容确定性生成，便于重建
            with open(os.path.join(COLD_DIR, fname), "wb") as f:
                remaining = size
                while remaining > 0:
                    n = min(1024 * 1024, remaining)
                    f.write(rng.randbytes(n))
                    remaining -= n
            manifest[pid] = {
                "id": pid,
                "title": title,
                "size": size,
                "sha256": sha256_file(os.path.join(COLD_DIR, fname)),
                "file": fname,
            }
        with open(manifest_path, "w", encoding="utf-8") as f:
            json.dump(manifest, f, ensure_ascii=False, indent=2)
    with open(manifest_path, encoding="utf-8") as f:
        manifest = json.load(f)
    with lock:
        packages.clear()
        for pid, meta in manifest.items():
            packages[pid] = {
                "id": pid,
                "title": meta["title"],
                "size": meta["size"],
                "sha256": meta["sha256"],
                "path": os.path.join(COLD_DIR, meta["file"]),
                "corrupted": False,
            }


def used_bytes_locked():
    """热卷已占用字节：当前代际副本 + 已剥离但仍未释放的旧副本。

    旧副本只要还在写入、被下载占用或尚未清理，就继续按预留整包大小计额，
    避免“状态已清、额度已放、文件还在”的账实不符。
    """
    return (sum(c["reserved"] for c in copies.values())
            + sum(r["reserved"] for r in retired.values()))


def active_bytes_locked():
    return sum(c["reserved"] for c in copies.values())


def lingering_bytes_locked():
    return sum(r["reserved"] for r in retired.values())


def get_copy_locked(copy_id):
    return copies.get(copy_id) or retired.get(copy_id)


def active_order_count_locked(copy_id):
    return sum(1 for o in orders.values()
               if o["copy_id"] == copy_id and o["state"] in ACTIVE_ORDER_STATES)


def evict_copy_locked(copy):
    """回收（删除）一份闲置热副本并释放占用。

    若该副本正被慢下载占用（dl_active>0），不能立刻删文件/放额度：
    剥离到 retired 继续计额，等下载结束或断开时由 release_download_lease 清理。
    """
    cid = copy["id"]
    if copy.get("dl_active", 0) > 0:
        copies.pop(cid, None)
        copy["retired_reason"] = "evict"
        retired[cid] = copy
        return "deferred"
    safe_remove(copy.get("path"))
    safe_remove(copy.get("part_path"))
    copies.pop(cid, None)
    return "evicted"


def admit_order(package_id):
    """受理调阅申请（调用方已持有 lifecycle）。返回 (order, error, http_status)。"""
    with lock:
        pkg = packages.get(package_id)
        if pkg is None:
            return None, "冷包不存在", 404
        # 同包并发调阅：合用一次恢复；已就绪的共用热副本（只看当前代际）
        for c in copies.values():
            if c["package_id"] == package_id and c["state"] in ("RESTORING", "READY"):
                order = {
                    "id": uuid.uuid4().hex[:8],
                    "package_id": package_id,
                    "copy_id": c["id"],
                    "state": "READY" if c["state"] == "READY" else "RESTORING",
                    "error": "",
                    "created_at": now_str(),
                    "downloads": 0,
                }
                orders[order["id"]] = order
                c["last_used"] = time.time()
                return order, None, 201
        # 需要新恢复：空间不足时先回收闲置副本（有未归还调阅单的副本保留）
        need = pkg["size"]
        while used_bytes_locked() + need > HOT_QUOTA_BYTES:
            idle = sorted(
                (c for c in copies.values()
                 if c["state"] == "READY" and active_order_count_locked(c["id"]) == 0),
                key=lambda c: c["last_used"],
            )
            if not idle:
                break
            evict_copy_locked(idle[0])
        if used_bytes_locked() + need > HOT_QUOTA_BYTES:
            return None, (
                f"热卷空间不足：需 {need} 字节，"
                f"仅剩 {HOT_QUOTA_BYTES - used_bytes_locked()} 字节"
                f"（含复位残留/慢下载占用 {lingering_bytes_locked()} 字节），"
                "且无可回收的闲置副本（有未归还调阅单或下载进行中的副本必须保留），申请被拒绝"
            ), 409
        ep = epoch
        gen_dir = gen_dir_for(ep)
        os.makedirs(gen_dir, exist_ok=True)
        cid = uuid.uuid4().hex[:8]
        copy = {
            "id": cid,
            "epoch": ep,
            "package_id": package_id,
            "state": "RESTORING",
            "reserved": need,  # 恢复中即按整包大小计入热卷占用
            "progress": 0,
            "paused": False,
            "path": os.path.join(gen_dir, f"{package_id}.bin"),
            "part_path": os.path.join(gen_dir, f"{package_id}.bin.{cid}.part"),
            "created_at": now_str(),
            "last_used": time.time(),
            "cancel": threading.Event(),  # 所属代际复位时 set，恢复线程立即退出
            "thread": None,
            "dl_active": 0,               # 进行中的下载租约数（含断开前）
            "retired_reason": "",
        }
        copies[cid] = copy
        order = {
            "id": uuid.uuid4().hex[:8],
            "package_id": package_id,
            "copy_id": cid,
            "state": "RESTORING",
            "error": "",
            "created_at": now_str(),
            "downloads": 0,
        }
        orders[order["id"]] = order
        worker = threading.Thread(target=restore_worker, args=(cid,),
                                  name=f"restore-{cid}", daemon=True)
        copy["thread"] = worker
        worker.start()
        return order, None, 201


def create_order(package_id):
    """受理入口：复位进行中时等待；超时则提示重试（API 映射 503，表单显示错误）。"""
    if not lifecycle.acquire(timeout=ADMISSION_WAIT_TIMEOUT):
        return None, "系统正在执行演练复位，暂时无法受理新申请，请稍后重试", 503
    try:
        return admit_order(package_id)
    finally:
        lifecycle.release()


def restore_worker(copy_id):
    """后台恢复：分块从冷盘拷贝到热卷（可暂停、可被复位取消），完成后校验 SHA-256。"""
    with lock:
        copy = copies.get(copy_id)
        if copy is None:
            return
        pkg = packages[copy["package_id"]]
        src_path = pkg["path"]
        corrupted = pkg["corrupted"]
        expected = pkg["sha256"]
        part_path = copy["part_path"]
        cancel = copy["cancel"]
    error = None
    h = hashlib.sha256()
    first = True
    try:
        with open(src_path, "rb") as src, open(part_path, "wb") as out:
            while True:
                if cancel.is_set():
                    error = CANCELLED_ERROR
                    break
                with lock:
                    copy = get_copy_locked(copy_id)
                if copy is None:  # 副本记录已被清理
                    error = CANCELLED_ERROR
                    break
                if copy["paused"]:
                    # 可中断等待：复位取消时立即退出，而不是等满 0.1s 轮询
                    if cancel.wait(0.1):
                        error = CANCELLED_ERROR
                        break
                    continue
                data = src.read(CHUNK_BYTES)
                if not data:
                    break
                if corrupted and first:  # 模拟冷包损坏：冷原件不动，读出的数据有坏块
                    data = bytes([data[0] ^ 0xFF]) + data[1:]
                first = False
                out.write(data)
                h.update(data)
                with lock:
                    c = get_copy_locked(copy_id)
                    if c is not None:
                        c["progress"] += len(data)
                if cancel.wait(CHUNK_DELAY):  # 可中断的恢复节流
                    error = CANCELLED_ERROR
                    break
    except OSError as exc:
        error = f"恢复异常：{exc}"

    if error is None and h.hexdigest() != expected:
        error = (f"校验失败：期望 sha256 {expected[:16]}…，"
                 f"实际 {h.hexdigest()[:16]}…")

    if error is not None:
        # 失败/取消：清残件；若仍是当前代际副本，把等它的调阅单置失败；
        # 若已随复位剥离到 retired，则直接移出额度账（旧单已随复位清空）。
        safe_remove(part_path)
        with lock:
            was_active = copies.pop(copy_id, None) is not None
            retired.pop(copy_id, None)
            if was_active:
                for o in orders.values():
                    if o["copy_id"] == copy_id and o["state"] == "RESTORING":
                        o["state"] = "FAILED"
                        o["error"] = error
        return

    # 校验通过：原子落盘并转就绪
    with lock:
        c = get_copy_locked(copy_id)
        if c is None or cancel.is_set():
            # 恢复期间被复位取消：删掉完整/不完整的临时件，释放残留额度
            safe_remove(part_path)
            copies.pop(copy_id, None)
            retired.pop(copy_id, None)
            return
        try:
            os.replace(part_path, c["path"])
        except OSError as exc:
            safe_remove(part_path)
            copies.pop(copy_id, None)
            retired.pop(copy_id, None)
            for o in orders.values():
                if o["copy_id"] == copy_id and o["state"] == "RESTORING":
                    o["state"] = "FAILED"
                    o["error"] = f"热卷落盘失败：{exc}"
            return
        c["state"] = "READY"
        c["progress"] = c["reserved"]
        c["last_used"] = time.time()
        for o in orders.values():
            if o["copy_id"] == copy_id and o["state"] == "RESTORING":
                o["state"] = "READY"


def release_download_lease(copy_id):
    """下载流结束或客户端断开时调用：租约 -1；若副本已剥离且无人下载，删文件并放额度。"""
    path_to_remove = None
    with lock:
        c = copies.get(copy_id) or retired.get(copy_id)
        if c is None:
            return
        c["dl_active"] = max(0, c.get("dl_active", 0) - 1)
        if copy_id in retired and c.get("state") == "READY" and c["dl_active"] == 0:
            path_to_remove = c.get("path")
            retired.pop(copy_id, None)
    safe_remove(path_to_remove)
    if path_to_remove:
        # 同代际目录里若已无其他副本，顺手删掉空目录
        try:
            os.rmdir(os.path.dirname(path_to_remove))
        except OSError:
            pass


def plan_gen_dir_cleanup_locked():
    """规划旧代际目录清理：

    - 当前代际目录不动；
    - 仍有 retired 账内副本（慢下载/取消收尾）的旧目录只尝试删空目录，
      其文件由逐副本租约/收尾逻辑删除；
    - 其余旧代际目录（含可能的游离 .part 残件）整目录清除。
    返回 (rmtree_dirs, rmdir_dirs)，文件系统操作在锁外执行。
    """
    current_dir = os.path.normpath(gen_dir_for(epoch))
    tracked_old_dirs = {os.path.normpath(gen_dir_for(c.get("epoch", epoch)))
                        for c in retired.values()}
    rmtree_dirs, rmdir_dirs = [], []
    try:
        names = os.listdir(HOT_DIR)
    except OSError:
        return rmtree_dirs, rmdir_dirs
    for name in names:
        if not name.startswith("gen-"):
            continue
        p = os.path.join(HOT_DIR, name)
        if not os.path.isdir(p):
            continue
        np = os.path.normpath(p)
        if np == current_dir:
            continue
        if np in tracked_old_dirs:
            rmdir_dirs.append(p)
        else:
            rmtree_dirs.append(p)
    return rmtree_dirs, rmdir_dirs


def return_order(order_id):
    with lock:
        order = orders.get(order_id)
        if order is None:
            return False, "调阅单不存在或已随演练复位清除"
        if order["state"] != "READY":
            return False, f"当前状态（{ORDER_STATE_LABELS.get(order['state'], order['state'])}）不能归还"
        order["state"] = "RETURNED"
        return True, f"调阅单 {order_id} 已归还，副本转为闲置（空间不足时自动回收；若仍有慢下载则待下载结束后回收）"


def reset_all():
    """演练复位（修复后的原复位接口内核）。

    流程：串行化 → 切代际目录 → 旧单/旧副本全部剥离（旧副本进 retired 继续计额）
    → 给所有旧恢复发取消信号并等待退出清理 → 立即删除无下载租约的旧就绪副本。
    有慢下载的旧副本保留到下载结束/断开，由下载关闭回调清理。
    返回 (info, error, http_status)。
    """
    if not lifecycle.acquire(timeout=ADMISSION_WAIT_TIMEOUT):
        return None, "复位忙：已有复位或受理在进行，请稍后重试", 503
    try:
        with lock:
            global epoch
            old_copies = list(copies.values())
            copies.clear()
            orders.clear()
            for p in packages.values():
                p["corrupted"] = False
            epoch += 1
            os.makedirs(gen_dir_for(epoch), exist_ok=True)
            for c in old_copies:
                # 同一 dict 对象转入 retired：额度账不断，下载租约计数也保留
                c["retired_reason"] = "reset"
                retired[c["id"]] = c
                ev = c.get("cancel")
                if ev is not None:
                    ev.set()  # 含暂停中的恢复：可中断等待会立即唤醒退出
            threads = [(c["id"], c.get("thread")) for c in old_copies]
        # 等旧恢复线程停止并自行清理 .part（不持 lock，避免与线程收尾互锁）
        for cid, t in threads:
            if t is not None and t.is_alive():
                t.join(timeout=CANCEL_JOIN_TIMEOUT)
        # 兜底：超时未退出的恢复强清残件；无下载占用的旧就绪副本立即擦除并放额
        with lock:
            for cid in list(retired.keys()):
                r = retired[cid]
                if r.get("state") == "RESTORING":
                    safe_remove(r.get("part_path"))
                    safe_remove(r.get("path"))
                    retired.pop(cid, None)
                elif r.get("state") == "READY" and r.get("dl_active", 0) <= 0:
                    safe_remove(r.get("path"))
                    safe_remove(r.get("part_path"))
                    retired.pop(cid, None)
            info = {
                "ok": True,
                "epoch": epoch,
                "cancelled_copies": len(old_copies),
                "lingering_bytes": lingering_bytes_locked(),
                "lingering_copies": len(retired),
            }
            rmtree_dirs, rmdir_dirs = plan_gen_dir_cleanup_locked()
        # 锁外做目录清理：旧代际目录绝不包含新一代文件（路径按 epoch 隔离）
        for p in rmtree_dirs:
            shutil.rmtree(p, ignore_errors=True)
        for p in rmdir_dirs:
            try:
                os.rmdir(p)
            except OSError:
                pass
        return info, None, 200
    finally:
        lifecycle.release()


# ---------------- 页面 ----------------

@app.get("/")
def index():
    with lock:
        lingering = sorted(retired.values(), key=lambda c: c.get("created_at", ""))
        return render_template(
            "index.html",
            epoch=epoch,
            packages=sorted(packages.values(), key=lambda p: p["id"]),
            copies=sorted(copies.values(), key=lambda c: c["created_at"]),
            lingering=lingering,
            orders=sorted(orders.values(), key=lambda o: o["created_at"], reverse=True),
            used=used_bytes_locked(),
            active_used=active_bytes_locked(),
            lingering_used=lingering_bytes_locked(),
            lingering_downloads=sum(c.get("dl_active", 0) for c in retired.values()),
            quota=HOT_QUOTA_BYTES,
            active_counts={c["id"]: active_order_count_locked(c["id"])
                           for c in copies.values()},
            order_labels=ORDER_STATE_LABELS,
            copy_labels=COPY_STATE_LABELS,
        )


@app.post("/reset")
def reset_page():
    """调阅页复位按钮：与 POST /api/reset 同一内核。"""
    info, error, status = reset_all()
    if error:
        flash(error, "error")
    else:
        flash(
            f"演练复位完成（第 {info['epoch']} 轮）：已作废旧调阅单、停止并清理 "
            f"{info['cancelled_copies']} 份旧恢复；"
            + (f"仍有 {info['lingering_copies']} 份旧副本因慢下载/收尾未释放，"
               f"继续计入热卷 {info['lingering_bytes']} 字节，待下载结束或断开后自动释放。"
               if info["lingering_copies"] else "热卷已清空，可按全额额度受理新申请。"),
            "ok",
        )
    return redirect(url_for("index"))


@app.post("/orders")
def create_order_form():
    order, error, status = create_order(request.form.get("package_id", ""))
    if error:
        flash(error, "error")
    else:
        flash(f"调阅单 {order['id']} 已受理（{ORDER_STATE_LABELS[order['state']]}，第 {epoch} 轮）", "ok")
    return redirect(url_for("index"))


@app.post("/orders/<order_id>/return")
def return_order_form(order_id):
    ok, msg = return_order(order_id)
    flash(msg, "ok" if ok else "error")
    return redirect(url_for("index"))


@app.get("/orders/<order_id>/download")
def download_order(order_id):
    """下载当前代际 READY 单。

    复位后旧单已从 orders 清除 → 404，不能再发起新下载；
    已进入本视图的下载在锁内登记租约并显式打开文件句柄，之后即使复位剥离/清理，
    也能靠句柄把内容收完；流结束或断开时 finally 释放租约与额度。
    """
    with lock:
        order = orders.get(order_id)
        if order is None:
            abort(404)  # 不存在或已随演练复位作废
        if order["state"] != "READY":
            abort(409)
        copy = copies.get(order["copy_id"])
        if copy is None or copy["state"] != "READY":
            abort(410)
        path = copy["path"]
        if not os.path.isfile(path):
            abort(410)
        copy["dl_active"] = copy.get("dl_active", 0) + 1
        order["downloads"] += 1
        copy["last_used"] = time.time()
        cid = copy["id"]
        size = copy["reserved"]
        package_id = order["package_id"]
        try:
            fh = open(path, "rb")  # 显式句柄：复位 unlink 目录项后仍可读完
        except OSError:
            copy["dl_active"] -= 1
            abort(410)

    def generate():
        try:
            while True:
                chunk = fh.read(DOWNLOAD_CHUNK_BYTES)
                if not chunk:
                    break
                yield chunk
        finally:
            try:
                fh.close()
            except OSError:
                pass
            release_download_lease(cid)  # 正常收完或客户端断开都会走到

    headers = {
        "Content-Disposition": f'attachment; filename="{package_id}.bin"',
        "Content-Length": str(size),
        "Cache-Control": "no-store",
    }
    return Response(generate(), headers=headers, mimetype="application/octet-stream")


@app.post("/packages/<package_id>/corrupt")
def toggle_corrupt(package_id):
    with lock:
        pkg = packages.get(package_id)
        if pkg is None:
            abort(404)
        pkg["corrupted"] = not pkg["corrupted"]
        corrupted = pkg["corrupted"]
    flash(f"冷包 {package_id} " + ("已标记损坏，下次恢复将校验失败"
                                  if corrupted else "已恢复完好"), "ok")
    return redirect(url_for("index"))


@app.post("/copies/<copy_id>/pause")
def toggle_pause(copy_id):
    with lock:
        copy = copies.get(copy_id)
        if copy is None or copy["state"] != "RESTORING":
            abort(409)
        copy["paused"] = not copy["paused"]
        paused = copy["paused"]
    flash(f"副本 {copy_id} 已{'暂停' if paused else '继续'}恢复", "ok")
    return redirect(url_for("index"))


@app.post("/copies/<copy_id>/evict")
def evict_copy(copy_id):
    with lock:
        copy = copies.get(copy_id)
        if copy is None:
            abort(404)
        if copy["state"] != "READY" or active_order_count_locked(copy_id) > 0:
            abort(409)
        result = evict_copy_locked(copy)
        deferred = result == "deferred"
    if deferred:
        flash(f"副本 {copy_id} 正被慢下载占用，已登记延后回收：下载结束/断开后自动删除，"
              "占用在此之前继续计入热卷", "ok")
    else:
        flash(f"闲置副本 {copy_id} 已回收", "ok")
    return redirect(url_for("index"))


# ---------------- JSON API（页面与自动化实测共用） ----------------

def copy_status(c):
    return {
        "id": c["id"],
        "epoch": c.get("epoch", epoch),
        "package_id": c["package_id"],
        "state": c["state"],
        "reserved_bytes": c["reserved"],
        "progress_bytes": c["progress"],
        "paused": c["paused"],
        "active_orders": active_order_count_locked(c["id"]) if c["id"] in copies else 0,
        "downloads_active": c.get("dl_active", 0),
        "retired_reason": c.get("retired_reason", ""),
    }


@app.get("/api/status")
def api_status():
    with lock:
        return jsonify({
            "epoch": epoch,
            "quota_bytes": HOT_QUOTA_BYTES,
            "used_bytes": used_bytes_locked(),
            "active_bytes": active_bytes_locked(),
            "lingering_bytes": lingering_bytes_locked(),
            "packages": [{
                "id": p["id"], "title": p["title"], "size_bytes": p["size"],
                "sha256": p["sha256"], "corrupted": p["corrupted"],
            } for p in sorted(packages.values(), key=lambda p: p["id"])],
            "copies": [copy_status(c) for c in sorted(copies.values(),
                                                      key=lambda c: c["created_at"])],
            "lingering_copies": [copy_status(c) for c in sorted(retired.values(),
                                                                key=lambda c: c.get("created_at", ""))],
            "orders": [{
                "id": o["id"], "package_id": o["package_id"],
                "copy_id": o["copy_id"], "state": o["state"], "error": o["error"],
                "created_at": o["created_at"], "downloads": o["downloads"],
            } for o in sorted(orders.values(), key=lambda o: o["created_at"], reverse=True)],
        })


@app.post("/api/orders")
def api_create_order():
    data = request.get_json(silent=True) or {}
    order, error, status = create_order(data.get("package_id", ""))
    if error:
        return jsonify({"error": error, "retryable": status == 503}), status
    return jsonify(order), 201


@app.post("/api/orders/<order_id>/return")
def api_return_order(order_id):
    ok, msg = return_order(order_id)
    if ok:
        return jsonify({"message": msg})
    return jsonify({"error": msg}), 409


@app.post("/api/packages/<package_id>/corrupt")
def api_toggle_corrupt(package_id):
    with lock:
        pkg = packages.get(package_id)
        if pkg is None:
            return jsonify({"error": "冷包不存在"}), 404
        pkg["corrupted"] = not pkg["corrupted"]
        return jsonify({"id": package_id, "corrupted": pkg["corrupted"]})


@app.post("/api/copies/<copy_id>/pause")
def api_toggle_pause(copy_id):
    with lock:
        copy = copies.get(copy_id)
        if copy is None or copy["state"] != "RESTORING":
            return jsonify({"error": "副本不在恢复中（或已随复位清除）"}), 409
        copy["paused"] = not copy["paused"]
        return jsonify({"id": copy_id, "paused": copy["paused"]})


@app.post("/api/reset")
def api_reset():
    """演练复位（修复后的原接口）：代际切换 + 取消旧恢复 + 旧单作废 + 残留计额清理。"""
    info, error, status = reset_all()
    if error:
        return jsonify({"error": error, "retryable": True}), status
    return jsonify(info)


# 模块加载即初始化（gunicorn 单 worker 多线程运行，状态在进程内存中）
seed_cold_storage()
shutil.rmtree(HOT_DIR, ignore_errors=True)
os.makedirs(HOT_DIR, exist_ok=True)
epoch = 1
os.makedirs(gen_dir_for(epoch), exist_ok=True)

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "8000")),
            threaded=True)
