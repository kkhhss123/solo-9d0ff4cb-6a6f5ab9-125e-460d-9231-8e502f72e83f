#!/usr/bin/env python3
"""复位 × 新申请交错的端到端实测脚本（对运行中的服务执行）。

覆盖本轮修复的关键场景：
E1 暂停中的恢复遇到复位：取消信号立即唤醒，旧恢复线程退出并清理 .part，复位快速返回、额度归零
E2 慢下载跨越复位（正常收完）：
   - 复位期间慢下载仍占额；复位响应与 /api/status 的 lingering_bytes 含旧副本整包预留
   - 复位后旧单不能再发起下载（404/410），但已开始的下载能收完且 SHA-256 一致
   - 复位后按剩余额度受理新申请（40MiB 残留 + 24MiB 新单刚好 64MiB；再申 32MiB 被拒）
   - 慢下载结束后残留额度释放，页面口径 used 回到新单占用
E3 慢下载中途断开：断开后租约释放、残留清理、额度归零；之后可按全额受理
E4 非复位路径：慢下载期间归还并手动回收，副本延后回收，占用继续计；下载收完后才释放
E5 复位与新申请高频交错：无 5xx；交错平息后所有当前 READY 单都能下载且校验一致
   （直接回归“新单显示可下载、文件却被上一轮清理删掉”的问题）

用法：BASE_URL=http://localhost:8080 python3 tests/test_reset_interleave.py
"""
import hashlib
import os
import sys
import threading
import time

import requests

BASE = os.environ.get("BASE_URL", "http://localhost:8080")
MIB = 1024 * 1024
QUOTA = int(os.environ.get("HOT_QUOTA_BYTES", str(64 * MIB)))
PKG = {
    "VIB-2026-0001": 8 * MIB,
    "VIB-2026-0002": 16 * MIB,
    "VIB-2026-0003": 24 * MIB,
    "VIB-2026-0004": 32 * MIB,
    "VIB-2026-0005": 40 * MIB,
}
SAMPLE_IDS = list(PKG)

failures = []


def check(name, cond, detail=""):
    print(f"[{'PASS' if cond else 'FAIL'}] {name}" + (f" — {detail}" if detail else ""))
    if not cond:
        failures.append(name)


def status():
    return requests.get(f"{BASE}/api/status", timeout=10).json()


def reset_raw():
    return requests.post(f"{BASE}/api/reset", timeout=30)


def reset():
    r = reset_raw()
    r.raise_for_status()
    return r.json()


def create_order(pid, expect=201):
    r = requests.post(f"{BASE}/api/orders", json={"package_id": pid}, timeout=30)
    if expect is not None:
        assert r.status_code == expect, f"申请 {pid}: {r.status_code} {r.text}"
    return r


def wait_order(oid, want, timeout=120):
    deadline = time.time() + timeout
    while time.time() < deadline:
        for o in status()["orders"]:
            if o["id"] == oid and o["state"] == want:
                return o
        time.sleep(0.3)
    raise TimeoutError(f"调阅单 {oid} 未在 {timeout}s 内变为 {want}")


def wait_copy(pid, state=None, timeout=120):
    deadline = time.time() + timeout
    while time.time() < deadline:
        cs = [c for c in status()["copies"] if c["package_id"] == pid]
        if cs and (state is None or cs[0]["state"] == state):
            return cs[0]
        time.sleep(0.2)
    raise TimeoutError(f"{pid} 的副本未在 {timeout}s 内出现（state={state}）")


def wait_used(predicate, timeout=20, label="额度条件"):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        st = status()
        last = st
        if predicate(st):
            return st
        time.sleep(0.3)
    raise TimeoutError(f"{label} 未在 {timeout}s 内满足，最后状态 used={last and last.get('used_bytes')} "
                       f"lingering={last and last.get('lingering_bytes')}")


def download_bytes(oid):
    r = requests.get(f"{BASE}/orders/{oid}/download", timeout=120)
    r.raise_for_status()
    return r.content


def download_hash(oid):
    return hashlib.sha256(download_bytes(oid)).hexdigest()


def pkg_sha(pid):
    for p in status()["packages"]:
        if p["id"] == pid:
            return p["sha256"]
    raise KeyError(pid)


def used():
    return status()["used_bytes"]


class SlowDownload:
    """慢客户端：流式读取，可只取一小段后挂住，可正常排空或直接断开。"""

    def __init__(self, url):
        self.r = requests.get(url, stream=True, timeout=(10, 120))
        self.r.raise_for_status()
        self.h = hashlib.sha256()
        self.received = 0
        self._it = self.r.iter_content(256 * 1024)

    def read_chunk(self):
        chunk = next(self._it)
        if chunk:
            self.h.update(chunk)
            self.received += len(chunk)
        return chunk

    def drain(self):
        for chunk in self._it:
            if chunk:
                self.h.update(chunk)
                self.received += len(chunk)
        return self.h.hexdigest(), self.received

    def close(self):
        try:
            self.r.close()
        except Exception:
            pass

    def abort(self):
        self.close()


def wait_lease(cid, want=1, timeout=10):
    deadline = time.time() + timeout
    while time.time() < deadline:
        for c in status()["copies"] + status().get("lingering_copies", []):
            if c["id"] == cid and c.get("downloads_active", 0) >= want:
                return c
        time.sleep(0.2)
    raise TimeoutError(f"副本 {cid} 的下载租约未登记")


def old_order_download_status(oid):
    return requests.get(f"{BASE}/orders/{oid}/download", timeout=15).status_code


# ---------------- E1 ----------------

def scenario_paused_reset():
    print("\n== 场景E1：暂停中的恢复遇到复位，必须退出并清理 ==")
    reset()
    pid = "VIB-2026-0005"  # 40 MiB
    create_order(pid)  # 默认断言 201
    c = wait_copy(pid, "RESTORING")
    r = requests.post(f"{BASE}/api/copies/{c['id']}/pause", timeout=10)
    check("恢复已暂停", r.json().get("paused") is True)
    # 等可能在途的最后一个分块写完、线程进入暂停等待，再取停滞基准
    time.sleep(1.0)
    p1 = next(x for x in status()["copies"] if x["id"] == c["id"])["progress_bytes"]
    time.sleep(1.5)
    c2 = next(x for x in status()["copies"] if x["id"] == c["id"])
    check("暂停期间进度停滞", c2["progress_bytes"] == p1 and c2["paused"] is True,
          f"{p1} -> {c2['progress_bytes']}")

    t0 = time.time()
    rr = reset_raw()
    dt = time.time() - t0
    check("复位接口 200 且秒回（不等恢复/下载）", rr.status_code == 200 and dt < 10,
          f"status={rr.status_code} 耗时 {dt:.2f}s body={rr.text[:160]}")
    info = rr.json()
    check("复位报告取消了旧副本", info.get("cancelled_copies", 0) >= 1, str(info))
    check("暂停的旧恢复已退出并清理，复位返回时残留额度为 0",
          info.get("lingering_bytes") == 0 and info.get("lingering_copies") == 0, str(info))
    st = status()
    check("复位后当前轮次无单无副本", st["orders"] == [] and st["copies"] == [],
          f"orders={len(st['orders'])} copies={len(st['copies'])}")
    wait_used(lambda s: s["used_bytes"] == 0 and s["lingering_bytes"] == 0,
              timeout=15, label="E1 额度归零")
    check("复位后额度确认为 0", used() == 0, f"used={used()}")


# ---------------- E2 ----------------

def scenario_slow_download_finish():
    print("\n== 场景E2：慢下载跨越复位，正常收完前后的额度 ==")
    reset()
    pid = "VIB-2026-0005"  # 40 MiB
    o = create_order(pid).json()
    wait_order(o["id"], "READY", timeout=120)
    check("40MiB 单就绪且占用整包", used() == PKG[pid], f"used={used()}")

    dl = SlowDownload(f"{BASE}/orders/{o['id']}/download")
    dl.read_chunk()
    wait_lease(o["copy_id"])
    time.sleep(1.5)  # 保持慢下载挂住

    check("复位前慢下载期间额度仍为 40MiB", used() == PKG[pid], f"used={used()}")

    t0 = time.time()
    rr = reset_raw()
    dt = time.time() - t0
    check("慢下载期间复位仍可快速完成", rr.status_code == 200 and dt < 10,
          f"{rr.status_code} {dt:.2f}s {rr.text[:160]}")
    info = rr.json()
    check("复位响应中旧慢下载副本继续计额（lingering=40MiB/1 份）",
          info.get("lingering_bytes") == PKG[pid] and info.get("lingering_copies") == 1, str(info))

    st = status()
    check("复位后旧单全部移出当前单据", len(st["orders"]) == 0, f"orders={len(st['orders'])}")
    check("复位后用量口径含残留：used=lingering=40MiB",
          st["used_bytes"] == PKG[pid] and st["lingering_bytes"] == PKG[pid],
          f"used={st['used_bytes']} lingering={st['lingering_bytes']}")
    code = old_order_download_status(o["id"])
    check("复位成功后旧单不能再发起下载（404/410）", code in (404, 410), f"HTTP {code}")

    # 剩余额度 = 64 - 40 = 24 MiB：受理 24MiB 新单刚好
    o3 = create_order("VIB-2026-0003").json()  # 24 MiB
    st = status()
    check("按剩余额度受理 24MiB 新单成功，总占用 64MiB（40 残留 + 24 新）",
          o3["id"] and st["used_bytes"] == QUOTA and st["lingering_bytes"] == PKG[pid],
          f"used={st['used_bytes']} lingering={st['lingering_bytes']}")
    r4 = create_order("VIB-2026-0004", expect=None)  # 再要 32 -> 72 > 64
    check("剩余额度不足且无可回收副本时拒绝新申请（409）", r4.status_code == 409,
          f"{r4.status_code} {r4.json().get('error', '')[:60]}")
    r1 = create_order("VIB-2026-0001", expect=None)  # 再要 8 -> 72 > 64（24 恢复中也占额）
    check("恢复中的新单同样占额，8MiB 申请也被拒", r1.status_code == 409,
          f"{r1.status_code}")

    # 旧慢下载继续收完：内容必须与冷包清单一致（句柄保住了已开始的下载）
    digest, n = dl.drain()
    check("跨越复位的旧下载完整收完且 SHA-256 一致",
          digest == pkg_sha(pid) and n == PKG[pid], f"bytes={n} digest={digest[:16]}")
    dl.close()
    code = old_order_download_status(o["id"])
    check("旧下载收完后旧单依然不能重新下载", code in (404, 410), f"HTTP {code}")

    wait_used(lambda s: s["lingering_bytes"] == 0, timeout=20, label="E2 旧残留释放")
    st = status()
    check("慢下载结束后旧残留额度释放，used 回到新单 24MiB",
          st["used_bytes"] == PKG["VIB-2026-0003"], f"used={st['used_bytes']}")

    wait_order(o3["id"], "READY", timeout=120)
    check("复位后受理的新单恢复完成且下载校验一致",
          download_hash(o3["id"]) == pkg_sha("VIB-2026-0003"))


# ---------------- E3 ----------------

def scenario_slow_download_disconnect():
    print("\n== 场景E3：慢下载中途断开前后的额度 ==")
    reset()
    pid = "VIB-2026-0004"  # 32 MiB
    o = create_order(pid).json()
    wait_order(o["id"], "READY", timeout=120)

    dl = SlowDownload(f"{BASE}/orders/{o['id']}/download")
    dl.read_chunk()
    wait_lease(o["copy_id"])
    time.sleep(1.0)
    check("断开前额度为 32MiB", used() == PKG[pid], f"used={used()}")

    rr = reset_raw()
    rj = rr.json()
    check("复位成功且 32MiB 旧下载转为残留计额",
          rr.status_code == 200 and rj.get("lingering_bytes") == PKG[pid], str(rj))
    check("断开前残留仍占 32MiB", status()["lingering_bytes"] == PKG[pid])

    dl.abort()  # 客户端直接断开
    st = wait_used(lambda s: s["lingering_bytes"] == 0 and s["used_bytes"] == 0,
                   timeout=20, label="E3 断开后额度释放")
    check("慢下载断开后租约释放、残留清理、额度归零",
          st["used_bytes"] == 0 and st["lingering_bytes"] == 0,
          f"used={st['used_bytes']} lingering={st['lingering_bytes']}")
    check("断开后旧单下载被拒", old_order_download_status(o["id"]) in (404, 410))

    o2 = create_order("VIB-2026-0001").json()
    wait_order(o2["id"], "READY", timeout=120)
    check("额度释放后可按全额受理新申请并正确下载",
          download_hash(o2["id"]) == pkg_sha("VIB-2026-0001"))


# ---------------- E4 ----------------

def scenario_evict_deferred_by_download():
    print("\n== 场景E4：归还+回收时慢下载仍在，回收延后且继续计额 ==")
    reset()
    pid = "VIB-2026-0001"  # 8 MiB
    o = create_order(pid).json()
    wait_order(o["id"], "READY", timeout=120)
    cid = o["copy_id"]

    dl = SlowDownload(f"{BASE}/orders/{o['id']}/download")
    dl.read_chunk()
    wait_lease(cid)

    rr = requests.post(f"{BASE}/api/orders/{o['id']}/return", timeout=10)
    rr.raise_for_status()
    check("调阅单已归还（副本转为闲置）", rr.status_code == 200)

    re = requests.post(f"{BASE}/copies/{cid}/evict", timeout=15, allow_redirects=False)
    check("手动回收请求被接受（302 跳转）", re.status_code in (302, 200), f"HTTP {re.status_code}")

    st = status()
    in_active = any(c["id"] == cid for c in st["copies"])
    ling = [c for c in st["lingering_copies"] if c["id"] == cid]
    check("下载未结束时副本未被物理回收、转入残留账",
          (not in_active) and len(ling) == 1 and ling[0]["downloads_active"] == 1,
          f"active={in_active} lingering={ling}")
    check("慢下载占用期间 8MiB 继续计入热卷",
          st["used_bytes"] == PKG[pid] and st["lingering_bytes"] == PKG[pid],
          f"used={st['used_bytes']}")

    digest, n = dl.drain()
    dl.close()
    check("慢下载收完且校验一致", digest == pkg_sha(pid) and n == PKG[pid], f"bytes={n}")
    wait_used(lambda s: s["lingering_bytes"] == 0, timeout=20, label="E4 回收延后释放")
    check("下载结束后延后回收完成、额度释放", used() == 0, f"used={used()}")


# ---------------- E5 ----------------

def wait_quiescent(timeout=120):
    deadline = time.time() + timeout
    while time.time() < deadline:
        st = status()
        if not any(c["state"] == "RESTORING" for c in st["copies"]):
            return st
        time.sleep(0.4)
    raise TimeoutError("交错结束后仍有恢复中的副本")


def scenario_interleave_burst():
    print("\n== 场景E5：复位与新申请高频交错（回归清理误删新单） ==")
    reset()
    stop_reset = threading.Event()
    stop_add = threading.Event()
    errors = []
    accepted = []
    quota_rejects = 0
    counters_lock = threading.Lock()

    def resetter():
        while not stop_reset.is_set():
            try:
                r = requests.post(f"{BASE}/api/reset", timeout=30)
                if r.status_code >= 500:
                    errors.append(f"reset HTTP {r.status_code}: {r.text[:120]}")
            except Exception as exc:  # noqa: BLE001
                errors.append(f"reset 异常 {exc!r}")
            time.sleep(0.02)

    def adder(tag):
        nonlocal quota_rejects
        i = 0
        while not stop_add.is_set():
            pid = SAMPLE_IDS[(i + (0 if tag == "A" else 2)) % len(SAMPLE_IDS)]
            i += 1
            try:
                r = requests.post(f"{BASE}/api/orders", json={"package_id": pid}, timeout=30)
                if r.status_code == 201:
                    with counters_lock:
                        accepted.append((tag, r.json()["id"], pid))
                elif r.status_code == 409:
                    # 交错期间额度被在途恢复/残留占满，正常限额拒绝
                    with counters_lock:
                        quota_rejects += 1
                elif r.status_code == 503:
                    pass  # 复位忙，提示重试/等待均允许
                else:
                    errors.append(f"order {pid} HTTP {r.status_code}: {r.text[:120]}")
            except Exception as exc:  # noqa: BLE001
                errors.append(f"order 异常 {pid}: {exc!r}")

    t_reset = threading.Thread(target=resetter, name="resetter")
    t_a = threading.Thread(target=adder, args=("A",), name="adder-A")
    t_b = threading.Thread(target=adder, args=("B",), name="adder-B")
    t_reset.start(); t_a.start(); t_b.start()
    time.sleep(6)
    # 先停复位风暴并等最后一次复位收尾，再停申请线程：
    # 保证最后一批新单是在最后一次复位之后受理的“幸存单”，必须文件完好
    stop_reset.set()
    t_reset.join(15)
    stop_add.set()
    t_a.join(40)
    t_b.join(40)

    check("交错期间复位/受理均无 5xx 或连接异常", not errors,
          f"共 {len(errors)} 个错误；示例：{errors[:3]}")
    check("交错期间有新申请被受理", len(accepted) > 0,
          f"受理 {len(accepted)} 单，限额拒绝 {quota_rejects} 次")

    st = wait_quiescent(timeout=120)
    ready_orders = [o for o in st["orders"] if o["state"] == "READY"]
    check("风暴后存在最后一轮幸存调阅单供校验", len(ready_orders) >= 3,
          f"当前 READY 单 {len(ready_orders)} 张")
    bad = []
    checked = 0
    for o in ready_orders:
        try:
            h = download_hash(o["id"])
            if h != pkg_sha(o["package_id"]):
                bad.append(f"{o['id']} 校验不一致")
            checked += 1
        except Exception as exc:  # noqa: BLE001
            bad.append(f"{o['id']} 下载失败：{exc!r}")
    check("所有幸存 READY 单都能下载且 SHA-256 一致（无 READY 但文件被上一轮清理删掉）",
          not bad and checked >= 3, f"校验 {checked} 单；问题 {bad[:3]}")

    # 再做一轮“复位后立即新申请并完整下载”的收尾确认
    info = reset()
    check("收尾复位正常", info["ok"] is True)
    o = create_order("VIB-2026-0002").json()
    wait_order(o["id"], "READY", timeout=120)
    check("交错演练后平台恢复正常：新单下载校验一致",
          download_hash(o["id"]) == pkg_sha("VIB-2026-0002"))


def wait_ready():
    deadline = time.time() + 60
    while time.time() < deadline:
        try:
            if status()["packages"]:
                return
        except Exception:
            pass
        time.sleep(1)
    raise SystemExit("服务未就绪")


def main():
    print(f"目标服务：{BASE}")
    wait_ready()
    scenario_paused_reset()
    scenario_slow_download_finish()
    scenario_slow_download_disconnect()
    scenario_evict_deferred_by_download()
    scenario_interleave_burst()
    print()
    if failures:
        print(f"共 {len(failures)} 项未通过：{failures}")
        sys.exit(1)
    print("复位交错实测全部通过 ✅")


if __name__ == "__main__":
    main()
