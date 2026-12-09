#!/usr/bin/env python3
"""核心语义核对（只用标准库，不依赖 Flask / pytest）。

运行：
    /tmp/pie-venv/bin/python -I tests/check_core.py
或：
    python3 tests/check_core.py   # 若已装 Flask 也不影响，本脚本不导入 flask

覆盖：
1. WAL 帧往返与字节计数；
2. 半笔 MERGE 落盘后“重启”：半帧截断、原两班仍在、已确认计件不少、仍可撤销；
3. 撤销只合并分界两侧；两张原班单号都能查前班号与合并产量；其他班照旧；
4. 重复撤销幂等：不写 WAL、不加数；
5. 已确认合并重启后仍有效；
6. 并发报数 + 换班按落盘顺序归班，每笔只计入一班，重启后一笔不少；
7. 离线补报：补回原班、合并后产量随之更新、重复/并发重叠只计一次、
   问题行整份退回、半写 BACKFILL 强退后要么全在要么全无且重传可识别已入账。
"""

from __future__ import annotations

import os
import sys
import tempfile
import threading
import traceback

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, REPO_ROOT)

from app.csv_backfill import parse_csv  # noqa: E402
from app.store import (  # noqa: E402
    BackfillRejected,
    Conflict,
    NotFound,
    Store,
    StoreError,
)
from app.wal import WalLog, encode_frame  # noqa: E402

FAILURES: list[str] = []
CHECKS = 0


def check(cond: bool, msg: str) -> None:
    global CHECKS
    CHECKS += 1
    if cond:
        print(f"  PASS  {msg}")
    else:
        FAILURES.append(msg)
        print(f"  FAIL  {msg}")


def section(title: str) -> None:
    print(f"\n=== {title} ===")


def build_accidental_line(store: Store, prefix: str = "S") -> dict:
    """构造：更早正常班 S00 ->（正常换班）S01 ->（误点）S02 ->（之后正常换班）S03。

    产量：S00=10；S01=12+8=20；S02=5；S03=7。已确认计件合计 42。
    """
    store.open_shift(f"{prefix}00", note="更早的正常班")
    store.report(10, ref="base")
    store.change_shift(f"{prefix}01", note="正常换班（A 班开始）")
    store.report(12)
    store.report(8)
    store.change_shift(f"{prefix}02", note="【误点】换班，把在产的 S01 拆成两张单")
    store.report(5)
    store.change_shift(f"{prefix}03", note="之后的正常换班")
    store.report(7)
    return {"p00": 10, "p01": 20, "p02": 5, "p03": 7, "total": 42}


def test_wal_roundtrip(tmp: str) -> None:
    section("1. WAL 帧往返与实际字节计数")
    path = os.path.join(tmp, "roundtrip.log")
    wal = WalLog(path)
    recs = [{"type": "OPEN", "seq": 1, "ts": "t", "shift_no": "A"},
            {"type": "PIECE", "seq": 2, "ts": "t", "shift_no": "A", "qty": 3}]
    total = 0
    for rec in recs:
        n = wal.append_frame(encode_frame(rec))
        frame_len = len(encode_frame(rec))
        check(n == frame_len, f"append 返回实际字节 {n} == 帧长 {frame_len}")
        total += n
    wal.close()

    wal2 = WalLog(path)
    stats = wal2.recover()
    check(len(stats.records) == 2, f"恢复出 2 条记录（实际 {len(stats.records)}）")
    check(stats.valid_frames == 2, f"有效帧 2（实际 {stats.valid_frames}）")
    check(stats.read_bytes == total, f"恢复读到字节 {stats.read_bytes} == 写入 {total}")
    check(stats.wal_size == total, f"WAL 大小 {stats.wal_size} == {total}")
    check(stats.tail_truncated_bytes == 0 and not stats.truncated, "无半写尾部、未截断")
    check(stats.records[1]["qty"] == 3, "记录内容完整（qty=3）")
    wal2.close()


def test_half_write_crash_and_undo(tmp: str) -> None:
    section("2. 半笔撤销强退后挂原卷重启")
    data_dir = os.path.join(tmp, "crash")
    store = Store(data_dir, fault_injection=True)
    expected = build_accidental_line(store, "H")
    wal_path = store.wal_path

    frames_before = store.recovery.valid_frames + len(store.write_log)
    check(frames_before == 9, f"场景写入 9 条业务记录（实际帧计数 {frames_before}）")

    # 直接模拟故障注入端点的底层动作：构造与真实撤销相同的 MERGE 帧，只写前一半。
    boundary = store._boundary_creating("H02")
    merge_rec = {
        "type": "MERGE", "seq": 999, "ts": "crash", "id": "MGCRASH-test",
        "boundary_id": boundary["id"], "front": "H01", "back": "H02",
        "reason": "fault-injection-half-write",
    }
    frame = encode_frame(merge_rec)
    half = min(len(frame) - 1, max(16, len(frame) // 2))
    written = store.wal.write_raw_prefix(frame[:half])
    check(0 < written < len(frame), f"半笔写入 {written}/{len(frame)} 字节")
    store.wal.close()  # 模拟进程消失（不做任何补偿）

    # —— 挂“原卷”重启：新 Store 打开同一 DATA_DIR ——
    restarted = Store(data_dir, fault_injection=True)
    rec = restarted.recovery
    check(rec.truncated and rec.tail_truncated_bytes > 0,
          f"恢复检测并截断半写尾部 {rec.tail_truncated_bytes} 字节")
    check(rec.read_bytes >= rec.wal_size - rec.tail_truncated_bytes,
          f"启动恢复读到 {rec.read_bytes} 字节（WAL 起始大小 {rec.wal_size}）")
    check(len(restarted.state["merges"]) == 0, "半笔 MERGE 未生效：合并数为 0")
    check(restarted.state["active"] == "H03", "当前班仍是之后的正常班 H03")

    v01 = restarted.shift_view("H01")
    v02 = restarted.shift_view("H02")
    v00 = restarted.shift_view("H00")
    v03 = restarted.shift_view("H03")
    check(v01["own_output"] == expected["p01"], f"H01 原产量 {v01['own_output']} == 20")
    check(v02["own_output"] == expected["p02"], f"H02 原产量 {v02['own_output']} == 5")
    check(v00["own_output"] == 10 and v03["own_output"] == 7,
          "其他班 H00=10 / H03=7 一笔不少")
    total_confirmed = sum(v["own_output"] for v in restarted.list_shifts())
    check(total_confirmed == expected["total"],
          f"已确认计件合计 {total_confirmed} == {expected['total']}（一笔不少）")
    check(v01["prev_shift_no"] == "H00", f"H01 前班号={v01['prev_shift_no']}（应为 H00）")
    check(v02["prev_shift_no"] == "H01", f"H02 前班号={v02['prev_shift_no']}（应为 H01）")

    # 半写之后仍可撤销 —— 正常写完整 MERGE 并 fsync
    result = restarted.undo_accidental_change("H02")
    check(result["ok"] and not result["idempotent"], "重启后撤销成功（非幂等返回）")
    check(result["wal_bytes"] > 0, f"完整 MERGE 写入 {result['wal_bytes']} 字节并确认")
    m = result["merge"]
    check(m["front_shift_no"] == "H01" and m["back_shift_no"] == "H02",
          "合并对象恰好是误分界两侧 H01/H02")
    check(m["merged_output"] == 25, f"合并产量 {m['merged_output']} == 20+5=25")

    q1 = restarted.shift_view("H01")
    q2 = restarted.shift_view("H02")
    check(q1["merged_output"] == 25 and q2["merged_output"] == 25,
          "用两张原班单号 H01/H02 都查到合并产量 25")
    check(q1["前班号"] == "H00" and q2["前班号"] == "H01",
          "两张原班单号都能查到各自前班号")
    check(q1["merge"] is not None and q2["merge"] is not None, "两张单都带合并记录")
    check(restarted.shift_view("H00")["merged_output"] == 10, "H00 产量照旧 10")
    check(restarted.shift_view("H03")["merged_output"] == 7, "H03（之后正常换班）产量照旧 7")

    # 重复撤销：幂等、0 字节、不加数
    writes_before = len(restarted.write_log)
    again = restarted.undo_accidental_change("H02")
    check(again["idempotent"] and again["wal_bytes"] == 0, "重复撤销幂等且 WAL 写入 0 字节")
    check(len(restarted.write_log) == writes_before, "重复撤销未新增写入流水")
    check(restarted.state["merges"].__len__() == 1, "合并记录仍只有 1 条")
    check(restarted.shift_view("H01")["merged_output"] == 25, "重复撤销后合并产量仍是 25（未加数）")

    # —— 已确认的合并再重启仍有效 ——
    restarted.wal.close()
    persisted = Store(data_dir)
    pv2 = persisted.shift_view("H02")
    pv1 = persisted.shift_view("H01")
    check(len(persisted.state["merges"]) == 1, "再次重启后合并记录仍在（已确认合并有效）")
    check(pv1["merged_output"] == 25 and pv2["merged_output"] == 25,
          "重启后 H01/H02 合并产量仍为 25")
    check(persisted.recovery.valid_frames >= 10,
          f"重启回放有效帧 {persisted.recovery.valid_frames}（含 MERGE）")
    persisted.wal.close()


def test_concurrency(tmp: str) -> None:
    section("3. 并发报数与换班：按落盘顺序归班，每笔只计一班")
    data_dir = os.path.join(tmp, "conc")
    store = Store(data_dir)
    store.open_shift("C0")

    errors: list[BaseException] = []
    report_calls = 0
    report_lock = threading.Lock()

    def report_worker() -> None:
        nonlocal report_calls
        try:
            for _ in range(20):
                r = store.report(1)
                with report_lock:
                    report_calls += 1
                assert r["shift_no"] in store.state["shifts"]
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    def change_worker(i: int) -> None:
        try:
            store.change_shift(f"CCH{i:02d}")
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    threads = [threading.Thread(target=report_worker) for _ in range(10)]
    threads += [threading.Thread(target=change_worker, args=(i,)) for i in range(5)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=60)
    check(not errors, f"并发线程无异常（{len(errors)} 个错误）")
    check(report_calls == 200, f"200 笔报件全部成功（实际 {report_calls}）")
    check(len(store.state["boundaries"]) == 5, f"5 次换班全部落盘（实际 {len(store.state['boundaries'])}）")

    total = sum(s["total"] for s in store.state["shifts"].values())
    entries = sum(len(s["pieces"]) for s in store.state["shifts"].values())
    check(total == 200, f"各班产量合计 {total} == 200（无丢失/重复）")
    check(entries == 200, f"计件条目 {entries} == 200（每笔只计入一班）")

    # 落盘顺序一致性：每条 PIECE 归属的班都存在；重启回放后结果相同
    store.wal.close()
    reloaded = Store(data_dir)
    total2 = sum(s["total"] for s in reloaded.state["shifts"].values())
    entries2 = sum(len(s["pieces"]) for s in reloaded.state["shifts"].values())
    check(total2 == 200 and entries2 == 200, f"重启回放后合计 {total2} / 条目 {entries2} 仍为 200")
    check(len(reloaded.state["boundaries"]) == 5, "重启后 5 条换班分界都在")
    reloaded.wal.close()


def test_validation(tmp: str) -> None:
    section("4. 入参与撤销目标校验")
    store = Store(os.path.join(tmp, "val"))
    store.open_shift("V0")
    store.report(3)
    try:
        store.report(0)
        check(False, "qty=0 应被拒绝")
    except StoreError:
        check(True, "qty=0 被拒绝")
    try:
        store.change_shift("V0")
        check(False, "换班到已存在班号应被拒绝")
    except Conflict:
        check(True, "重复班号换班被拒绝")
    try:
        store.undo_accidental_change("V0")
        check(False, "对首班执行撤销应报错")
    except Conflict:
        check(True, "对开班首班撤销被拒绝（需填误开的新班号）")
    try:
        store.undo_accidental_change("NOPE")
        check(False, "对不存在班号撤销应 404")
    except NotFound:
        check(True, "不存在班号返回 NotFound")
    store.wal.close()


# ---------------------------------------------------------------------------
# 5. 离线补报
# ---------------------------------------------------------------------------
def _bf(station: str, serial: str, shift_no: str, qty: int, line: int = 1) -> dict:
    return {"line": line, "station": station, "serial": serial,
            "shift_no": shift_no, "qty": qty}


def test_backfill_to_merged_shift(tmp: str) -> None:
    section("5. 离线补报补回原班；原班已并入前班时合并产量随之更新")
    data_dir = os.path.join(tmp, "bf-merge")
    store = Store(data_dir)
    store.open_shift("B00")
    store.report(10)
    store.change_shift("B01")
    store.report(20)                       # B01 直接 20
    store.change_shift("B02")              # 误开
    store.report(5)                        # B02 直接 5
    store.change_shift("B03")
    store.report(7)

    # 在 B02 仍为普通班时报补 5；随后撤销 B01->B02 的误换班。
    first = store.backfill([
        _bf("W1", "A1", "B02", 4, 2),
        _bf("W2", "B1", "B02", 3, 3),
    ], source="upload-1.csv")
    check(first["rows_new"] == 2 and first["total_qty"] == 7,
          f"首次补报 2 行新增共 7 件（实际 {first['rows_new']} / {first['total_qty']}）")
    check(first["wal_bytes"] > 0 and first["fsync"], "BACKFILL 已写 WAL 并 fsync")
    check(store.shift_view("B02")["own_output"] == 12,
          f"B02 直接产量 5+7=12（实际 {store.shift_view('B02')['own_output']}）")
    check(store.shift_view("B00")["own_output"] == 10, "其他班 B00 未受影响 = 10")
    check(store.state["active"] == "B03", "补报期间当前班仍是 B03")

    # 撤销：补报的 7 件仍是 B02 的直接产量，合并产量随之更新。
    und = store.undo_accidental_change("B02")
    check(und["merge"]["merged_output"] == 20 + 12,
          f"合并产量 20+12=32（实际 {und['merge']['merged_output']}）")
    for no in ("B01", "B02"):
        v = store.shift_view(no)
        check(v["merged_output"] == 32, f"{no} 查到的合并产量更新为 32")
    check(store.shift_view("B02")["own_output"] == 12, "撤销后 B02 直接产量仍是 12（补报未丢）")

    # 撤销之后继续补报原班 B02：仍计入 B02 的直接产量，合并产量同步更新。
    late = store.backfill([_bf("W3", "C1", "B02", 6, 2)])
    check(late["rows_new"] == 1 and late["total_qty"] == 6, "撤销后补报 1 行 6 件")
    check(store.shift_view("B02")["own_output"] == 18,
          "B02 直接产量 12+6=18（补报始终计入原班）")
    check(store.shift_view("B01")["merged_output"] == 38 and
          store.shift_view("B02")["merged_output"] == 38,
          f"两张班单合并产量随之更新为 20+18=38"
          f"（实际 {store.shift_view('B01')['merged_output']}）")
    check(store.shift_view("B00")["merged_output"] == 10 and
          store.shift_view("B03")["merged_output"] == 7,
          "分界之外的两张班单产量原样不动")

    # 重启后补报结果与合并都还在。
    store.wal.close()
    re = Store(data_dir)
    check(re.shift_view("B02")["own_output"] == 18, "重启后 B02 直接产量仍为 18")
    check(re.shift_view("B01")["merged_output"] == 38, "重启后合并产量仍为 38")
    check(len(re.state["backfills"]) == 2 and len(re.state["backfill_index"]) == 3,
          "重启回放 2 条补报 / 3 条身份")
    re.wal.close()


def test_backfill_dedup_and_reject(tmp: str) -> None:
    section("6. 补报去重（重传 / 同一清单重复）与问题行整份退回")
    data_dir = os.path.join(tmp, "bf-dedup")
    store = Store(data_dir)
    store.open_shift("D0")
    store.report(10)
    store.change_shift("D1")
    store.report(5)

    rows = [_bf("W1", "S1", "D0", 4, 2), _bf("W2", "S2", "D1", 6, 3)]
    first = store.backfill(rows)
    check(first["rows_new"] == 2 and first["total_qty"] == 10, "首次补报 2 行 10 件")

    # 整份重传：全部已入账，0 字节、0 新增。
    again = store.backfill(rows)
    check(again["idempotent"] and again["wal_bytes"] == 0, "重传整份幂等：0 字节")
    check(again["rows_new"] == 0 and again["rows_already"] == 2, "重传全部识别为已入账")
    check(all(r["status"] == "already" for r in again["rows"]), "逐行标记为已入账")
    check(store.shift_view("D0")["own_output"] == 14 and store.shift_view("D1")["own_output"] == 11,
          "重传未重复加数（D0=14 / D1=11）")

    # 部分重传 + 部分新增：新增只加新行的件数。
    mixed = store.backfill([_bf("W1", "S1", "D0", 4, 2), _bf("W3", "S3", "D1", 2, 3)])
    check(mixed["rows_new"] == 1 and mixed["rows_already"] == 1 and mixed["total_qty"] == 2,
          "部分重叠：只新增 1 行 2 件，重叠行未再计")
    check(mixed["rows"][0]["status"] == "already" and mixed["rows"][1]["status"] == "new",
          "页面逐行区分：第 1 行已入账、第 2 行新增")
    check(store.shift_view("D1")["own_output"] == 13, "D1 直接产量 5+6+2=13")

    # 同一清单内重复且内容一致 → 只计一次。
    dup_ok = store.backfill([_bf("W4", "S4", "D0", 3, 2), _bf("W4", "S4", "D0", 3, 3)])
    check(dup_ok["rows_new"] == 1 and dup_ok["total_qty"] == 3,
          "清单内同身份同内容只保留一行（+3 件）")

    # 同一身份内容冲突（清单内）→ 整份退回，指出具体行。
    before = store.shift_view("D0")["own_output"]
    try:
        store.backfill([_bf("W5", "X1", "D0", 1, 2), _bf("W5", "X1", "D1", 1, 3)])
        check(False, "清单内身份冲突应被拒绝")
    except BackfillRejected as exc:
        check(exc.rows and exc.rows[0]["line"] == 3,
              f"身份冲突整份退回，问题行 line={exc.rows[0]['line'] if exc.rows else None}")
        check("不同班号或件数" in exc.rows[0]["message"], "问题行说明给出冲突原因")
    check(store.shift_view("D0")["own_output"] == before, "退回后 D0 产量未变")

    # 与已入账身份冲突（跨清单：重传时改了班号/件数）→ 整份退回。
    before_d0, before_d1 = store.shift_view("D0")["own_output"], store.shift_view("D1")["own_output"]
    try:
        store.backfill([_bf("W1", "S1", "D1", 4, 2)])
        check(False, "已入账身份改班号应被拒绝")
    except BackfillRejected as exc:
        check(exc.rows[0]["line"] == 2 and "已入账为" in exc.rows[0]["message"],
              "跨清单冲突：指出该行已入账的班号/件数")
    check(store.shift_view("D0")["own_output"] == before_d0 and
          store.shift_view("D1")["own_output"] == before_d1,
          "冲突退回后两张班产量均未变")

    # 未知班号 → 整份退回，其他合法行也不写入。
    writes_before = len(store.write_log)
    try:
        store.backfill([_bf("W6", "Y1", "D0", 2, 2), _bf("W7", "Y2", "NOPE", 5, 3)])
        check(False, "未知班号应被拒绝")
    except BackfillRejected as exc:
        check(exc.rows[0]["line"] == 3 and "未知班号" in exc.rows[0]["message"],
              "未知班号：只指出问题行 line=3")
    check(store.shift_view("D0")["own_output"] == before_d0, "未知班号整份退回，合法行也未写入")
    check(len(store.write_log) == writes_before,
          f"整份退回不写 WAL（写入流水仍为 {writes_before}，实际 {len(store.write_log)}）")
    store.wal.close()


def test_backfill_concurrent_overlap(tmp: str) -> None:
    section("7. 两份清单并发提交：重叠记录只计一次")
    data_dir = os.path.join(tmp, "bf-conc")
    store = Store(data_dir)
    store.open_shift("K0")
    store.report(0 + 1)  # 保证开班后有一笔
    store.change_shift("K1")

    # 两份清单各 40 行，重叠 20 行；每行件数不同以便核对总量。
    list_a = [_bf(f"WA{i % 5}", f"SA{i}", "K1" if i < 20 else "K0", 1, i + 2) for i in range(40)]
    list_b = list_a[20:] + [_bf(f"WB{i}", f"SB{i}", "K1", 2, i + 2) for i in range(20)]

    results, errors = [], []

    def submit(rows):
        try:
            results.append(store.backfill(rows))
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    t1 = threading.Thread(target=submit, args=(list_a,))
    t2 = threading.Thread(target=submit, args=(list_b,))
    t1.start(); t2.start(); t1.join(30); t2.join(30)
    check(not errors, f"并发补报无异常（{len(errors)} 个错误）")

    # 身份唯一集合 = A 的 40 行 + B 独有的 20 行 = 60 条；重叠 20 条只计一次。
    idx = store.state["backfill_index"]
    check(len(idx) == 60, f"已入账身份恰好 60 条（实际 {len(idx)}）")
    from collections import Counter
    per_shift = Counter(v["shift_no"] for v in idx.values())
    expected_k0 = sum(1 for r in list_a if r["shift_no"] == "K0")
    check(per_shift["K0"] == expected_k0,
          f"K0 补报身份 {per_shift['K0']} == {expected_k0}（重叠未重复）")
    # K0 直接产量 = 1 笔正常报件 + K0 的补报身份各 1 件。
    check(store.shift_view("K0")["own_output"] == 1 + expected_k0,
          f"K0 直接产量 {store.shift_view('K0')['own_output']} == 1+{expected_k0}")
    # K1 直接产量 = A 中 20 条 K1 身份（各 1 件）+ B 独有的 20 条（各 2 件）。
    check(store.shift_view("K1")["own_output"] == 20 * 1 + 20 * 2,
          f"K1 直接产量 {store.shift_view('K1')['own_output']} == 20+40=60"
          f"（唯一身份 {per_shift['K1']} 条，重叠未重复）")

    n_new = sum(r["rows_new"] for r in results)
    n_already = sum(r["rows_already"] for r in results)
    check(n_new == 60, f"两份清单合计新增行 60（实际 {n_new}）")
    check(n_already == 20, f"合计识别已入账 20（重叠那批；实际 {n_already}）")

    # 重启后数量与身份一致。
    store.wal.close()
    re = Store(data_dir)
    check(len(re.state["backfill_index"]) == 60, "重启后身份仍为 60 条")
    check(re.shift_view("K0")["own_output"] == 1 + expected_k0, "重启后 K0 产量一致")
    re.wal.close()


def test_backfill_half_write_crash(tmp: str) -> None:
    section("8. 补报途中强退：本次新增要么全在、要么全无；重传识别已入账")
    data_dir = os.path.join(tmp, "bf-crash")
    store = Store(data_dir, fault_injection=True)
    store.open_shift("P0")
    store.report(10)
    store.change_shift("P1")
    store.report(5)

    booked = store.backfill([_bf("W1", "A1", "P0", 4, 2)])
    check(booked["rows_new"] == 1, "先入账 1 行（重启后应可识别）")
    check(store.shift_view("P0")["own_output"] == 14, "P0 直接产量 10+4=14")

    # 本次拟新增 2 行；构造与真实补报完全一致，但只写半帧。
    pending = [_bf("W2", "B1", "P1", 2, 2), _bf("W3", "C1", "P1", 3, 3)]
    boundary_seq = store.state["seq"]
    normalized = store._prepare_backfill_rows(pending)
    with store.lock:
        plan = store._plan_backfill(normalized)
        rec = store._backfill_record(plan, "half-write")
    frame = encode_frame(rec)
    half = min(len(frame) - 1, max(16, len(frame) // 2))
    written = store.wal.write_raw_prefix(frame[:half])
    check(0 < written < len(frame), f"半帧写入 {written}/{len(frame)} 字节")
    check(store.state["seq"] == boundary_seq, "半帧未 apply，内存序号未前进")
    store.wal.close()  # 模拟进程消失

    re = Store(data_dir, fault_injection=True)
    rec_stats = re.recovery
    check(rec_stats.truncated and rec_stats.tail_truncated_bytes > 0,
          f"重启截断半写尾部 {rec_stats.tail_truncated_bytes} 字节")
    check(len(re.state["backfills"]) == 1, "半写 BACKFILL 未生效：补报批次仍只有先前 1 条")
    check(len(re.state["backfill_index"]) == 1, "半写新增身份 0 条生效（全无）")
    check(re.shift_view("P1")["own_output"] == 5, "P1 产量未变（仍为 5，半写未加数）")
    check(re.shift_view("P0")["own_output"] == 14, "先前已确认补报 P0=14 仍有效")

    # 重传同一份清单（含已入账的 A1 与半写前未落盘的 B1/C1）：识别已入账，新增全在。
    retry = re.backfill([
        _bf("W1", "A1", "P0", 4, 2),
        _bf("W2", "B1", "P1", 2, 3),
        _bf("W3", "C1", "P1", 3, 4),
    ])
    check(retry["rows_new"] == 2 and retry["rows_already"] == 1,
          f"重传识别 1 行已入账、2 行新增（实际 {retry['rows_new']}/{retry['rows_already']}）")
    check(retry["total_qty"] == 5, f"只新增 2+3=5 件（实际 {retry['total_qty']}）")
    check(re.shift_view("P1")["own_output"] == 10, "重传后 P1 直接产量 5+5=10")
    check(re.shift_view("P0")["own_output"] == 14, "P0 仍为 14（已入账行未再计）")

    # 再次重启：重传完整帧生效且不重复。
    re.wal.close()
    re2 = Store(data_dir)
    check(len(re2.state["backfill_index"]) == 3, "再次重启身份仍为 3 条（不重复）")
    check(re2.shift_view("P1")["own_output"] == 10, "再次重启 P1 仍为 10")
    re2.wal.close()


def test_csv_parser(tmp: str) -> None:
    section("9. CSV 解析：表头/无表头、GBK、空行、问题行行号")
    text = "工位号,工位内流水号,原班号,件数\nW1,A1,S0,4\n\nW2,B1,S1,6\n"
    rows, errors = parse_csv(text)
    check(not errors, f"正常 CSV 无解析错误（{errors}）")
    check(len(rows) == 2 and rows[0]["line"] == 2 and rows[1]["line"] == 4,
          f"两行数据、行号 2/4（实际 {[(r['line']) for r in rows]}）")
    check(rows[0]["station"] == "W1" and rows[0]["qty"] == "4", "列值按列名取值")

    rows2, errors2 = parse_csv("W9,Z9,S2,7\n")
    check(len(rows2) == 1 and not errors2 and rows2[0]["shift_no"] == "S2",
          "无表头时按 工位号、流水号、原班号、件数 顺序解析")

    rows3, errors3 = parse_csv("工位号,工位内流水号,原班号\nW1,A1,S0\n")
    check(not rows3 and errors3 and errors3[0]["line"] == 1,
          "表头缺列：不把表头当数据，并给出行号")

    rows4, errors4 = parse_csv("工位号,流水号,班号,件数\nW1,A1,S0\n")
    check(not rows4 and errors4 and errors4[0]["line"] == 2,
          "数据行列数不足：指出 line=2")

    # 英文表头
    rows5, errors5 = parse_csv("station,serial,shift_no,qty\nW1,A1,S0,4\n")
    check(len(rows5) == 1 and not errors5 and rows5[0]["shift_no"] == "S0", "英文表头可识别")

    # GBK 编码
    from app.csv_backfill import decode_bytes
    gbk = "工位号,工位内流水号,原班号,件数\nW1,A1,S0,4\n".encode("gb18030")
    decoded = decode_bytes(gbk)
    rows6, _ = parse_csv(decoded)
    check(len(rows6) == 1 and rows6[0]["station"] == "W1", "GB18030 编码 CSV 可解码")


def test_backfill_does_not_block_line(tmp: str) -> None:
    section("10. 核对清单期间：其他工位仍可报件、值班员仍可换班")
    data_dir = os.path.join(tmp, "bf-parallel")
    store = Store(data_dir)
    store.open_shift("R0")

    # 一份较大的清单；解析与字段校验在锁外完成，慢解析不会卡住产线。
    big = [_bf(f"W{i % 10}", f"S{i}", "R0", 1, i + 2) for i in range(2000)]
    gate = threading.Event()
    done = threading.Event()
    parse_seconds = {"value": 0.0}

    def prepare_and_submit():
        import time as _time
        t0 = _time.monotonic()
        normalized = store._prepare_backfill_rows(big)   # 锁外
        parse_seconds["value"] = _time.monotonic() - t0
        gate.set()                                     # 允许产线线程开始
        store.backfill(big)
        done.set()

    reports = []
    changes = []
    errors: list[BaseException] = []

    def line_worker():
        try:
            gate.wait(5)
            for i in range(30):
                reports.append(store.report(1))
                if i == 10:
                    changes.append(store.change_shift("R1"))
                if i == 20:
                    changes.append(store.change_shift("R2"))
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    t_bf = threading.Thread(target=prepare_and_submit)
    t_line = threading.Thread(target=line_worker)
    t_bf.start(); t_line.start()
    t_bf.join(60); t_line.join(60)

    check(not errors, f"产线线程无异常（{len(errors)} 个错误）")
    check(len(reports) == 30, f"核对清单期间完成 30 笔报件（实际 {len(reports)}）")
    check(len(changes) == 2, f"核对清单期间完成 2 次换班（实际 {len(changes)}）")
    check(store.state["active"] == "R2", "换班后当前班为 R2")
    # 报件按落盘顺序归班：第 0..10 笔归 R0（11 笔），第 11..20 笔归 R1（10 笔），
    # 第 21..29 笔归 R2（9 笔）；补报 2000 件全部计入原班 R0。
    check(store.shift_view("R0")["own_output"] == 2000 + 11,
          f"R0 = 补报 2000 件 + 换班前 11 笔报件（实际 {store.shift_view('R0')['own_output']}）")
    check(store.shift_view("R1")["own_output"] == 10, "R1 = 换班间隙 10 笔")
    check(store.shift_view("R2")["own_output"] == 9, "R2 = 最后 9 笔")
    check(parse_seconds["value"] > 0, f"锁外解析耗时 {parse_seconds['value']:.3f}s（未持锁）")
    store.wal.close()


def main() -> int:
    tmp = tempfile.mkdtemp(prefix="piece-wal-check-")
    print(f"临时数据目录: {tmp}")
    try:
        test_wal_roundtrip(tmp)
        test_half_write_crash_and_undo(tmp)
        test_concurrency(tmp)
        test_validation(tmp)
        test_backfill_to_merged_shift(tmp)
        test_backfill_dedup_and_reject(tmp)
        test_backfill_concurrent_overlap(tmp)
        test_backfill_half_write_crash(tmp)
        test_csv_parser(tmp)
        test_backfill_does_not_block_line(tmp)
    except Exception:  # noqa: BLE001
        print("\n核心核对脚本自身异常：")
        traceback.print_exc()
        return 2

    print(f"\n{'='*60}")
    print(f"核对项 {CHECKS} 条，失败 {len(FAILURES)} 条")
    if FAILURES:
        for f in FAILURES:
            print("  - " + f)
        print("CORE CHECKS FAILED")
        return 1
    print("CORE CHECKS PASSED")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
