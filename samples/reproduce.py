#!/usr/bin/env python3
"""本地样例复现脚本（仅用 Python 标准库）。

两种用法：

1) 本机一键端到端（自动启动 Flask、制造半写强退、挂同一数据卷重启、再重启验证合并持久）：
     python3 samples/reproduce.py local [--workdir .sample-run] [--port 8000]
   建议用装有 Flask 的解释器运行，例如：
     .venv/bin/python samples/reproduce.py local

2) 驱动 Docker Compose 栈的分步阶段（由 samples/docker_demo.sh 编排）：
     python3 samples/reproduce.py scenario-a          --base-url http://127.0.0.1:8000
     python3 samples/reproduce.py scenario-b-seed     --base-url http://127.0.0.1:8000
     #   docker compose restart app
     python3 samples/reproduce.py scenario-b-verify   --base-url http://127.0.0.1:8000
     #   docker compose restart app
     python3 samples/reproduce.py scenario-b-persist  --base-url http://127.0.0.1:8000
     python3 samples/reproduce.py scenario-c          --base-url http://127.0.0.1:8000
     python3 samples/reproduce.py scenario-c-seed     --base-url http://127.0.0.1:8000
     #   docker compose restart app
     python3 samples/reproduce.py scenario-c-verify   --base-url http://127.0.0.1:8000

三个复现故事：
  A. 误点换班把 S01 在产产量拆到 S02，之后又正常换班到 S03；
     按误开班号 S02 撤销，只合并 S01/S02；S00（更早班）与 S03（之后班）照旧；
     S01、S02 两个原班单号都能查到前班号与合并产量；重复撤销幂等。
  B. 同样的误分界 T01->T02 上，撤销 MERGE 只写半笔即 SIGKILL；
     挂原卷重启后仍是 T01/T02 两班、已确认计件一笔不少、可再次撤销；
     完整合并在再次重启后仍然有效；页面/API 能读到启动恢复字节数与截断字节数。
  C. 工位断网后由值班员上传 CSV 把离线产量补回原班：补报计入原班直接产量，
     原班已并入前班时两张班单的合并产量随之更新；重叠清单只计一次；
     问题行整份退回；补报半写强退后本次新增要么全在要么全无，重传识别已入账。
"""

from __future__ import annotations

import argparse
import http.client
import json
import os
import shutil
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


class ApiError(RuntimeError):
    def __init__(self, status: int, payload: dict):
        self.status = status
        self.payload = payload
        msg = (payload.get("error") or {}).get("message") if isinstance(payload, dict) else None
        super().__init__(f"HTTP {status}: {msg or payload}")


class ServerUnreachable(RuntimeError):
    pass


class Client:
    def __init__(self, base_url: str, timeout: float = 20.0):
        self.base = base_url.rstrip("/")
        self.timeout = timeout

    def request(self, method: str, path: str, body: dict | None = None,
               timeout: float | None = None):
        url = self.base + path
        data = None
        headers = {}
        if body is not None:
            data = json.dumps(body, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json; charset=utf-8"
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout or self.timeout) as resp:
                raw = resp.read()
                return json.loads(raw.decode("utf-8")) if raw else {}
        except urllib.error.HTTPError as exc:
            raw = exc.read().decode("utf-8", "replace")
            try:
                payload = json.loads(raw)
            except json.JSONDecodeError:
                payload = {"error": {"message": raw[:500]}}
            raise ApiError(exc.code, payload) from exc
        except (urllib.error.URLError, ConnectionError, http.client.HTTPException,
                OSError) as exc:
            raise ServerUnreachable(str(exc)) from exc

    def get(self, path: str, timeout: float | None = None):
        return self.request("GET", path, timeout=timeout)

    def post(self, path: str, body: dict | None = None, timeout: float | None = None):
        return self.request("POST", path, body or {}, timeout=timeout)

    def post_csv(self, path: str, csv_text: str, timeout: float | None = None):
        """以 text/csv 请求体上传清单。"""
        url = self.base + path
        req = urllib.request.Request(
            url, data=csv_text.encode("utf-8"),
            headers={"Content-Type": "text/csv; charset=utf-8"}, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=timeout or self.timeout) as resp:
                raw = resp.read()
                return json.loads(raw.decode("utf-8")) if raw else {}
        except urllib.error.HTTPError as exc:
            raw = exc.read().decode("utf-8", "replace")
            try:
                payload = json.loads(raw)
            except json.JSONDecodeError:
                payload = {"error": {"message": raw[:500]}}
            raise ApiError(exc.code, payload) from exc
        except (urllib.error.URLError, ConnectionError, http.client.HTTPException,
                OSError) as exc:
            raise ServerUnreachable(str(exc)) from exc

    def post_multipart_csv(self, path: str, filename: str, csv_text: str,
                           timeout: float | None = None):
        """以 multipart 文件上传 CSV（模拟值班员在网页选择文件）。"""
        boundary = "----piece" + uuid.uuid4().hex
        body = (
            f"--{boundary}\r\n"
            f'Content-Disposition: form-data; name="file"; filename="{filename}"\r\n'
            "Content-Type: text/csv\r\n\r\n"
            f"{csv_text}\r\n"
            f"--{boundary}--\r\n"
        ).encode("utf-8")
        url = self.base + path
        req = urllib.request.Request(
            url, data=body,
            headers={"Content-Type": f"multipart/form-data; boundary={boundary}"},
            method="POST")
        try:
            with urllib.request.urlopen(req, timeout=timeout or self.timeout) as resp:
                raw = resp.read()
                return json.loads(raw.decode("utf-8")) if raw else {}
        except urllib.error.HTTPError as exc:
            raw = exc.read().decode("utf-8", "replace")
            try:
                payload = json.loads(raw)
            except json.JSONDecodeError:
                payload = {"error": {"message": raw[:500]}}
            raise ApiError(exc.code, payload) from exc
        except (urllib.error.URLError, ConnectionError, http.client.HTTPException,
                OSError) as exc:
            raise ServerUnreachable(str(exc)) from exc


class Reporter:
    def __init__(self, title: str):
        self.title = title
        self.checks = 0
        self.failures: list[str] = []
        print(f"\n{'─' * 72}\n■ {title}\n{'─' * 72}")

    def check(self, cond: bool, msg: str) -> bool:
        self.checks += 1
        if cond:
            print(f"  [PASS] {msg}")
        else:
            self.failures.append(msg)
            print(f"  [FAIL] {msg}")
        return bool(cond)

    def line(self, msg: str) -> None:
        print(f"         {msg}")

    def finish(self) -> bool:
        print(f"  → 核对 {self.checks} 项，失败 {len(self.failures)} 项")
        return not self.failures


def bytes_note(resp: dict) -> str:
    return f"WAL 实际写入 {resp.get('wal_bytes')} 字节" + \
           ("（幂等未写入）" if resp.get("wal_bytes") == 0 else "（已 fsync 确认）")


# ---------------------------------------------------------------------------
# 阶段 A：误开 + 之后正常换班 + 按误开班号撤销 + 双单号查询 + 重复撤销
# ---------------------------------------------------------------------------
def phase_a(c: Client, r: Reporter) -> None:
    r.line("造数：S00(更早正常班,10) → 正常换班 S01 → 报 12+8=20")
    r.line("      → 【误点换班】S02 → 报 5 → 【之后正常换班】S03 → 报 7")

    resp = c.post("/api/open", {"shift_no": "S00", "note": "更早的正常班"})
    r.check(resp.get("ok") and resp["wal_bytes"] > 0, f"开首班 S00 已落盘：{bytes_note(resp)}")

    resp = c.post("/api/report", {"qty": 10, "ref": "base-shift"})
    r.check(resp["shift_no"] == "S00" and resp["wal_bytes"] > 0,
            f"报件 10 归班 {resp['shift_no']}：{bytes_note(resp)}")

    resp = c.post("/api/change", {"new_shift_no": "S01", "note": "正常换班"})
    r.check(resp["from_shift"] == "S00" and resp["to_shift"] == "S01",
            f"正常换班 S00→S01：{bytes_note(resp)}")

    resp = c.post("/api/report", {"qty": 12})
    r.check(resp["shift_no"] == "S01", f"报件 12 按落盘顺序归入 {resp['shift_no']}：{bytes_note(resp)}")
    resp = c.post("/api/report", {"qty": 8})
    r.check(resp["shift_no"] == "S01" and resp["shift_own_output"] == 20,
            f"报件 8 后 S01 直接产量 {resp['shift_own_output']}：{bytes_note(resp)}")

    resp = c.post("/api/change", {"new_shift_no": "S02", "note": "值班员误点换班"})
    r.check(resp["from_shift"] == "S01" and resp["to_shift"] == "S02",
            f"【误开】换班 S01→S02，分界 {resp['boundary_id']}：{bytes_note(resp)}")

    resp = c.post("/api/report", {"qty": 5})
    r.check(resp["shift_no"] == "S02", f"误开后报件 5 归入新班 S02：{bytes_note(resp)}")

    resp = c.post("/api/change", {"new_shift_no": "S03", "note": "之后的正常换班"})
    r.check(resp["from_shift"] == "S02" and resp["to_shift"] == "S03",
            f"之后正常换班 S02→S03（不影响待撤销分界）：{bytes_note(resp)}")

    resp = c.post("/api/report", {"qty": 7})
    r.check(resp["shift_no"] == "S03", f"报件 7 归入当前班 S03：{bytes_note(resp)}")

    q01 = c.get("/api/shifts/S01")["shift"]
    q02 = c.get("/api/shifts/S02")["shift"]
    q00 = c.get("/api/shifts/S00")["shift"]
    q03 = c.get("/api/shifts/S03")["shift"]
    r.check(q02["前班号"] == "S01", f"撤销前查误开班 S02 的前班号 = {q02['前班号']}（应 S01）")
    r.check(q01["前班号"] == "S00", f"撤销前查原班 S01 的前班号 = {q01['前班号']}（应 S00）")
    r.check(q01["本班直接产量"] == 20 and q02["本班直接产量"] == 5,
            f"撤销前两单各自产量 S01={q01['本班直接产量']} / S02={q02['本班直接产量']}")

    print("\n  -- 按误开的班号 S02 撤销那次换班 --")
    und = c.post("/api/undo", {"shift_no": "S02"})
    r.check(und.get("ok") and not und.get("idempotent"), "撤销请求确认成功（首次合并）")
    r.check(und["wal_bytes"] > 0, f"MERGE 记录确认写入：{bytes_note(und)}")
    m = und["merge"]
    r.check((m["front_shift_no"], m["back_shift_no"]) == ("S01", "S02"),
            f"只合并误分界两侧：{m['front_shift_no']} + {m['back_shift_no']}（未碰 S00/S03）")
    r.check(m["merged_output"] == 25, f"合并后产量 = {m['merged_output']}（20+5，应 25）")

    q01 = c.get("/api/shifts/S01")["shift"]
    q02 = c.get("/api/shifts/S02")["shift"]
    q00 = c.get("/api/shifts/S00")["shift"]
    q03 = c.get("/api/shifts/S03")["shift"]
    r.check(q01["合并后产量"] == 25, f"用原班单号 S01 查询：合并后产量 {q01['合并后产量']}（应 25）")
    r.check(q02["合并后产量"] == 25, f"用原班单号 S02 查询：合并后产量 {q02['合并后产量']}（应 25）")
    r.check(q01["前班号"] == "S00", f"S01 仍可查到前班号 {q01['前班号']}")
    r.check(q02["前班号"] == "S01", f"S02 仍可查到前班号 {q02['前班号']}")
    r.check(q01["merge"] is not None and q02["merge"] is not None, "两张原班单都挂同一合并记录")
    r.check(q00["合并后产量"] == 10, f"更早班 S00 产量照旧 = {q00['合并后产量']}（应 10）")
    r.check(q03["合并后产量"] == 7, f"之后正常班 S03 产量照旧 = {q03['合并后产量']}（应 7）")
    r.check(c.get("/api/stats")["active"] == "S03", "当前班仍是 S03，产线未被撤销操作打断")

    print("\n  -- 重复撤销 S02（模拟值班员重复点击）--")
    again = c.post("/api/undo", {"shift_no": "S02"})
    r.check(again.get("idempotent") is True, "重复撤销返回 idempotent=true")
    r.check(again["wal_bytes"] == 0, f"重复撤销不写 WAL：{bytes_note(again)}")
    stats = c.get("/api/stats")
    r.check(stats["merge_count"] == 1, f"合并记录仍为 1 条（实际 {stats['merge_count']}）")
    r.check(c.get("/api/shifts/S01")["shift"]["合并后产量"] == 25,
            "重复撤销后合并产量仍为 25（没有重复加数）")

    print("\n  -- 页面字节指标 --")
    rec = stats["recovery"]
    r.line(f"启动恢复读到字节数 = {rec['read_bytes']}（有效帧 {rec['valid_frames']}，"
           f"截断尾部 {rec['tail_truncated_bytes']} B）")
    r.line(f"最近一次确认写入 = {stats['write']['last_bytes']} B；"
           f"本进程累计写入 = {stats['write']['process_total_bytes']} B；"
           f"WAL 文件 = {stats['wal_size_bytes']} B")
    r.check(stats["write"]["last_bytes"] > 0, "统计接口报告了每次确认的实际写入字节")


# ---------------------------------------------------------------------------
# 阶段 B-1：造半写撤销场景并触发强退
# ---------------------------------------------------------------------------
def phase_b_seed(c: Client, r: Reporter) -> None:
    r.line("造数（全新卷）：T00=10 → T01=11+13=24 →【误开】T02=6 →【正常】T03=8；合计 48")
    c.post("/api/open", {"shift_no": "T00"})
    c.post("/api/report", {"qty": 10})
    c.post("/api/change", {"new_shift_no": "T01"})
    c.post("/api/report", {"qty": 11})
    c.post("/api/report", {"qty": 13})
    c.post("/api/change", {"new_shift_no": "T02", "note": "误点换班"})
    c.post("/api/report", {"qty": 6})
    c.post("/api/change", {"new_shift_no": "T03", "note": "之后正常换班"})
    c.post("/api/report", {"qty": 8})

    before = c.get("/api/stats")
    r.check(before["shift_count"] == 4 and before["merge_count"] == 0,
            f"崩溃前 4 个班单、0 合并（实际 shifts={before['shift_count']} merges={before['merge_count']}）")
    r.check(bool(before.get("fault_injection")), "服务已开启故障注入 FAULT_INJECTION=1")

    print("\n  -- 调用 /api/debug/crash-half-undo：半笔 MERGE 后 SIGKILL --")
    try:
        c.post("/api/debug/crash-half-undo", {"shift_no": "T02"}, timeout=10)
        r.check(False, "崩溃接口不应正常返回响应")
    except ServerUnreachable as exc:
        r.check(True, f"崩溃请求连接中断（预期）：{exc}")
    except ApiError as exc:
        r.check(False, f"崩溃接口返回了 HTTP {exc.status}（故障注入未启用？）：{exc}")

    deadline = time.time() + 10
    down = False
    while time.time() < deadline:
        try:
            c.get("/api/health", timeout=2)
        except ServerUnreachable:
            down = True
            break
        time.sleep(0.3)
    r.check(down, "强退后健康检查不可达（服务进程已退出，WAL 留下半笔帧）")


# ---------------------------------------------------------------------------
# 阶段 B-2：挂原卷重启后核对 + 重新撤销 + 幂等
# ---------------------------------------------------------------------------
def phase_b_verify(c: Client, r: Reporter) -> None:
    stats = c.get("/api/stats")
    rec = stats["recovery"]
    r.line(f"重启恢复：读到 {rec['read_bytes']} 字节，起始 WAL {rec['wal_size']} B，"
           f"有效帧 {rec['valid_frames']}，截断半写尾部 {rec['tail_truncated_bytes']} B")
    r.check(rec["read_bytes"] > 0, f"启动恢复读到字节数 > 0（{rec['read_bytes']}）")
    r.check(rec["tail_truncated_bytes"] > 0,
            f"半写撤销尾部被识别并截断（{rec['tail_truncated_bytes']} B）")
    r.check(rec["valid_frames"] == 9,
            f"回放 9 条已确认业务记录（实际 {rec['valid_frames']}；半笔 MERGE 不计入）")
    r.check(stats["merge_count"] == 0, "重启后仍无合并：原来 T01/T02 两班都在")
    r.check(stats["active"] == "T03", "当前班仍为 T03")

    t00 = c.get("/api/shifts/T00")["shift"]
    t01 = c.get("/api/shifts/T01")["shift"]
    t02 = c.get("/api/shifts/T02")["shift"]
    t03 = c.get("/api/shifts/T03")["shift"]
    r.check(t01["本班直接产量"] == 24, f"T01 原产量 {t01['本班直接产量']} == 24")
    r.check(t02["本班直接产量"] == 6, f"T02 原产量 {t02['本班直接产量']} == 6")
    total = sum(q["本班直接产量"] for q in (t00, t01, t02, t03))
    r.check(total == 48, f"已确认计件合计 {total} == 48，一笔不少")
    r.check(t01["前班号"] == "T00" and t02["前班号"] == "T01",
            "前班号链路完整：T01→T00，T02→T01")

    print("\n  -- 半写恢复后重新按 T02 撤销 --")
    und = c.post("/api/undo", {"shift_no": "T02"})
    r.check(und.get("ok") and not und.get("idempotent"), "重新撤销成功")
    r.check(und["wal_bytes"] > 0, f"完整 MERGE 已落盘：{bytes_note(und)}")
    m = und["merge"]
    r.check((m["front_shift_no"], m["back_shift_no"], m["merged_output"]) == ("T01", "T02", 30),
            f"合并 T01+T02 = {m['merged_output']}（应 30）")
    q1 = c.get("/api/shifts/T01")["shift"]
    q2 = c.get("/api/shifts/T02")["shift"]
    r.check(q1["合并后产量"] == 30 and q2["合并后产量"] == 30,
            "T01/T02 两个原班单号都查到合并产量 30")
    r.check(c.get("/api/shifts/T00")["shift"]["合并后产量"] == 10, "T00 照旧 10")
    r.check(c.get("/api/shifts/T03")["shift"]["合并后产量"] == 8, "T03 照旧 8")

    again = c.post("/api/undo", {"shift_no": "T02"})
    r.check(again["idempotent"] and again["wal_bytes"] == 0, "再次重复撤销幂等、0 写入、不加数")
    r.check(c.get("/api/stats")["merge_count"] == 1, "合并记录恰好 1 条")


# ---------------------------------------------------------------------------
# 阶段 B-3：再重启，已确认合并仍有效
# ---------------------------------------------------------------------------
def phase_b_persist(c: Client, r: Reporter) -> None:
    stats = c.get("/api/stats")
    rec = stats["recovery"]
    r.line(f"第二次重启恢复：读到 {rec['read_bytes']} 字节，有效帧 {rec['valid_frames']}")
    r.check(stats["merge_count"] == 1, f"已确认的合并重启后仍有效（merge_count={stats['merge_count']}）")
    r.check(rec["valid_frames"] == 10,
            f"WAL 回放 10 条记录（9 条业务 + 1 条 MERGE；实际 {rec['valid_frames']}）")
    q1 = c.get("/api/shifts/T01")["shift"]
    q2 = c.get("/api/shifts/T02")["shift"]
    r.check(q1["合并后产量"] == 30 and q2["合并后产量"] == 30,
            "重启后 T01/T02 合并产量仍为 30")
    r.check(q2["merge"] is not None and q2["merge"]["merge_id"] == q1["merge"]["merge_id"],
            "两张原班单号解析到同一条合并记录")
    r.check(c.get("/api/shifts/T03")["shift"]["合并后产量"] == 8, "T03 产量仍照旧 8")


# ---------------------------------------------------------------------------
# 阶段 C：离线补报（CSV 上传 / 问题行整份退回 / 重复与并发只计一次 /
#         原班已合并时合并产量更新 / 半写强退后的原子性与重传识别）
# ---------------------------------------------------------------------------
def phase_c(c: Client, r: Reporter, workdir: str) -> None:
    r.line("造数：S00=10 → 正常换班 S01=20 →【误开】S02=5 →【正常】S03=7")
    c.post("/api/open", {"shift_no": "S00"})
    c.post("/api/report", {"qty": 10})
    c.post("/api/change", {"new_shift_no": "S01"})
    c.post("/api/report", {"qty": 12})
    c.post("/api/report", {"qty": 8})
    c.post("/api/change", {"new_shift_no": "S02", "note": "误点换班"})
    c.post("/api/report", {"qty": 5})
    c.post("/api/change", {"new_shift_no": "S03"})
    c.post("/api/report", {"qty": 7})

    csv_path = os.path.join(workdir, "backfill.csv")
    csv_text = (
        "工位号,工位内流水号,原班号,件数\n"
        "W1,A0001,S02,4\n"
        "W2,B0001,S02,6\n"
        "W3,C0001,S01,9\n"
    )
    with open(csv_path, "w", encoding="utf-8") as fh:
        fh.write(csv_text)
    r.line(f"值班员上传 CSV：{csv_path}（3 行：S02 +4/+6、S01 +9）")

    resp = c.post_multipart_csv("/api/backfill", "backfill.csv", csv_text)
    r.check(resp.get("ok") and resp["rows_new"] == 3 and resp["rows_already"] == 0,
            f"上传 CSV：3 行全部为本次新增（实际 new={resp.get('rows_new')}）")
    r.check(resp["wal_bytes"] > 0, f"整份清单作为一条 BACKFILL 帧落盘：{bytes_note(resp)}")
    r.check(resp["total_qty"] == 19, f"本次新增 19 件（4+6+9）")
    r.check(all(row["status"] == "new" for row in resp["rows"]),
            "响应逐行标记为“本次新增”")

    s02 = c.get("/api/shifts/S02")["shift"]
    s01 = c.get("/api/shifts/S01")["shift"]
    r.check(s02["本班直接产量"] == 15 and s01["本班直接产量"] == 29,
            f"补报计入原班直接产量：S02={s02['本班直接产量']}（5+4+6），"
            f"S01={s01['本班直接产量']}（20+9）")
    r.check(c.get("/api/stats")["active"] == "S03", "补报期间当前班仍是 S03")

    print("\n  -- 重传同一份 CSV：已入账的记录只计一次 --")
    again = c.post_csv("/api/backfill", csv_text)
    r.check(again.get("idempotent") is True and again["wal_bytes"] == 0,
            f"整份重传幂等：{bytes_note(again)}")
    r.check(all(row["status"] == "already" for row in again["rows"]),
            "响应逐行标记为“已入账”")
    s02 = c.get("/api/shifts/S02")["shift"]
    r.check(s02["本班直接产量"] == 15, "重传未重复加数：S02 仍为 15")

    print("\n  -- 原班已并入前班后补报：合并产量随之更新 --")
    und = c.post("/api/undo", {"shift_no": "S02"})
    m = und["merge"]
    r.check(m["merged_output"] == 44,
            f"撤销 S01/S02 后合并产量 = 29+15=44（实际 {m['merged_output']}）")
    late_csv = "工位号,工位内流水号,原班号,件数\nW4,D0001,S02,5\n"
    late = c.post_csv("/api/backfill", late_csv)
    r.check(late["rows_new"] == 1 and late["total_qty"] == 5, "撤销后向原班 S02 补报 5 件")
    s01 = c.get("/api/shifts/S01")["shift"]
    s02 = c.get("/api/shifts/S02")["shift"]
    s03 = c.get("/api/shifts/S03")["shift"]
    s00 = c.get("/api/shifts/S00")["shift"]
    r.check(s02["本班直接产量"] == 20, f"S02 直接产量 15+5=20（实际 {s02['本班直接产量']}）")
    r.check(s01["合并后产量"] == 49 and s02["合并后产量"] == 49,
            f"两张班单合并产量随之更新为 29+20=49（实际 {s01['合并后产量']} / {s02['合并后产量']}）")
    r.check(s00["合并后产量"] == 10 and s03["合并后产量"] == 7,
            "分界之外 S00/S03 产量照旧")

    print("\n  -- 问题行：整份退回并在页面指出行号 --")
    bad_csv = (
        "工位号,工位内流水号,原班号,件数\n"
        "W5,E0001,S02,3\n"
        "W6,F0001,NOPE,7\n"
    )
    try:
        c.post_csv("/api/backfill", bad_csv)
        r.check(False, "未知班号的清单应被整份退回")
    except ApiError as exc:
        err = exc.payload.get("error") or {}
        rows = err.get("rows") or []
        r.check(exc.status == 400, f"退回状态码 400（实际 {exc.status}）")
        r.check(rows and rows[0].get("line") == 3 and "未知班号" in rows[0].get("message", ""),
                f"指出问题行 line={rows[0].get('line') if rows else None}：{rows[0].get('message') if rows else ''}")
    s02 = c.get("/api/shifts/S02")["shift"]
    r.check(s02["本班直接产量"] == 20, "退回后合法行 W5 也未写入（S02 仍为 20）")

    # 同一身份不同件数（跨清单）→ 整份退回
    conflict_csv = "工位号,工位内流水号,原班号,件数\nW1,A0001,S02,8\n"
    try:
        c.post_csv("/api/backfill", conflict_csv)
        r.check(False, "已入账身份改件数应被整份退回")
    except ApiError as exc:
        rows = (exc.payload.get("error") or {}).get("rows") or []
        r.check(rows and "已入账为" in rows[0].get("message", ""),
                "冲突行说明已入账的班号/件数")

    print("\n  -- 两份清单并发提交：重叠记录只计一次 --")
    overlap_a = "工位号,工位内流水号,原班号,件数\n"
    overlap_b = "工位号,工位内流水号,原班号,件数\n"
    for i in range(10):
        # 前 10 条两份清单完全重叠（同身份同内容）
        overlap_a += f"WD{i},{i},S02,2\n"
        overlap_b += f"WD{i},{i},S02,2\n"
    for i in range(10, 20):
        overlap_a += f"WD{i},{i},S02,2\n"
    for i in range(20, 30):
        overlap_b += f"WD{i},{i},S02,2\n"
    results: list[dict] = []
    errors: list[BaseException] = []
    import threading

    def send(text: str):
        try:
            results.append(c.post_csv("/api/backfill", text))
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    ta = threading.Thread(target=send, args=(overlap_a,))
    tb = threading.Thread(target=send, args=(overlap_b,))
    ta.start(); tb.start(); ta.join(30); tb.join(30)
    r.check(not errors, f"并发补报无异常（{len(errors)} 个错误）")
    n_new = sum(x["rows_new"] for x in results)
    n_already = sum(x["rows_already"] for x in results)
    # 两份清单共 40 行，其中 10 条重叠 → 30 条唯一身份，全部新增；重叠的 10 条被识别为已入账。
    r.check(n_new == 30 and n_already == 10,
            f"40 行提交中 30 条唯一身份新增 + 10 条重叠识别已入账（实际 new={n_new} already={n_already}）")
    s02 = c.get("/api/shifts/S02")["shift"]
    r.check(s02["本班直接产量"] == 20 + 30 * 2,
            f"重叠只计一次：S02 = 20 + 30 × 2 = 80（实际 {s02['本班直接产量']}）")
    r.check(c.get("/api/stats")["backfill_row_count"] == 3 + 1 + 30,
            "已入账身份恰好 34 条（首次 3 + 撤销后 1 + 并发唯一 30）")


def phase_c_seed(c: Client, r: Reporter) -> None:
    """为“补报半写强退”造数：先确认一条补报，再用半帧构造另一份补报并强退。"""
    r.line("造数（全新卷）：C0=10 → C1=5；先确认 1 行补报，再构造 2 行补报的半帧")
    c.post("/api/open", {"shift_no": "C0"})
    c.post("/api/report", {"qty": 10})
    c.post("/api/change", {"new_shift_no": "C1"})
    c.post("/api/report", {"qty": 5})

    booked = c.post_csv("/api/backfill", "工位号,工位内流水号,原班号,件数\nW1,A1,C0,4\n")
    r.check(booked["rows_new"] == 1 and booked["wal_bytes"] > 0, "先入账 1 行 4 件")
    before = c.get("/api/shifts/C0")["shift"]["本班直接产量"]
    r.check(before == 14, f"C0 直接产量 10+4=14（实际 {before}）")

    print("\n  -- 调用 /api/debug/crash-half-backfill：半帧 BACKFILL 后 SIGKILL --")
    pending = [
        {"line": 2, "station": "W2", "serial": "B1", "shift_no": "C1", "qty": 2},
        {"line": 3, "station": "W3", "serial": "C2", "shift_no": "C1", "qty": 3},
    ]
    try:
        c.post("/api/debug/crash-half-backfill",
               {"rows": pending, "source": "half-write.csv"}, timeout=10)
        r.check(False, "补报崩溃接口不应正常返回响应")
    except ServerUnreachable as exc:
        r.check(True, f"崩溃请求连接中断（预期）：{exc}")
    except ApiError as exc:
        r.check(False, f"崩溃接口返回了 HTTP {exc.status}：{exc}")

    deadline = time.time() + 10
    down = False
    while time.time() < deadline:
        try:
            c.get("/api/health", timeout=2)
        except ServerUnreachable:
            down = True
            break
        time.sleep(0.3)
    r.check(down, "强退后健康检查不可达（WAL 留下半笔 BACKFILL 帧）")


def phase_c_verify(c: Client, r: Reporter) -> None:
    """挂原卷重启后核对补报原子性，并重传同一清单识别已入账。"""
    stats = c.get("/api/stats")
    rec = stats["recovery"]
    r.line(f"重启恢复：读到 {rec['read_bytes']} 字节，有效帧 {rec['valid_frames']}，"
           f"截断半写尾部 {rec['tail_truncated_bytes']} B")
    r.check(rec["tail_truncated_bytes"] > 0,
            f"半写 BACKFILL 尾部被识别并截断（{rec['tail_truncated_bytes']} B）")
    r.check(stats["backfill_count"] == 1, f"半写补报未生效：补报批次仍为 1（实际 {stats['backfill_count']}）")
    r.check(stats["backfill_row_count"] == 1, "本次拟新增的 2 行一条都未生效（全无）")
    c0 = c.get("/api/shifts/C0")["shift"]
    c1 = c.get("/api/shifts/C1")["shift"]
    r.check(c0["本班直接产量"] == 14, f"C0 已确认补报仍有效 = 14（实际 {c0['本班直接产量']}）")
    r.check(c1["本班直接产量"] == 5, f"C1 未被半笔补报加数 = 5（实际 {c1['本班直接产量']}）")

    print("\n  -- 重传同一份清单：识别已入账，新增全在 --")
    retry = c.post_csv("/api/backfill",
                       "工位号,工位内流水号,原班号,件数\n"
                       "W1,A1,C0,4\n"
                       "W2,B1,C1,2\n"
                       "W3,C2,C1,3\n")
    r.check(retry["rows_new"] == 2 and retry["rows_already"] == 1,
            f"重传：1 行已入账、2 行新增（实际 {retry['rows_new']}/{retry['rows_already']}）")
    r.check(retry["total_qty"] == 5, "只新增 2+3=5 件")
    r.check([x["status"] for x in retry["rows"]] == ["already", "new", "new"],
            "页面逐行区分：已入账 / 本次新增 / 本次新增")
    c1 = c.get("/api/shifts/C1")["shift"]
    c0 = c.get("/api/shifts/C0")["shift"]
    r.check(c1["本班直接产量"] == 10, f"C1 重传后 5+5=10（实际 {c1['本班直接产量']}）")
    r.check(c0["本班直接产量"] == 14, "C0 仍为 14（已入账行未再计）")
    r.check(c.get("/api/stats")["backfill_row_count"] == 3, "已入账身份恰好 3 条")


# ---------------------------------------------------------------------------
# 本机自启编排（无 Docker 时的等价端到端）
# ---------------------------------------------------------------------------
def free_port() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def start_server(data_dir: str, port: int, log_path: str) -> subprocess.Popen:
    os.makedirs(data_dir, exist_ok=True)
    log_fh = open(log_path, "ab", buffering=0)
    env = os.environ.copy()
    env.update({
        "DATA_DIR": data_dir,
        "FAULT_INJECTION": "1",
        "FLASK_HOST": "127.0.0.1",
        "FLASK_PORT": str(port),
        "PYTHONUNBUFFERED": "1",
    })
    proc = subprocess.Popen(
        [sys.executable, "-m", "app"],
        cwd=REPO_ROOT, env=env, stdout=log_fh, stderr=subprocess.STDOUT,
    )
    proc._sample_log_fh = log_fh  # type: ignore[attr-defined]
    return proc


def stop_server(proc: subprocess.Popen) -> None:
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=10)
    log_fh = getattr(proc, "_sample_log_fh", None)
    if log_fh is not None:
        try:
            log_fh.close()
        except OSError:
            pass


def wait_health(proc: subprocess.Popen, base: str, log_path: str,
                timeout: float = 45) -> Client:
    c = Client(base, timeout=5)
    deadline = time.time() + timeout
    last_err = None
    while time.time() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"服务进程提前退出 rc={proc.returncode}\n{tail_log(log_path)}")
        try:
            c.get("/api/health")
            return c
        except ServerUnreachable as exc:
            last_err = exc
            time.sleep(0.5)
    raise RuntimeError(f"等待健康检查超时：{last_err}\n{tail_log(log_path)}")


def tail_log(path: str, n: int = 2500) -> str:
    try:
        with open(path, "rb") as fh:
            return fh.read()[-n:].decode("utf-8", "replace")
    except OSError:
        return ""


def cmd_local(args: argparse.Namespace) -> int:
    workdir = os.path.abspath(args.workdir or os.path.join(REPO_ROOT, ".sample-run"))
    os.makedirs(workdir, exist_ok=True)
    print(f"样例工作目录（数据卷等价物）: {workdir}")
    total_fail = 0

    # 样例可重复运行：每次先清空三个故事的数据目录（仅影响样例工作目录）。
    dir_a = os.path.join(workdir, "a-data")
    dir_b = os.path.join(workdir, "b-data")
    dir_c = os.path.join(workdir, "c-data")
    shutil.rmtree(dir_a, ignore_errors=True)
    shutil.rmtree(dir_b, ignore_errors=True)
    shutil.rmtree(dir_c, ignore_errors=True)

    # ---- 故事 A：独立数据目录 + 独立进程 ----
    port_a = args.port or free_port()
    log_a = os.path.join(workdir, "a-server.log")
    proc_a = start_server(dir_a, port_a, log_a)
    try:
        try:
            c = wait_health(proc_a, f"http://127.0.0.1:{port_a}", log_a)
            r = Reporter("样例 A（本机）：误开后已正常换班 → 按误开班号撤销 → 双单号查询")
            phase_a(c, r)
            if not r.finish():
                total_fail += len(r.failures)
        except Exception as exc:  # noqa: BLE001
            print(f"[ERROR] 样例 A 编排失败: {exc}")
            print(tail_log(log_a))
            total_fail += 1
    finally:
        stop_server(proc_a)

    # ---- 故事 B：同一数据目录经历 崩溃 -> 重启 -> 再重启 ----
    port_b = args.port if args.port else free_port()
    # 若指定了固定 port 且 A 用过同端口（args.port 非空），A 已停，端口可复用。
    log_b = os.path.join(workdir, "b-server.log")
    proc_b = start_server(dir_b, port_b, log_b)
    try:
        try:
            c = wait_health(proc_b, f"http://127.0.0.1:{port_b}", log_b)
            r1 = Reporter("样例 B-1（本机）：播种 + 半笔撤销强退")
            phase_b_seed(c, r1)
            if not r1.finish():
                total_fail += len(r1.failures)
            try:
                rc = proc_b.wait(timeout=20)
            except subprocess.TimeoutExpired:
                proc_b.kill()
                rc = proc_b.wait()
            print(f"  服务进程退出码 = {rc}（-9 表示被 SIGKILL 强退）")
            if rc != -9:
                total_fail += 1
                print("  [FAIL] 期望退出码 -9 (SIGKILL)")
        except Exception as exc:  # noqa: BLE001
            print(f"[ERROR] 样例 B-1 编排失败: {exc}")
            print(tail_log(log_b))
            total_fail += 1
    finally:
        stop_server(proc_b)

    # 挂原卷第一次重启
    proc_b2 = start_server(dir_b, port_b, log_b)
    try:
        try:
            c2 = wait_health(proc_b2, f"http://127.0.0.1:{port_b}", log_b)
            r2 = Reporter("样例 B-2（本机，挂原卷重启）：半写恢复 + 原两班仍在 + 重新撤销")
            phase_b_verify(c2, r2)
            if not r2.finish():
                total_fail += len(r2.failures)
        except Exception as exc:  # noqa: BLE001
            print(f"[ERROR] 样例 B-2 编排失败: {exc}")
            print(tail_log(log_b))
            total_fail += 1
        finally:
            stop_server(proc_b2)
    except Exception as exc:  # noqa: BLE001
        print(f"[ERROR] 重启 B 失败: {exc}")
        total_fail += 1

    # 已确认合并后的第二次重启（优雅停止即可，记录均已 fsync）
    proc_b3 = start_server(dir_b, port_b, log_b)
    try:
        try:
            c3 = wait_health(proc_b3, f"http://127.0.0.1:{port_b}", log_b)
            r3 = Reporter("样例 B-3（本机，再次重启）：已确认合并仍有效")
            phase_b_persist(c3, r3)
            if not r3.finish():
                total_fail += len(r3.failures)
        except Exception as exc:  # noqa: BLE001
            print(f"[ERROR] 样例 B-3 编排失败: {exc}")
            print(tail_log(log_b))
            total_fail += 1
        finally:
            stop_server(proc_b3)
    except Exception as exc:  # noqa: BLE001
        print(f"[ERROR] 第三次启动失败: {exc}")
        total_fail += 1

    # ---- 故事 C：独立的补报数据目录 + 独立进程 ----
    port_c = args.port if args.port else free_port()
    log_c = os.path.join(workdir, "c-server.log")
    proc_c = start_server(dir_c, port_c, log_c)
    try:
        try:
            c = wait_health(proc_c, f"http://127.0.0.1:{port_c}", log_c)
            r4 = Reporter("样例 C-1（本机）：CSV 离线补报 → 重传/并发去重 → 问题行整份退回 → 合并产量更新")
            phase_c(c, r4, workdir)
            if not r4.finish():
                total_fail += len(r4.failures)
            stop_server(proc_c)
        except Exception as exc:  # noqa: BLE001
            print(f"[ERROR] 样例 C-1 编排失败: {exc}")
            print(tail_log(log_c))
            total_fail += 1
    finally:
        stop_server(proc_c)

    # ---- 故事 C-2：同目录重新起一份干净数据（覆盖 C-1 的卷），补报半写强退 ----
    shutil.rmtree(dir_c, ignore_errors=True)
    proc_c2 = start_server(dir_c, port_c, log_c)
    try:
        try:
            c2 = wait_health(proc_c2, f"http://127.0.0.1:{port_c}", log_c)
            r5 = Reporter("样例 C-2（本机）：补报半帧强退 → 挂原卷重启 → 全无/重传识别已入账")
            phase_c_seed(c2, r5)
            if not r5.finish():
                total_fail += len(r5.failures)
            try:
                rc = proc_c2.wait(timeout=20)
            except subprocess.TimeoutExpired:
                proc_c2.kill()
                rc = proc_c2.wait()
            print(f"  服务进程退出码 = {rc}（-9 表示被 SIGKILL 强退）")
            if rc != -9:
                total_fail += 1
                print("  [FAIL] 期望退出码 -9 (SIGKILL)")
        except Exception as exc:  # noqa: BLE001
            print(f"[ERROR] 样例 C-2 编排失败: {exc}")
            print(tail_log(log_c))
            total_fail += 1
    finally:
        stop_server(proc_c2)

    proc_c3 = start_server(dir_c, port_c, log_c)
    try:
        try:
            c3 = wait_health(proc_c3, f"http://127.0.0.1:{port_c}", log_c)
            r6 = Reporter("样例 C-3（本机，挂原卷重启）：补报原子性 + 重传识别已入账")
            phase_c_verify(c3, r6)
            if not r6.finish():
                total_fail += len(r6.failures)
        except Exception as exc:  # noqa: BLE001
            print(f"[ERROR] 样例 C-3 编排失败: {exc}")
            print(tail_log(log_c))
            total_fail += 1
        finally:
            stop_server(proc_c3)
    except Exception as exc:  # noqa: BLE001
        print(f"[ERROR] 重启 C 失败: {exc}")
        total_fail += 1

    print(f"\n{'=' * 72}")
    if total_fail == 0:
        print("LOCAL SAMPLE DEMO OK：三个复现故事全部核对通过。")
        print(f"WAL 数据保留在 {workdir}（可检查 a-data / b-data / c-data 下的 wal.log）")
        return 0
    print(f"LOCAL SAMPLE DEMO FAILED：累计失败 {total_fail} 项")
    return 1


def main() -> int:
    parser = argparse.ArgumentParser(description="单线计件 WAL 样例复现")
    sub = parser.add_subparsers(dest="command", required=True)

    p_local = sub.add_parser("local", help="本机自启服务并完整复现三个故事")
    p_local.add_argument("--workdir", default=os.path.join(REPO_ROOT, ".sample-run"))
    p_local.add_argument("--port", type=int, default=0)
    p_local.set_defaults(func=cmd_local)

    for name, fn in [("scenario-a", phase_a),
                     ("scenario-b-seed", phase_b_seed),
                     ("scenario-b-verify", phase_b_verify),
                     ("scenario-b-persist", phase_b_persist),
                     ("scenario-c-seed", phase_c_seed),
                     ("scenario-c-verify", phase_c_verify)]:
        p = sub.add_parser(name)
        p.add_argument("--base-url", default="http://127.0.0.1:8000")
        p.set_defaults(func=lambda args, fn=fn: _run_remote_phase(args, fn, name))

    # scenario-c 需要工作目录（写入示例 CSV 文件），单独注册。
    p_c = sub.add_parser("scenario-c")
    p_c.add_argument("--base-url", default="http://127.0.0.1:8000")
    p_c.add_argument("--workdir", default=os.path.join(REPO_ROOT, ".sample-run"))
    p_c.set_defaults(func=lambda args: _run_remote_phase(
        args, phase_c, "scenario-c", workdir=os.path.abspath(args.workdir)))

    args = parser.parse_args()
    return args.func(args)


def _run_remote_phase(args: argparse.Namespace, fn, name: str, workdir: str | None = None) -> int:
    c = Client(args.base_url)
    r = Reporter(f"Docker/远程阶段 {name} @ {args.base_url}")
    try:
        if workdir is not None:
            os.makedirs(workdir, exist_ok=True)
            fn(c, r, workdir)
        else:
            fn(c, r)
    except ApiError as exc:
        r.check(False, f"接口返回错误: {exc}")
    except ServerUnreachable as exc:
        r.check(False, f"服务不可达: {exc}")
    return 0 if r.finish() else 1


if __name__ == "__main__":
    raise SystemExit(main())
