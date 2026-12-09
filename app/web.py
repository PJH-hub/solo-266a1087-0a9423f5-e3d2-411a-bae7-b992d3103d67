"""Flask 应用：单线计件页与 JSON API。

页面（``GET /``）提供：报件数、开首班/换班、按班号查产量、
按误开班号撤销误换班、值班员上传离线补报清单、WAL 字节与恢复字节展示、
写入流水，以及仅在 ``FAULT_INJECTION=1`` 时出现的“半写强退”复现按钮。
"""

from __future__ import annotations

import os
from typing import Any

from flask import Flask, jsonify, render_template, request

from .csv_backfill import decode_bytes, parse_csv, rows_from_objects
from .store import BackfillRejected, Conflict, NotFound, Store, StoreError


def _payload() -> dict[str, Any]:
    if request.is_json:
        data = request.get_json(silent=True)
        return data if isinstance(data, dict) else {}
    if request.form:
        return request.form.to_dict()
    # 兼容 text/plain / 无 content-type 的 JSON 体
    raw = request.get_data(as_text=True)
    if raw:
        import json
        try:
            data = json.loads(raw)
            return data if isinstance(data, dict) else {}
        except json.JSONDecodeError:
            return {}
    return {}


def _backfill_rows_from_request() -> tuple[list[dict[str, Any]], list[dict[str, Any]], str]:
    """从请求中取得补报行。支持：
    - multipart 文件字段 ``file``（CSV 文件）；
    - 表单/JSON 文本字段 ``csv`` / ``text``（粘贴 CSV）；
    - JSON 数组字段 ``rows``（已解析的行对象）。

    返回 ``(rows, errors, source)``。CSV 解析在锁外完成。
    """
    upload = request.files.get("file") or request.files.get("csv_file") or request.files.get("清单")
    if upload is not None and upload.filename:
        data = upload.read()
        try:
            text = decode_bytes(data)
        except ValueError as exc:
            return [], [{"line": 1, "message": str(exc), "raw": None}], upload.filename
        rows, errors = parse_csv(text)
        return rows, errors, upload.filename

    if request.is_json:
        data = request.get_json(silent=True) or {}
        if not isinstance(data, dict):
            return [], [{"line": 1, "message": "请求体必须是对象", "raw": None}], ""
        if isinstance(data.get("rows"), list):
            rows, errors = rows_from_objects(data["rows"])
            return rows, errors, "rows-json"
        text = data.get("csv") if data.get("csv") is not None else data.get("text")
        if text is not None:
            rows, errors = parse_csv(str(text))
            return rows, errors, "csv-paste"
        return [], [{"line": 1, "message": "缺少清单：请上传 file 或提供 csv/text/rows", "raw": None}], ""

    if request.form:
        upload = request.files.get("file")
        text = request.form.get("csv") or request.form.get("text")
        if text:
            rows, errors = parse_csv(text)
            return rows, errors, "csv-paste"
        return [], [{"line": 1, "message": "缺少清单：请上传文件或粘贴 CSV", "raw": None}], ""

    # 直接把 CSV 作为请求体（Content-Type: text/csv / text/plain）
    raw = request.get_data()
    if raw:
        try:
            text = decode_bytes(raw)
        except ValueError as exc:
            return [], [{"line": 1, "message": str(exc), "raw": None}], "csv-body"
        rows, errors = parse_csv(text)
        return rows, errors, "csv-body"

    return [], [{"line": 1, "message": "缺少清单：请上传 file 或提供 csv/text/rows", "raw": None}], ""


def create_app(data_dir: str | None = None, fault_injection: bool | None = None) -> Flask:
    app = Flask(__name__)
    app.json.ensure_ascii = False  # 中文键/值直接输出 UTF-8

    if data_dir is None:
        data_dir = os.environ.get("DATA_DIR") or os.path.join(os.getcwd(), "data")
    if fault_injection is None:
        fault_injection = os.environ.get("FAULT_INJECTION", "").strip().lower() in {
            "1", "true", "yes", "on"
        }

    store = Store(data_dir, fault_injection=fault_injection)
    app.extensions["piece_store"] = store

    def store_of() -> Store:
        return app.extensions["piece_store"]

    @app.errorhandler(StoreError)
    def handle_store_error(exc: StoreError):
        error: dict[str, Any] = {"code": type(exc).__name__,
                                 "status": exc.status_code,
                                 "message": str(exc)}
        extra = getattr(exc, "extra", None)
        if extra:
            error.update(extra)
        return jsonify({"ok": False, "error": error}), exc.status_code

    @app.errorhandler(404)
    def handle_404(exc):
        if request.path.startswith("/api/"):
            return jsonify({"ok": False, "error": {"code": "NotFound",
                                                   "message": "接口或资源不存在"}}), 404
        return render_template("index.html"), 404

    @app.get("/")
    def index():
        return render_template("index.html")

    @app.get("/api/health")
    def health():
        s = store_of()
        return jsonify({
            "ok": True,
            "service": "single-line-piece-wal",
            "pid": os.getpid(),
            "data_dir": s.data_dir,
            "wal_path": s.wal_path,
            "wal_size_bytes": s.wal.file_size(),
            "fault_injection": s.fault_injection,
            "active": s.state["active"],
            "recovery_read_bytes": s.recovery.read_bytes,
        })

    @app.get("/api/stats")
    def api_stats():
        return jsonify(store_of().stats())

    @app.get("/api/state")
    def api_state():
        return jsonify(store_of().snapshot())

    @app.get("/api/shifts")
    def api_shifts():
        no = request.args.get("shift_no") or request.args.get("no")
        if no:
            view = store_of().shift_view(no)
            if view is None:
                raise NotFound(f"查无此班号: {no}")
            return jsonify({"ok": True, "shift": view})
        return jsonify({"ok": True, "shifts": store_of().list_shifts()})

    @app.get("/api/shifts/<path:shift_no>")
    def api_shift_detail(shift_no: str):
        view = store_of().shift_view(shift_no)
        if view is None:
            raise NotFound(f"查无此班号: {shift_no}")
        return jsonify({"ok": True, "shift": view})

    @app.get("/api/merges")
    def api_merges():
        return jsonify({"ok": True, "merges": store_of().list_merges()})

    @app.get("/api/backfills")
    def api_backfills():
        return jsonify({"ok": True, "backfills": store_of().list_backfills()})

    @app.post("/api/backfill")
    def api_backfill():
        """值班员上传离线补报清单：multipart 文件 / CSV 文本 / JSON 行数组。"""
        rows, parse_errors, source = _backfill_rows_from_request()
        if parse_errors:
            raise BackfillRejected("清单解析失败，整份未写入", parse_errors)
        if not rows:
            raise BackfillRejected("清单为空：请提供至少一行（工位号、工位内流水号、原班号、件数）")
        result = store_of().backfill(rows, source=source)
        return jsonify(result), 200 if result.get("idempotent") else 201

    @app.post("/api/open")
    def api_open():
        p = _payload()
        result = store_of().open_shift(p.get("shift_no") or p.get("班号"), p.get("note"))
        return jsonify(result), 201

    @app.post("/api/report")
    def api_report():
        p = _payload()
        result = store_of().report(p.get("qty") if p.get("qty") is not None else p.get("件数"),
                                   p.get("ref"))
        return jsonify(result), 201

    @app.post("/api/change")
    @app.post("/api/change-shift")
    def api_change():
        p = _payload()
        new_no = p.get("new_shift_no") or p.get("shift_no") or p.get("新班号")
        result = store_of().change_shift(new_no, p.get("note"))
        return jsonify(result), 201

    @app.post("/api/undo")
    def api_undo():
        p = _payload()
        target = p.get("shift_no") or p.get("target_shift_no") or p.get("误开班号") or p.get("班号")
        result = store_of().undo_accidental_change(target)
        return jsonify(result), 200 if result.get("idempotent") else 201

    @app.post("/api/debug/crash-half-undo")
    def api_debug_crash():
        p = _payload()
        target = p.get("shift_no") or p.get("target_shift_no") or p.get("误开班号")
        # 该调用不会返回：服务在半笔写入后被 SIGKILL。
        store_of().debug_crash_half_undo(target)
        return jsonify({"ok": True}), 200  # pragma: no cover

    @app.post("/api/debug/crash-half-backfill")
    def api_debug_crash_backfill():
        """仅 FAULT_INJECTION=1：把一份合法补报的 BACKFILL 帧写半笔后 SIGKILL。"""
        rows, parse_errors, source = _backfill_rows_from_request()
        if parse_errors:
            raise BackfillRejected("清单解析失败，未触发故障注入", parse_errors)
        if not rows:
            raise BackfillRejected("清单为空，未触发故障注入")
        store_of().debug_crash_half_backfill(rows, source=source)
        return jsonify({"ok": True}), 200  # pragma: no cover

    return app
