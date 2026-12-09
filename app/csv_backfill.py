"""离线补报清单（CSV / JSON 行）的解析。

清单每行四列：**工位号、工位内流水号、原班号、件数**。

- 第一行可以是表头（中文或英文别名均可），也可以省略表头、直接按上述顺序给数据；
- 列值两端的空白会被去掉（真正的校验在 :class:`app.store.Store` 内完成）；
- 解析阶段只负责“列与行”的形状，不查班号、不查重；这样 CSV 解析可以在
  服务锁外完成，核对清单期间其他工位仍可正常报件、值班员仍可换班。

解析结果中的每一行都带 ``line``（CSV 物理行号，从 1 开始），便于页面指出
出问题的行。解析错误同样带行号。
"""

from __future__ import annotations

import csv
import io
from typing import Any

# 单份清单允许的最大数据行数。行数上限保证整份清单仍能作为“一帧”原子写入 WAL。
MAX_BACKFILL_ROWS = 5000

_REQUIRED_FIELDS = ("station", "serial", "shift_no", "qty")

_ALIASES: dict[str, set[str]] = {
    "station": {
        "工位号", "工位", "工位编号", "岗位号", "岗位",
        "station", "station_no", "workstation", "workstation_no", "workstation_id",
        "workstationno", "stationno",
    },
    "serial": {
        "工位内流水号", "流水号", "工位流水号", "序列号", "序号",
        "serial", "serial_no", "serialno", "sequence", "sequence_no",
        "seq", "seq_no", "sn",
    },
    "shift_no": {
        "原班号", "原班次", "原班", "班号", "班次",
        "shift_no", "shift", "shiftno", "original_shift", "original_shift_no",
        "origin_shift_no",
    },
    "qty": {
        "件数", "产量", "数量", "报件数", "件",
        "qty", "quantity", "count", "pieces", "output",
    },
}


def _norm_header_cell(cell: Any) -> str:
    return str(cell or "").strip().casefold()


def _match_header(cells: list[str]) -> dict[str, int] | None:
    """识别表头。任何单元格命中别名都视为表头行。"""
    mapping: dict[str, int] = {}
    hit = False
    for idx, cell in enumerate(cells):
        name = _norm_header_cell(cell)
        for field, aliases in _ALIASES.items():
            if name in {a.casefold() for a in aliases}:
                hit = True
                mapping.setdefault(field, idx)
                break
    return mapping if hit else None


def _missing_columns(mapping: dict[str, int]) -> list[str]:
    return [f for f in _REQUIRED_FIELDS if f not in mapping]


def _row_from_cells(cells: list[str], mapping: dict[str, int], line: int) -> dict[str, Any]:
    return {
        "line": line,
        "station": cells[mapping["station"]],
        "serial": cells[mapping["serial"]],
        "shift_no": cells[mapping["shift_no"]],
        "qty": cells[mapping["qty"]],
        "raw": list(cells),
    }


def parse_csv(text: str, *, max_rows: int = MAX_BACKFILL_ROWS) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """解析 CSV 文本，返回 ``(rows, errors)``。

    ``rows`` 中每项字段为 ``line/station/serial/shift_no/qty/raw``；
    ``errors`` 中每项为 ``{"line": int, "message": str, "raw": ...}``。
    """
    if text is None:
        return [], [{"line": 1, "message": "清单为空：请上传 CSV 文件或粘贴清单", "raw": None}]
    text = str(text)
    if text.startswith("﻿"):
        text = text[1:]
    if not text.strip():
        return [], [{"line": 1, "message": "清单为空：请上传 CSV 文件或粘贴清单", "raw": None}]

    reader = csv.reader(io.StringIO(text))
    mapping: dict[str, int] | None = None
    rows: list[dict[str, Any]] = []
    errors: list[dict[str, Any]] = []

    try:
        for cells in reader:
            line = reader.line_num
            if not cells or all(not str(c or "").strip() for c in cells):
                continue  # 空行不占一条清单记录

            if mapping is None:
                header = _match_header(cells)
                if header is not None:
                    missing = _missing_columns(header)
                    if missing:
                        names = "、".join(_field_title(f) for f in missing)
                        errors.append({
                            "line": line,
                            "message": f"表头缺少必需列：{names}（需要 工位号、工位内流水号、原班号、件数）",
                            "raw": list(cells),
                        })
                        # 表头已知时不把这一行当数据；继续读后面的行只会产生更多无意义结果。
                        break
                    mapping = header
                    continue
                # 没有表头：固定四列顺序
                mapping = {f: i for i, f in enumerate(_REQUIRED_FIELDS)}

            # 无表头时要求至少四列；有表头时必需列的位置可能更靠后。
            needed = max(mapping.values()) + 1
            if len(cells) < needed:
                errors.append({
                    "line": line,
                    "message": f"列数不足：需要 工位号、工位内流水号、原班号、件数 四列，实际 {len(cells)} 列",
                    "raw": list(cells),
                })
                continue
            try:
                row = _row_from_cells(cells, mapping, line)
            except IndexError:
                errors.append({
                    "line": line,
                    "message": "该行列数不足，无法取得全部四列",
                    "raw": list(cells),
                })
                continue
            rows.append(row)
            if len(rows) > max_rows:
                errors.append({
                    "line": line,
                    "message": f"单份清单最多 {max_rows} 行，超出部分不再解析",
                    "raw": list(cells),
                })
                break
    except csv.Error as exc:
        errors.append({"line": reader.line_num, "message": f"CSV 格式错误：{exc}", "raw": None})
    return rows, errors


def _field_title(field: str) -> str:
    return {
        "station": "工位号",
        "serial": "工位内流水号",
        "shift_no": "原班号",
        "qty": "件数",
    }[field]


def normalize_object_row(obj: dict[str, Any], index: int) -> dict[str, Any]:
    """把 JSON 行对象（中英文键均可）归一化为解析器行格式。"""
    def pick(*names: str):
        for name in names:
            if name in obj:
                return obj[name]
            for key in obj:
                if str(key).strip().casefold() == name.casefold():
                    return obj[key]
        return None

    line = obj.get("line") or obj.get("row") or obj.get("行号") or (index + 1)
    try:
        line = int(line)
    except (TypeError, ValueError):
        line = index + 1
    return {
        "line": line,
        "station": pick("station", "workstation", "工位号", "工位"),
        "serial": pick("serial", "serial_no", "seq", "工位内流水号", "流水号"),
        "shift_no": pick("shift_no", "shift", "原班号", "班号", "原班"),
        "qty": pick("qty", "quantity", "件数", "数量", "产量"),
        "raw": dict(obj),
    }


def rows_from_objects(objects: list[Any]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    rows: list[dict[str, Any]] = []
    errors: list[dict[str, Any]] = []
    for i, obj in enumerate(objects):
        if not isinstance(obj, dict):
            errors.append({"line": i + 1, "message": "清单行必须是对象", "raw": obj})
            continue
        rows.append(normalize_object_row(obj, i))
    return rows, errors


def decode_bytes(data: bytes) -> str:
    """按常见编码解码 CSV 文件内容。Excel 导出的中文 CSV 常见 GBK/GB18030。"""
    last: Exception | None = None
    for encoding in ("utf-8-sig", "utf-8", "gb18030"):
        try:
            return data.decode(encoding)
        except UnicodeDecodeError as exc:  # try next
            last = exc
    raise ValueError(f"CSV 编码无法识别（请使用 UTF-8 或 GBK/GB18030）: {last}")
