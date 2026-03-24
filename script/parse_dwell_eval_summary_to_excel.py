#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
从 dwell 训练日志中解析「Final Evaluate Summary」后各 route（ucf/icf）的离线指标，汇总为 Excel。

用法:
  python parse_dwell_eval_summary_to_excel.py
  python parse_dwell_eval_summary_to_excel.py -d /path/to/dwell -o metrics.xlsx
  python parse_dwell_eval_summary_to_excel.py --all-summaries   # 同一日志多次 Summary 全部保留（默认只取最后一次）

依赖: pandas, openpyxl（见项目 requirements.txt）
"""

from __future__ import annotations

import argparse
import re
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import pandas as pd

MARKER = "========== Final Evaluate Summary =========="
ROUTE_RE = re.compile(r"---- route:\s*(\w+)\s*----")
METRIC_FILE_RE = re.compile(r"metric file:\s*(.+?)\s*$")
# pandas DataFrame 行: 索引、route、指标名、数值（可能为 NA）
DATA_ROW_RE = re.compile(r"^(\d+)\s+(\S+)\s+(\S+)\s+([\d.NA+\-eE.]+)\s*$")
LOG_LINE_START = re.compile(r"^\d{4}-\d{2}-\d{2}\s")


def _strip_log_prefix(line: str) -> str:
    """若为带前缀的 logger 行，取出 message 尾部（用于表头行内嵌的表头文本）。"""
    if "]" in line and "\t" in line:
        idx = line.rfind("]")
        return line[idx + 1 :].lstrip()
    return line


def _is_metric_header_line(stripped: str) -> bool:
    s = stripped.strip()
    return "route" in s and "name" in s and "metric(%)" in s


def _parse_summary_block(lines: List[str]) -> List[Dict[str, Any]]:
    """
    解析单个 Final Evaluate Summary 块内的文本行（不含 MARKER 本身）。
    返回若干行 dict: route, metric_name, metric_value, metric_file
    """
    rows: List[Dict[str, Any]] = []
    i = 0
    n = len(lines)

    while i < n:
        line = lines[i]
        m_route = ROUTE_RE.search(line)
        if not m_route:
            i += 1
            continue

        route = m_route.group(1)
        metric_file: Optional[str] = None
        i += 1

        if i < n and "metric file:" in lines[i]:
            mf = METRIC_FILE_RE.search(lines[i])
            if mf:
                metric_file = mf.group(1).strip()
            i += 1

        # 表头常在带时间戳的 logger 行末尾：需先 strip `]` 后内容再判断，不能遇日期行就 break
        while i < n:
            raw = lines[i]
            if LOG_LINE_START.match(raw):
                tail = _strip_log_prefix(raw)
                if _is_metric_header_line(tail):
                    i += 1
                    break
                i += 1
                continue
            tail = raw.strip()
            if _is_metric_header_line(tail):
                i += 1
                break
            if DATA_ROW_RE.match(tail):
                break
            i += 1

        # 读数据行直到遇到 logger 行或其它非数据行
        while i < n:
            raw = lines[i]
            if LOG_LINE_START.match(raw):
                break
            stripped = raw.strip()
            if not stripped:
                i += 1
                continue
            dm = DATA_ROW_RE.match(stripped)
            if dm:
                _, r_name, m_name, m_val = dm.groups()
                rows.append(
                    {
                        "route": r_name,
                        "metric_name": m_name,
                        "metric_value": m_val,
                        "metric_file": metric_file,
                    }
                )
                i += 1
                continue
            # workflow done / 其它说明
            if "workflow done" in raw or ROUTE_RE.search(raw):
                break
            i += 1

    return rows


def parse_log_file(
    path: Path,
    last_summary_only: bool = True,
) -> List[Dict[str, Any]]:
    """解析单个日志文件，返回带 log_file / summary_block_idx 的记录列表。"""
    text = path.read_text(encoding="utf-8", errors="replace")
    lines = text.splitlines()

    all_markers = [i for i, ln in enumerate(lines) if MARKER in ln]
    if not all_markers:
        return []

    if last_summary_only:
        # (summary_block_idx, start_line, end_line_exclusive)
        blocks: List[Tuple[int, int, int]] = [
            (len(all_markers) - 1, all_markers[-1], len(lines)),
        ]
    else:
        blocks = []
        for bi, start in enumerate(all_markers):
            end = all_markers[bi + 1] if bi + 1 < len(all_markers) else len(lines)
            blocks.append((bi, start, end))

    out: List[Dict[str, Any]] = []
    for summary_block_idx, start, end in blocks:
        block_lines = lines[start + 1 : end]
        parsed = _parse_summary_block(block_lines)
        for rec in parsed:
            rec["log_file"] = path.name
            rec["summary_block_idx"] = summary_block_idx
            out.append(rec)
    return out


def build_wide_pivot(long_df: pd.DataFrame) -> pd.DataFrame:
    """将长表透视为：每行 (log_file, route[, summary_block_idx]) + 各指标列。"""
    if long_df.empty:
        return long_df
    idx_cols = ["log_file", "route"]
    if "summary_block_idx" in long_df.columns and long_df["summary_block_idx"].nunique() > 1:
        idx_cols = ["log_file", "summary_block_idx", "route"]
    pivot = long_df.pivot_table(
        index=idx_cols,
        columns="metric_name",
        values="metric_value",
        aggfunc="first",
    )
    pivot = pivot.reset_index()
    pivot.columns.name = None
    # metric_file 取每路第一个非空
    mf = (
        long_df.groupby(idx_cols)["metric_file"]
        .apply(lambda s: s.dropna().iloc[0] if s.dropna().size else None)
        .reset_index(name="metric_file")
    )
    return pivot.merge(mf, on=idx_cols, how="left")


def main() -> None:
    default_dir = Path(__file__).resolve().parent
    ap = argparse.ArgumentParser(description="解析 dwell 日志中的 Final Evaluate Summary 并导出 Excel")
    ap.add_argument("-d", "--dir", type=Path, default=default_dir, help="日志目录（默认：脚本所在目录）")
    ap.add_argument(
        "-o",
        "--output",
        type=Path,
        default=None,
        help="输出 xlsx 路径（默认：<dir>/dwell_eval_summary_merged.xlsx）",
    )
    ap.add_argument(
        "--glob",
        default="*.log",
        help="日志文件 glob（默认 *.log）",
    )
    ap.add_argument(
        "--all-summaries",
        action="store_true",
        help="保留同一日志内多次出现的 Summary（默认只取最后一次）",
    )
    args = ap.parse_args()

    log_dir: Path = args.dir.resolve()
    if not log_dir.is_dir():
        raise SystemExit(f"目录不存在: {log_dir}")

    out_path = args.output
    if out_path is None:
        out_path = log_dir / "dwell_eval_summary_merged.xlsx"
    else:
        out_path = out_path.resolve()

    last_only = not args.all_summaries
    log_files = sorted(log_dir.glob(args.glob))
    if not log_files:
        raise SystemExit(f"未找到日志: {log_dir}/{args.glob}")

    all_rows: List[Dict[str, Any]] = []
    skipped: List[str] = []
    for lf in log_files:
        if not lf.is_file():
            continue
        rows = parse_log_file(lf, last_summary_only=last_only)
        if not rows:
            skipped.append(lf.name)
        else:
            all_rows.extend(rows)

    long_df = pd.DataFrame(all_rows)
    if long_df.empty:
        raise SystemExit("未解析到任何指标行；请确认日志含「Final Evaluate Summary」及 route 块。")

    # 列顺序
    col_order = ["log_file", "summary_block_idx", "route", "metric_name", "metric_value", "metric_file"]
    for c in col_order:
        if c not in long_df.columns:
            long_df[c] = None
    long_df = long_df[[c for c in col_order if c in long_df.columns]]

    wide_df = build_wide_pivot(long_df)

    with pd.ExcelWriter(out_path, engine="openpyxl") as writer:
        long_df.to_excel(writer, sheet_name="long", index=False)
        wide_df.to_excel(writer, sheet_name="wide", index=False)
        meta = pd.DataFrame(
            {
                "item": ["log_dir", "log_count", "parsed_files", "skipped_no_summary", "last_summary_only"],
                "value": [
                    str(log_dir),
                    len(log_files),
                    len(log_files) - len(skipped),
                    "; ".join(skipped) if skipped else "(none)",
                    str(last_only),
                ],
            }
        )
        meta.to_excel(writer, sheet_name="_meta", index=False)

    print(f"已写入: {out_path}")
    print(f"  长表行数: {len(long_df)}，宽表行数: {len(wide_df)}")
    if skipped:
        print(f"  无 Summary 跳过: {', '.join(skipped)}")


if __name__ == "__main__":
    main()
