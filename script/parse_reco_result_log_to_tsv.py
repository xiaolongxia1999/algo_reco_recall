#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""解析推荐统计结果日志，导出 Excel 可打开的 TSV（UTF-8 BOM）。"""

import argparse
import os
import os.path as osp
import re
import sys

ROOT_DIR = osp.dirname(osp.dirname(osp.abspath(__file__)))

SLICE_RE = re.compile(
    r"\[占比切片\] 分组=(.+?), 渠道=(.+?), 是否包含\(无记录\)=(.+?), 组内帖子数合计=(\d+)"
)
CAT_RE = re.compile(r"^\s+(.+?): count=(\d+), ratio=([\d.]+)%\s*$")

# 6 列表头：每行一种帖子类型
HEADERS = (
    "分组标识",
    "渠道",
    "是否包含（无记录）",
    "各帖子类型数",
    "组内帖子数合计",
    "类别占比",
)


def parse_log(path: str):
    rows = []
    cur_group = None
    cur_channel = None
    cur_include = None
    cur_total = None

    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.rstrip("\n")
            m_group = re.match(r"^\s*-+\s+(.+?)\s+-+\s*$", line)
            if m_group and "[占比切片]" not in line:
                name = m_group.group(1).strip()
                if name.startswith("#"):
                    continue
                cur_group = name
                continue

            m_slice = SLICE_RE.search(line)
            if m_slice:
                cur_group = m_slice.group(1).strip()
                cur_channel = m_slice.group(2).strip()
                cur_include = m_slice.group(3).strip()
                cur_total = m_slice.group(4).strip()
                continue

            m_cat = CAT_RE.match(line)
            if m_cat and cur_group and cur_channel and cur_include and cur_total:
                cat_name = m_cat.group(1).strip()
                cat_cnt = m_cat.group(2).strip()
                ratio = m_cat.group(3).strip()
                rows.append(
                    {
                        "分组标识": cur_group,
                        "渠道": cur_channel,
                        "是否包含（无记录）": cur_include,
                        "各帖子类型数": f"{cat_name},{cat_cnt}",
                        "组内帖子数合计": cur_total,
                        "类别占比": f"{ratio}%",
                    }
                )
    return rows


def write_tsv(rows, out_path: str):
    out_dir = osp.dirname(out_path)
    if out_dir:
        os.makedirs(out_dir, exist_ok=True)
    with open(out_path, "w", encoding="utf-8-sig", newline="") as f:
        f.write("\t".join(HEADERS) + "\n")
        for r in rows:
            f.write("\t".join(r[h] for h in HEADERS) + "\n")
    return out_path


def write_xlsx(rows, out_path: str):
    from openpyxl import Workbook

    out_dir = osp.dirname(out_path)
    if out_dir:
        os.makedirs(out_dir, exist_ok=True)
    wb = Workbook()
    ws = wb.active
    ws.title = "结果汇总"
    ws.append(list(HEADERS))
    for r in rows:
        ws.append([r[h] for h in HEADERS])
    wb.save(out_path)
    return out_path


def main():
    default_tsv = osp.join(ROOT_DIR, "data/contrib/推荐/结果_汇总.tsv")
    default_xlsx = osp.join(ROOT_DIR, "data/contrib/推荐/结果_汇总.xlsx")
    p = argparse.ArgumentParser()
    p.add_argument(
        "--input",
        default=osp.join(ROOT_DIR, "tmp/contrib/推荐/结果.txt"),
        help="结果日志路径",
    )
    p.add_argument("--output", default=default_tsv, help="输出 TSV 路径")
    p.add_argument(
        "--xlsx",
        default=default_xlsx,
        help="输出 xlsx 路径（空字符串则跳过）",
    )
    args = p.parse_args()
    rows = parse_log(args.input)
    if not rows:
        raise SystemExit(f"no rows parsed from {args.input}")
    out_tsv = write_tsv(rows, args.output)
    print(f"parsed rows={len(rows)}, saved to {out_tsv}")
    if args.xlsx:
        out_xlsx = write_xlsx(rows, args.xlsx)
        print(f"saved xlsx to {out_xlsx}")


if __name__ == "__main__":
    main()
