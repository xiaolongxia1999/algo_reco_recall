#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
解析 disconf 推荐场景配置文本，展开为结构化 DataFrame 并导出 Excel。

文本格式：每行一个场景，`场景名 = JSON数组`（JSON 内可能含字面量 \\n）。
每个场景通常包含多条策略（如 post-new / post-old）。

依赖: pandas, openpyxl（见项目 requirements.txt）
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, List, Optional

import pandas as pd

# 写死输入路径，按需修改
DISCONF_TXT = Path(
    "/Users/yalla/PycharmProjects/algo_reco_recall/tmp/contrib/data/disconf/okey/disconf.txt"
# /Users/yalla/PycharmProjects/algo_reco_recall/tmp/contrib/data/disconf/wemu/disconf.txt
)
# 输出与输入同目录
OUTPUT_XLSX = DISCONF_TXT.with_suffix(".xlsx")

# 标量字段直接进列；复杂结构序列化为 JSON 字符串
SCALAR_KEYS = ("strategyFlag", "newerFlag", "blackScreen", "logo")
LIST_KEYS = ("matcher", "filter", "rerankers")
NESTED_KEYS = ("weightConfigs", "mixConfig")
RANGE_KEY = "range"


def _decode_json_literal_newlines(raw: str) -> str:
    """将文本中的字面量 \\n 转为真实换行，便于 json.loads。"""
    return raw.replace("\\n", "\n").replace("\\t", "\t")


def _split_scene_line(line: str) -> tuple[str, str]:
    """按首个 '=' 拆分为场景名与 JSON 配置。"""
    line = line.strip()
    if not line:
        raise ValueError("空行，无法解析场景")
    if "=" not in line:
        raise ValueError(f"行内缺少 '=' 分隔符: {line[:80]}...")
    name, _, cfg = line.partition("=")
    return name.strip(), cfg.strip()


def _normalize_value(key: str, value: Any) -> Any:
    if value is None:
        return None
    if key in SCALAR_KEYS:
        return value
    if key == RANGE_KEY:
        if isinstance(value, list):
            return ",".join(str(x) for x in value)
        return value
    if key in LIST_KEYS and isinstance(value, list):
        return ",".join(str(x) for x in value)
    if key in NESTED_KEYS or isinstance(value, (dict, list)):
        return json.dumps(value, ensure_ascii=False)
    return value


def _strategy_to_row(scene_name: str, strategy: Dict[str, Any]) -> Dict[str, Any]:
    row: Dict[str, Any] = {"场景名": scene_name}
    all_keys = set(strategy.keys())
    ordered = (
        ["场景名"]
        + list(SCALAR_KEYS)
        + [RANGE_KEY]
        + list(LIST_KEYS)
        + list(NESTED_KEYS)
        + sorted(all_keys - set(SCALAR_KEYS) - {RANGE_KEY} - set(LIST_KEYS) - set(NESTED_KEYS))
    )
    for key in ordered:
        if key == "场景名":
            continue
        if key in strategy:
            row[key] = _normalize_value(key, strategy[key])
    return row


def parse_disconf_text(path: Path) -> pd.DataFrame:
    """读取 disconf 文本，返回策略级 DataFrame。"""
    text = path.read_text(encoding="utf-8")
    rows: List[Dict[str, Any]] = []

    for lineno, line in enumerate(text.splitlines(), start=1):
        line = line.strip()
        if not line:
            continue
        scene_name, cfg_raw = _split_scene_line(line)
        cfg_raw = _decode_json_literal_newlines(cfg_raw)
        try:
            strategies = json.loads(cfg_raw)
        except json.JSONDecodeError as e:
            raise ValueError(f"第 {lineno} 行场景 [{scene_name}] JSON 解析失败: {e}") from e

        if not isinstance(strategies, list):
            raise ValueError(f"场景 [{scene_name}] 配置应为 JSON 数组，实际为 {type(strategies).__name__}")

        for idx, item in enumerate(strategies):
            if not isinstance(item, dict):
                raise ValueError(
                    f"场景 [{scene_name}] 第 {idx} 项应为对象，实际为 {type(item).__name__}"
                )
            rows.append(_strategy_to_row(scene_name, item))

    if not rows:
        raise ValueError(f"未解析到任何场景: {path}")

    df = pd.DataFrame(rows)
    # 场景名放第一列，其余按出现顺序
    cols = ["场景名"] + [c for c in df.columns if c != "场景名"]
    return df[cols]


def main() -> None:
    df = parse_disconf_text(DISCONF_TXT)
    OUTPUT_XLSX.parent.mkdir(parents=True, exist_ok=True)
    df.to_excel(OUTPUT_XLSX, index=False, sheet_name="disconf")
    print(f"解析 {len(df)} 条策略，{df['场景名'].nunique()} 个场景")
    print(f"列: {list(df.columns)}")
    print(f"已写入: {OUTPUT_XLSX}")


if __name__ == "__main__":
    main()
