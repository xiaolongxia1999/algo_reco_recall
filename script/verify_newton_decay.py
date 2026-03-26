#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
验证 tag_behavior_recall_workflow.py 中的“牛顿冷却单公式 + 下限截断”衰减函数。

目标约束（half_life_days=H）：
- t=0: 1.0（最新不衰减）
- t=H: 0.5
- t=2H: 0.01
- t>2H: 最小不低于 0.01（截断）
"""

from __future__ import annotations

import argparse
import math
from pathlib import Path


def decay(t_days: float, half_life_days: float, w_min: float = 0.01) -> float:
    a = -24.0
    k = -math.log(0.98) / float(half_life_days)
    w = a + (1.0 - a) * math.exp(-k * float(t_days))
    return max(float(w_min), float(w))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--half-life-days", type=float, default=15.0)
    ap.add_argument("--max-days", type=int, default=30)
    ap.add_argument("--w-min", type=float, default=0.01)
    ap.add_argument("--out", type=str, default="decay_0_30.png")
    args = ap.parse_args()

    H = float(args.half_life_days)
    w_min = float(args.w_min)

    days = [float(i) for i in range(0, int(args.max_days) + 1)]
    ws = [decay(t, H, w_min=w_min) for t in days]

    # 打印关键点
    def _p(t):
        print(f"t={t:>4} days -> w={decay(t, H, w_min=w_min):.6f}")

    print(f"half_life_days={H}, w_min={w_min}")
    _p(0)
    _p(H)
    _p(2 * H)
    _p(int(args.max_days))
    print("\n0~max_days values:")
    for t, w in zip([int(x) for x in days], ws):
        print(f"{t}\t{w:.6f}")

    # 画图
    try:
        import matplotlib.pyplot as plt

        plt.figure(figsize=(10, 4))
        plt.plot(days, ws, marker="o", linewidth=1)
        plt.title(f"Newton cooling decay (H={H}, w_min={w_min})")
        plt.xlabel("days_ago")
        plt.ylabel("decay")
        plt.ylim(bottom=0.0, top=1.05)
        plt.grid(True, alpha=0.3)
        out = Path(args.out).resolve()
        plt.tight_layout()
        plt.savefig(out, dpi=150)
        print(f"\nsaved plot: {out}")
    except Exception as e:
        print(f"\nplot skipped (matplotlib not available?): {e}")


if __name__ == "__main__":
    main()

