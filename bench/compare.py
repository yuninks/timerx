"""核对两组压测使用相同配置，并按场景生成 Markdown 表格。"""

import argparse
import json
from pathlib import Path
from statistics import mean

from summarize import CASES, summarize


def read_run(directory, name):
    path = directory / f"{name}.json"
    row = summarize(path)
    if not row["valid"]:
        raise ValueError(f"{path} 存在未通过的校验项")
    config = json.loads(path.read_text(encoding="utf-8"))["Config"]
    return config, row


def compare(before, after, names):
    pairs = []
    for name in names:
        old_config, old = read_run(before, name)
        new_config, new = read_run(after, name)
        if old_config != new_config:
            raise ValueError(f"{name} 前后参数不同")
        pairs.append((old, new))

    # 吞吐量取各轮算术平均，分位数逐轮列出，不合并分布。
    rates = [mean(row["per_second"] for row in group) for group in zip(*pairs)]
    delays = [" / ".join(str(row["start_p99_ms"]) for row in group)
              for group in zip(*pairs)]
    change = rates[1] / rates[0] - 1
    return (f"{rates[0]:.2f} | {rates[1]:.2f} | {change:+.2%} | "
            f"{delays[0]} | {delays[1]}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("before", type=Path)
    parser.add_argument("after", type=Path)
    parser.add_argument("--rounds", type=int, default=2)
    parser.add_argument("--extended", action="store_true", help="加入十万突发和一分钟稳态")
    args = parser.parse_args()
    if args.rounds < 1:
        parser.error("轮次必须为正数")

    scenarios = {case: [f"{case}-{i + 1}" for i in range(args.rounds)] for case in CASES}
    if args.extended:
        scenarios.update(burst100k=["burst100k"], minute=["minute"])
    print("| 场景 | 原版任务/秒 | 新版任务/秒 | 变化 | 原版启动 P99 毫秒 | 新版启动 P99 毫秒 |")
    print("|---|---:|---:|---:|---:|---:|")
    for case, names in scenarios.items():
        print(f"| {case} | {compare(args.before, args.after, names)} |")


if __name__ == "__main__":
    main()
