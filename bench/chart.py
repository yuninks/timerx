"""Build an SVG comparing actual completed IDs and backlog samples, stdlib only."""
import json
from pathlib import Path
import sys

out = Path(sys.argv[1])
svg = ['<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 1000 430" width="1000" height="430" role="img">',
       '<title>timerx 第一轮实测，集中到期完成进度与并发受限时的积压</title>',
       '<rect width="100%" height="100%" fill="#fbfcff"/>',
       '<g font-family="Microsoft YaHei, Noto Sans CJK SC, sans-serif">']


def label(x, y, text, size=13, color="#435469", anchor="start", weight=400):
    svg.append(f'<text x="{x}" y="{y}" fill="{color}" font-size="{size}" '
               f'text-anchor="{anchor}" font-weight="{weight}">{text}</text>')


def line(x1, y1, x2, y2, color="#dce4ed", width=1):
    svg.append(f'<path d="M{x1} {y1} L{x2} {y2}" stroke="{color}" stroke-width="{width}"/>')


def read(name):
    return json.loads((out / f"{name}-1.json").read_text(encoding="utf-8"))


def plot(x, title, units, ticks, ymax, series):
    width, bottom, height = 389, 326, 202
    label(x-36, 83, title, 18, "#152943", weight=700)
    label(x-36, 107, units)
    for i in range(5):
        y = bottom - i * height / 4
        line(x, y, x+width, y)
        label(x-9, y+5, f"{ymax*i//4:,}", anchor="end")
    seconds = ticks[-1]
    for tick in ticks:
        pos = x+tick*width/seconds
        label(pos, bottom+23, f"{tick:g}s", anchor="middle")
    for j, (name, color, samples) in enumerate(series):
        points = " ".join(f"{x+ms*width/(seconds*1000):.1f},{bottom-count*height/ymax:.1f}"
                          for ms, count in samples if ms <= seconds*1000)
        svg.append(f'<polyline points="{points}" stroke="{color}" fill="none" '
                   'stroke-width="2.8" stroke-linejoin="round"/>')
        left = x-25+j*145
        line(left, 387, left+20, 387, color, 3)
        label(left+26, 392, name)


label(30, 36, "timerx   /   首轮实测 · 从首个任务到期开始计时", 19, "#152943", weight=700)
runs = [read(k) for k in ("single", "dual", "shards")]
xmax = int(max(d["FinishMS"] for d in runs)/1000) + 1
plot(78, "一万个任务同时到期", "已完成的不同任务数", list(range(0, xmax, max(1, xmax//5)))+[xmax],
     10000, [(name, color, [(s["ElapsedMS"], s["Completed"]) for s in d["Samples"]])
             for name, color, d in zip(("单机单实例", "单机双实例", "集群三分片"),
                                       ("#315eaa", "#098777", "#9943a8"), runs)])
limited = read("limited")
xmax = 4 * (int(limited["FinishMS"]/4000)+1)
ymax = 400 * (limited["PeakBacklog"]//400+1)
plot(570, "每秒到期 1,000 个，持续 5 秒", "已到期、尚未领取的任务数 · 10 个 Worker，每次等待 20ms",
     [xmax*i/4 for i in range(5)], ymax,
     [("到期积压", "#c85921", [(s["ElapsedMS"], s["Due"]+s["Ready"])
                                for s in limited["Samples"]])])
svg.append("</g></svg>")
(out / "comparison.svg").write_text("\n".join(svg), encoding="utf-8")

