import argparse
from pathlib import Path
from xml.sax.saxutils import escape

LABELS = [
    ("Alert or request", "告警或请求", "Trigger · API · CLI", "触发器 · API · CLI"),
    ("Work engine", "Work 引擎", "Goals · stages · Runs", "目标 · 阶段 · Run"),
    ("Evidence", "证据与假设", "SRE plugins · metrics", "SRE 插件 · 指标"),
    ("Authorization", "授权检查", "Scope · budget · approval", "范围 · 预算 · 审批"),
    ("Action runtime", "动作运行时", "Record · dispatch · inspect", "记录 · 下发 · 核实"),
    ("Recovery check", "恢复验证", "SLO · stable window", "SLO · 稳定窗口"),
]


def diagram(zh):
    title = "事故处置架构" if zh else "Incident response architecture"
    text = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 960 384" role="img" aria-label="{title}">',
            f"<title>{title}</title>",
            '<rect width="960" height="384" rx="18" fill="#101c32"/>',
            '<defs><marker id="tip" markerWidth="7" markerHeight="7" refX="6" refY="3" orient="auto">'
            '<path d="M0 0L6 3L0 6Z" fill="#86b9f8"/></marker></defs>',
            '<g font-family="system-ui, sans-serif" text-anchor="middle">']

    def label(x, y, value, size=17, color="#c1d5ef", weight=400):
        text.append(f'<text x="{x}" y="{y}" font-size="{size}" font-weight="{weight}" '
                    f'fill="{color}">{escape(value)}</text>')

    for n, names in enumerate(LABELS):
        x, y = [30, 345, 660, 660, 345, 30][n], 30 if n < 3 else 166
        text.append(f'<rect x="{x}" y="{y}" width="270" height="94" rx="12" fill="#1c3150" stroke="#365678"/>')
        label(x + 135, y + 39, names[int(zh)], 21, "#72e4cb" if n == 5 else "#f0f6ff", 600)
        label(x + 135, y + 69, names[2 + int(zh)])
    for path in ("M300 77H338", "M615 77H653", "M795 124V159", "M660 213H622", "M345 213H307"):
        text.append(f'<path d="{path}" stroke="#86b9f8" stroke-width="2.5" marker-end="url(#tip)"/>')
    text.append('<rect x="30" y="290" width="900" height="67" rx="12" fill="#132c3e" stroke="#35716f"/>')
    label(480, 317, "持久化状态与事件账本" if zh else "Durable state and event ledger", 19, "#72e4cb", 600)
    label(480, 342, "本地 SQLite   ·   团队 PostgreSQL   ·   跨进程通知 NATS JetStream" if zh
          else "Local SQLite   ·   Shared PostgreSQL   ·   Cross-process notifications via NATS JetStream")
    return "\n".join([*text, "</g>", "</svg>", ""])


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--write", action="store_true")
    args = parser.parse_args()
    for suffix in ["", ".zh-CN"]:
        dest = Path(f"docs/images/architecture{suffix}.svg")
        data = diagram(bool(suffix))
        if args.write:
            dest.write_text(data)
        elif dest.read_text() != data:
            raise SystemExit(f"Regenerate {dest} with --write")
