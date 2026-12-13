import html
import re
import subprocess
import sys
import xml.etree.ElementTree as ET
from pathlib import Path
from urllib.parse import unquote, urlsplit


ROOT = Path(__file__).resolve().parents[2]
LINK = re.compile(r'\]\(([^)\s]+)\)|(?:src|href)="([^"]+)"')
README = ["README.md", "README.zh-CN.md"]
DOCS = README + ["docs/reference.md", "docs/reference.zh-CN.md", "docs/distribution.md",
                  "docs/evaluation.md", "bench/benchmark.md", "CHANGELOG.md", "ROADMAP.md",
                  "CONTRIBUTING.md", "SECURITY.md", "plugins/sre/OPERATIONS.zh-CN.md"]


def slug(heading):
    return re.sub(r"[^\w -]", "", heading.lower()).strip().replace(" ", "-")


def check_link(source, link, files):
    url = urlsplit(html.unescape(link))
    if url.scheme == "https" and url.hostname:
        return
    if url.scheme or url.netloc or url.path.startswith("/"):
        raise ValueError(f"{source}: invalid URL {link}")
    target = (source.parent / unquote(url.path)).resolve() if url.path else source
    path = target.relative_to(ROOT).as_posix()
    if path not in files and not any(f.startswith(path + "/") for f in files):
        raise ValueError(f"{source}: missing or untracked target {link}")
    if url.fragment:
        headings = re.findall(r"^#{1,6} (.+)$", target.read_text(), re.M)
        if unquote(url.fragment) not in {slug(h) for h in headings}:
            raise ValueError(f"{source}: unknown anchor {link}")
    if path.endswith(".svg"):
        ET.parse(target)
    elif path.endswith((".png", ".gif")):
        with target.open("rb") as inp:
            if not inp.read(8).startswith((b"\x89PNG\r\n\x1a\n", b"GIF8")):
                raise ValueError(f"invalid media {path}")


def parity(en, zh):
    headings = [re.findall(r"^## (.+)$", text, re.M) for text in (en, zh)]
    if headings != [["Quick start", "How it works", "Incident replay", "Deployment", "Contributing"],
                    ["快速开始", "处置流程", "事故回放", "部署方式", "参与贡献"]]:
        raise ValueError("review both navigation menus and section names")
    for pattern in [r"```bash\n(.*?)```", r"`([^`\n]+)`", r'<img [^>]*src="([^"]+)"', r"!\[.*?\]\((.*?)\)"]:
        left = re.findall(pattern, en, re.S)
        right = re.findall(pattern, zh.replace(".zh-CN.", "."), re.S)
        if pattern.startswith("`("):
            left.sort()
            right.sort()
        if left != right:
            raise ValueError(f"README examples, commands or media differ for {pattern}")
    go = re.search(r"^go (\S+)$", (ROOT / "go.mod").read_text(), re.M).group(1)
    if f"Go-{go}-" not in en:
        raise ValueError("update the Go badge")


def main():
    files = set(subprocess.check_output(["git", "ls-files", "-z"], cwd=ROOT).decode().split("\0"))
    parity(*[(ROOT / f).read_text() for f in README])
    for name in DOCS:
        source = ROOT / name
        text = source.read_text()
        if text.count("```") % 2:
            raise ValueError(f"{name}: unclosed code block")
        prose = re.sub(r"```.*?```|`[^`\n]*`", "", text, flags=re.S)
        for md, attr in LINK.findall(prose):
            check_link(source, md or attr, files)
    print(f"Checked {len(DOCS)} documents and bilingual README parity")


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError) as err:
        sys.exit(str(err))
