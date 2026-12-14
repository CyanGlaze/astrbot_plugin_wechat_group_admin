"""面板静态检查：内联 JS 语法(node --check)、HTML 结构、JS 引用的 id 都存在。"""
import re
import shutil
import subprocess
import sys
import tempfile
from html.parser import HTMLParser
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
HTML = ROOT / "pages" / "dashboard" / "index.html"


class Checker(HTMLParser):
    VOID = {"meta", "br", "img", "input", "hr", "link", "option"}

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.stack = []
        self.errors = []

    def handle_starttag(self, tag, attrs):
        if tag not in self.VOID:
            self.stack.append((tag, self.getpos()))

    def handle_endtag(self, tag):
        if tag in self.VOID:
            return
        if not self.stack:
            self.errors.append(f"多余闭合 </{tag}> at {self.getpos()}")
            return
        t, pos = self.stack.pop()
        if t != tag:
            self.errors.append(f"标签不匹配 <{t}>({pos}) 被 </{tag}> 闭合")


def test_html_structure():
    text = HTML.read_text(encoding="utf-8")
    c = Checker()
    c.feed(text)
    if c.stack:
        c.errors.append(f"未闭合标签: {[t for t, _ in c.stack]}")
    assert not c.errors, "\n".join(c.errors)
    print("OK test_html_structure")


def test_ids():
    text = HTML.read_text(encoding="utf-8")
    m = re.search(r"<script>\n(.*?)</script>", text, re.S)
    assert m, "未找到内联 script"
    js = m.group(1)
    ids_html = set(re.findall(r'id="([^"]+)"', text))
    ids_js = set(re.findall(r'\$\("#([A-Za-z0-9_-]+)"\)', js))
    missing = ids_js - ids_html
    assert not missing, f"JS 引用了不存在的 id: {missing}"
    print("OK test_ids")


def test_js_syntax():
    if not shutil.which("node"):
        print("SKIP test_js_syntax (node 不可用)")
        return
    text = HTML.read_text(encoding="utf-8")
    m = re.search(r"<script>\n(.*?)</script>", text, re.S)
    assert m, "未找到内联 script"
    with tempfile.NamedTemporaryFile("w", suffix=".js", delete=False, encoding="utf-8") as f:
        f.write(m.group(1))
        path = f.name
    try:
        r = subprocess.run(["node", "--check", path], capture_output=True, text=True)
        assert r.returncode == 0, f"JS 语法错误: {r.stderr}"
    finally:
        Path(path).unlink(missing_ok=True)
    print("OK test_js_syntax")


if __name__ == "__main__":
    test_html_structure()
    test_ids()
    test_js_syntax()
