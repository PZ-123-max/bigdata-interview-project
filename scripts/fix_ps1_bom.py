"""把 PowerShell 脚本统一转成 UTF-8 with BOM + CRLF。

为什么必须这样：
    Windows PowerShell 5.1 在没有 BOM 时会按系统 ANSI 代码页（中文系统是 GBK）
    解析 .ps1 文件。脚本里的中文注释会被 GBK 解得乱七八糟，而且经常连带
    把后面的引号吃掉，报出完全莫名其妙的语法错误，比如：
        Unexpected token '2' in expression or statement.
        Missing closing ')' in expression.
    —— 看起来像语法写错了，实际是编码问题。

用法：
    python scripts/fix_ps1_bom.py                 # 处理 scripts/ 下所有 .ps1
    python scripts/fix_ps1_bom.py a.ps1 b.ps1     # 处理指定文件
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.stdout.reconfigure(encoding="utf-8")

BOM = b"\xef\xbb\xbf"
ROOT = Path(__file__).resolve().parent.parent


def fix(path: Path) -> str:
    raw = path.read_bytes()
    if raw.startswith(BOM):
        raw = raw[len(BOM):]
    text = raw.decode("utf-8")
    text = text.replace("\r\n", "\n").replace("\r", "\n")
    data = BOM + text.replace("\n", "\r\n").encode("utf-8")
    if data == path.read_bytes():
        return "skip"
    path.write_bytes(data)
    return "fixed"


def main(argv: list[str]) -> int:
    targets = [Path(a) for a in argv] if argv else sorted((ROOT / "scripts").glob("*.ps1"))
    if not targets:
        print("没找到 .ps1 文件")
        return 1
    for p in targets:
        if not p.exists():
            print(f"[MISS] {p}")
            continue
        print(f"[{fix(p).upper():5}] {p.name}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
