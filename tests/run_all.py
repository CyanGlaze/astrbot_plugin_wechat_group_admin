"""一键跑全部测试：python tests/run_all.py"""
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
FILES = ["test_diff.py", "test_clients.py", "test_group_note.py", "test_panel.py"]

failed = []
for name in FILES:
    r = subprocess.run([sys.executable, str(HERE / name)], capture_output=True, text=True)
    print(f"=== {name} ===")
    print((r.stdout or r.stderr).strip())
    if r.returncode != 0:
        failed.append(name)

if failed:
    print(f"\n❌ 失败: {failed}")
    sys.exit(1)
print("\n✅ 全部测试通过")
