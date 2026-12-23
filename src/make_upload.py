"""Builds github-upload/: the publishable files only, with no data, caches or virtual environments.
Usage: python -X utf8 src/make_upload.py"""
import shutil
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DEST = ROOT / "github-upload"
FILES = ["README.md", "requirements.txt", ".gitignore", "pytest.ini", "databricks.yml", "make_figures.py",
         "paperfig.py"]
DIRS = ["src", "tests", "results", "figures", "data", "resources", "workflows", "java"]
SKIP_DIRS = {"__pycache__", ".pytest_cache", ".venv", "lake", "previews"}
SKIP_SUFFIXES = {".pyc", ".parquet", ".jar", ".class", ".png"}


def main():
    if DEST.exists():
        shutil.rmtree(DEST)
    copied = 0
    DEST.mkdir(parents=True)
    for name in FILES:
        shutil.copy2(ROOT / name, DEST / name)
        copied += 1
    for d in DIRS:
        for p in sorted((ROOT / d).rglob("*")):
            rel = p.relative_to(ROOT)
            if p.is_dir() or SKIP_DIRS & set(rel.parts) or p.suffix in SKIP_SUFFIXES:
                continue
            out = DEST / rel
            out.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(p, out)
            copied += 1
    print(f"{copied} files in github-upload")


if __name__ == "__main__":
    main()
