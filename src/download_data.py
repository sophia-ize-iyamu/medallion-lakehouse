"""Downloads the source files listed in data/manifest.json and checks each SHA-256. A file already in the folder
is kept when its hash matches. Usage: python src/download_data.py --dest DIR"""
import argparse
import hashlib
import json
import os
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
MANIFEST = os.path.join(ROOT, "data", "manifest.json")
USER_AGENT = "medallion-lakehouse-download/1.0"


def sha256_file(path, chunk=1 << 20):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(chunk), b""):
            h.update(block)
    return h.hexdigest()


def verify(path, expected):
    got = sha256_file(path)
    if got != expected:
        raise ValueError(f"{os.path.basename(path)}: SHA-256 {got} doesn't match {expected}")
    return got


def fetch(url, path):
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    tmp = path + ".part"
    with urllib.request.urlopen(req, timeout=120) as r, open(tmp, "wb") as f:
        while block := r.read(1 << 20):
            f.write(block)
    os.replace(tmp, path)


def download(entries, dest):
    os.makedirs(dest, exist_ok=True)
    for e in entries:
        path = os.path.join(dest, e["name"])
        if os.path.exists(path):
            try:
                verify(path, e["sha256"])
                print(f"{e['name']}: present, SHA-256 matches")
                continue
            except ValueError:
                os.remove(path)
        fetch(e["url"], path)
        verify(path, e["sha256"])
        print(f"{e['name']}: downloaded, {os.path.getsize(path):,} bytes, SHA-256 matches")


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--dest", required=True)
    args = ap.parse_args(argv)
    with open(MANIFEST, encoding="utf-8") as f:
        download(json.load(f)["files"], args.dest)


if __name__ == "__main__":
    main()
