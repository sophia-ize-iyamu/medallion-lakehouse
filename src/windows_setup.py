"""Windows only, when HADOOP_HOME isn't set: downloads the Delta Lake jars from Maven Central with SHA-256 checks
and compiles the file system shim in java/ with the JDK. Point MEDALLION_JARS at the folder afterwards.
Usage: python src/windows_setup.py --jars DIR"""
import argparse
import glob
import os
import shutil
import subprocess
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from download_data import download  # noqa: E402

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
MAVEN = "https://repo1.maven.org/maven2/io/delta"
JARS = [
    {"name": "delta-spark_4.3_2.13-4.5.0.jar", "url": f"{MAVEN}/delta-spark_4.3_2.13/4.5.0/delta-spark_4.3_2.13-4.5.0.jar",
     "sha256": "2b764b00df8992ed9443aa7bd2a22c8de3ac09678ffa5b64875fa5f7fbbe8f14"},
    {"name": "delta-storage-4.5.0.jar", "url": f"{MAVEN}/delta-storage/4.5.0/delta-storage-4.5.0.jar",
     "sha256": "995fb0ddb2b4bcbde287abe5094d75fb460df5b3e343e2a7bb2accd6b838a25e"},
]


def jdk_tool(name):
    found = shutil.which(name)
    if found:
        return found
    home = os.environ.get("JAVA_HOME")
    if home and os.path.exists(os.path.join(home, "bin", name + ".exe")):
        return os.path.join(home, "bin", name + ".exe")
    raise SystemExit(f"{name} not found: install a JDK 17 or later and set JAVA_HOME")


def build_shim(dest):
    import pyspark
    api = glob.glob(os.path.join(os.path.dirname(pyspark.__file__), "jars", "hadoop-client-api-*.jar"))
    if not api:
        raise SystemExit("hadoop-client-api jar not found in the pyspark package")
    sources = glob.glob(os.path.join(ROOT, "java", "lakehouse", "winfs", "*.java"))
    with tempfile.TemporaryDirectory() as classes:
        subprocess.run([jdk_tool("javac"), "--release", "17", "-cp", api[0], "-d", classes, *sources], check=True)
        subprocess.run([jdk_tool("jar"), "cf", os.path.join(dest, "lakehouse-winfs.jar"), "-C", classes, "."],
                       check=True)
    print("lakehouse-winfs.jar: built")


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--jars", required=True)
    args = ap.parse_args(argv)
    download(JARS, args.jars)
    build_shim(args.jars)


if __name__ == "__main__":
    main()
