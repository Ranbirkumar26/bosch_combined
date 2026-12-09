"""Get the public datasets this project reads. Safe to run again: files already there are left alone.
    python scripts/fetch_data.py
Downloads the full BGL (about 57 MB, 709 MB unpacked) and OpenStack (about 5 MB) logs from LogHub's Zenodo record and
clones the LogHub 2,000-line samples. Only the file names listed below are ever written.
"""
import shutil
import subprocess
import sys
import tarfile
import tempfile
import urllib.request
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
ZENODO = "https://zenodo.org/records/8196385/files/{}?download=1"
ARCHIVES = {
    "BGL.zip": (ROOT / "data" / "raw" / "bgl", ["BGL.log"]),
    "OpenStack.tar.gz": (ROOT / "data" / "raw" / "openstack",
                         ["openstack_normal1.log", "openstack_normal2.log", "openstack_abnormal.log", "anomaly_labels.txt"]),
}


def members(archive):
    """-> (name inside the archive, open file) for every file in a .zip or .tar.gz"""
    if archive.suffix == ".zip":
        with zipfile.ZipFile(archive) as z:
            for info in z.infolist():
                if not info.is_dir():
                    with z.open(info) as f:
                        yield info.filename, f
    else:
        with tarfile.open(archive) as t:
            for info in t:
                if info.isfile():
                    yield info.name, t.extractfile(info)


def extract(archive, folder, wanted):
    """write only the wanted file names, flat into folder, whatever paths the archive claims."""
    folder.mkdir(parents=True, exist_ok=True)
    left = set(wanted)
    for name, f in members(archive):
        base = name.replace("\\", "/").rsplit("/", 1)[-1]
        if base in left:
            with open(folder / (base + ".part"), "wb") as out:
                shutil.copyfileobj(f, out)
            (folder / (base + ".part")).replace(folder / base)
            left.discard(base)
    if left:
        sys.exit(f"{archive.name} does not contain {sorted(left)}")


# Download and unpack the public datasets (LogHub and the OpenStack runs) into data/raw, skipping any that are already there.
def main():
    for name, (folder, wanted) in ARCHIVES.items():
        if all((folder / w).exists() for w in wanted):
            print(f"{name}: already unpacked in {folder.relative_to(ROOT)}")
            continue
        with tempfile.TemporaryDirectory() as tmp:
            archive = Path(tmp) / name
            print(f"downloading {name} ...", flush=True)
            urllib.request.urlretrieve(ZENODO.format(name), archive)
            extract(archive, folder, wanted)
        print(f"{name}: unpacked into {folder.relative_to(ROOT)}")

    hub = ROOT / "loghub"
    if not (hub / "HDFS" / "HDFS_2k.log").exists():
        subprocess.run(["git", "clone", "--depth", "1", "https://github.com/logpai/loghub.git", str(hub)], check=True)
    # the dashboard's dataset cards read the same 2k samples from their own folder
    for panel in ROOT.glob("Dashboard_code/*/"):
        for d in ("HDFS", "BGL", "OpenStack"):
            dest = panel / "data" / "external" / "loghub" / d
            if not dest.exists():
                shutil.copytree(hub / d, dest)
    print("done. Check what else is needed: python agents/preflight.py")


if __name__ == "__main__":
    main()
