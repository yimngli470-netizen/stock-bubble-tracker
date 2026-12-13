"""Check the frozen comparison, optionally replaying it without touching the originals."""

import argparse
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
from zipfile import ZipFile


ROOT = Path(__file__).resolve().parent
HASHES = json.loads((ROOT / "checksums.json").read_text())


def check(folder, expected):
    for name, digest in expected.items():
        path = folder / name
        if not path.is_file():
            raise SystemExit(f"Missing {name}. See README.md for the required files.")
        if hashlib.sha256(path.read_bytes()).hexdigest() != digest:
            raise SystemExit(f"SHA-256 mismatch for {name}.")


def replay(folder, archive):
    data = folder / "data"
    data.mkdir()
    for asset in ("BTC", "ETH"):
        for name in (f"yahoo_{asset}_daily.json", f"site_{asset}.json"):
            if archive is None:
                source = ROOT / "data" / name
                if not source.is_file():
                    raise SystemExit(f"Missing data/{name}. Supply the original ZIP with --archive.")
                shutil.copyfile(source, data / name)
            else:
                member = f"research/{ROOT.name}/data/{name}"
                try:
                    (data / name).write_bytes(archive.read(member))
                except KeyError:
                    raise SystemExit(f"Missing {member} in archive.") from None
    check(data, HASHES["inputs"])
    shutil.copyfile(ROOT / "compare.py", folder / "compare.py")
    subprocess.run([sys.executable, "compare.py"], cwd=folder, check=True, stdout=subprocess.DEVNULL)
    results = {**HASHES["shared_results"], **HASHES["local_results"]}
    check(folder, results)
    print(f"All {len(results)} replayed files match the September run byte for byte.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--replay", action="store_true", help="Rerun with the four original JSON inputs.")
    parser.add_argument("--archive", type=Path, help="Read inputs from the original study ZIP.")
    args = parser.parse_args()
    if args.archive and not args.replay:
        parser.error("--archive requires --replay")
    check(ROOT, HASHES["shared_results"])
    print(f'Checked {len(HASHES["shared_results"])} published result files against SHA-256 digests.')
    if args.replay:
        with tempfile.TemporaryDirectory() as tmp:
            if args.archive:
                with ZipFile(args.archive) as archive:
                    replay(Path(tmp), archive)
            else:
                replay(Path(tmp), None)


if __name__ == "__main__":
    main()
