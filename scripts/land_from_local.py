"""Landing pela máquina local, para workspaces cujo serverless não tem saída para a internet.

Contas trial / Free Edition restringem o egress do serverless. Este script baixa as fontes na
sua máquina e as envia ao Volume do Unity Catalog com a Databricks CLI, no mesmo layout que os
notebooks 01 e 02 usariam. Depois disso, os jobs rodam normalmente: o 02 extrai os zips que
encontrar em landing/trips_zips/ e o 01 segue com os snapshots já enviados.

Uso:
    python scripts/land_from_local.py --catalog bikes_lakehouse --months 2024-06 2024-07 --snapshots 3
    (requer `databricks` no PATH, ou DATABRICKS_CLI_PATH apontando para o executável)
"""
import argparse
import json
import os
import subprocess
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

import requests

GBFS_ROOT = "https://gbfs.lyft.com/gbfs/2.3/bkn/gbfs.json"
TRIPS_BASE = "https://s3.amazonaws.com/tripdata"


def cli() -> str:
    return os.environ.get("DATABRICKS_CLI_PATH", "databricks")


def upload(local: Path, remote: str) -> None:
    print(f"  upload {local.name} -> {remote}")
    subprocess.run([cli(), "fs", "mkdir", remote.rsplit("/", 1)[0]], check=True)
    subprocess.run([cli(), "fs", "cp", "--overwrite", str(local), remote], check=True)


def land_gbfs(volume: str, tmp: Path, snapshots: int, interval: int) -> None:
    data = requests.get(GBFS_ROOT, timeout=30).json()["data"]
    feeds = {f["name"]: f["url"] for f in (data["feeds"] if "feeds" in data else data["en"]["feeds"])}
    plan = ["station_information", "system_information"] + ["station_status"] * snapshots
    for i, feed in enumerate(plan):
        now = datetime.now(timezone.utc)
        payload = requests.get(feeds[feed], timeout=30).json()
        name = f"{feed}_{now:%Y%m%dT%H%M%S%f}.json"
        local = tmp / name
        local.write_text(json.dumps(payload))
        upload(local, f"{volume}/gbfs/{feed}/{now:%Y-%m-%d}/{name}")
        if feed == "station_status" and i < len(plan) - 1:
            time.sleep(interval)


def download_resumable(url: str, dest: Path, attempts: int = 20) -> None:
    """Download com retomada (HTTP Range): conexões longas com o S3 às vezes param no meio."""
    total = int(requests.head(url, timeout=30).headers["Content-Length"])
    for attempt in range(1, attempts + 1):
        done = dest.stat().st_size if dest.exists() else 0
        if done >= total:
            return
        try:
            headers = {"Range": f"bytes={done}-"}
            with requests.get(url, headers=headers, stream=True, timeout=(15, 30)) as r:
                r.raise_for_status()
                with open(dest, "ab") as f:
                    for chunk in r.iter_content(4 << 20):
                        f.write(chunk)
        except requests.RequestException as e:
            print(f"  tentativa {attempt}: parou em {done / 1e6:.0f} MB ({type(e).__name__}), retomando")
            time.sleep(min(2 * attempt, 20))
        print(f"  {dest.stat().st_size / 1e6:.0f}/{total / 1e6:.0f} MB")
    if dest.stat().st_size < total:
        raise RuntimeError(f"download incompleto: {url}")


def land_trips(volume: str, tmp: Path, months: list[str]) -> None:
    for ym in months:
        compact = ym.replace("-", "")
        for suffix in ("citibike-tripdata.zip", "citibike-tripdata.csv.zip"):
            url = f"{TRIPS_BASE}/{compact}-{suffix}"
            if requests.head(url, timeout=30).status_code != 200:
                continue
            local = tmp / f"{compact}-{suffix}"
            print(f"download {url}")
            download_resumable(url, local)
            upload(local, f"{volume}/trips_zips/{local.name}")
            local.unlink()
            break
        else:
            print(f"mês {ym} não publicado")


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--catalog", default="bikes_lakehouse")
    p.add_argument("--months", nargs="*", default=[])
    p.add_argument("--snapshots", type=int, default=1)
    p.add_argument("--interval", type=int, default=60)
    p.add_argument("--skip-gbfs", action="store_true")
    args = p.parse_args()

    volume = f"dbfs:/Volumes/{args.catalog}/raw/landing"
    with tempfile.TemporaryDirectory() as d:
        tmp = Path(d)
        if not args.skip_gbfs:
            land_gbfs(volume, tmp, args.snapshots, args.interval)
        if args.months:
            land_trips(volume, tmp, args.months)
    print("concluído")


if __name__ == "__main__":
    main()
