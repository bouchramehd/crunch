#!/usr/bin/env python3
from __future__ import annotations

import argparse
from datetime import datetime, timedelta
from pathlib import Path
import urllib.request


def download(url, output):
    headers = {
        "User-Agent": "Mozilla/5.0"
    }

    req = urllib.request.Request(url, headers=headers)

    with urllib.request.urlopen(req) as response:
        with open(output, "wb") as f:
            f.write(response.read())


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("start", help="Premier jour, format AAAA-MM-JJ")
    parser.add_argument("--days", type=int, default=7)
    parser.add_argument("--root", default="data/raw")
    args = parser.parse_args()

    start = datetime.strptime(args.start, "%Y-%m-%d")
    month = start.strftime("%Y-%m")

    target = Path(args.root) / month
    target.mkdir(parents=True, exist_ok=True)

    total = args.days * 24
    current = 0

    for day_offset in range(args.days):
        day = start + timedelta(days=day_offset)

        for hour in range(24):
            current += 1

            filename = f"pageviews-{day:%Y%m%d}-{hour:02d}0000.gz"

            url = (
                f"https://dumps.wikimedia.org/other/pageviews/"
                f"{day:%Y}/{day:%Y-%m}/{filename}"
            )

            output = target / filename

            if output.exists() and output.stat().st_size > 0:
                print(f"[{current}/{total}] déjà présent : {filename}")
                continue

            print(f"[{current}/{total}] téléchargement : {filename}")

            try:
                download(url, output)
            except Exception as e:
                print(f"Erreur : {e}")


if __name__ == "__main__":
    main()