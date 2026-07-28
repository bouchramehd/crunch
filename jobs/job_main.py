from __future__ import annotations

import argparse
import time
from datetime import datetime, timezone

from pyspark.sql import functions as F

from lib import (
    append_manifest,
    build_spark,
    exclude_special_pages,
    keep_french_wikipedia,
    make_output_path,
    read_pageviews,
    utc_stamp,
)


def run_top100(month: str) -> None:
    spark = build_spark(f"top100-{month}")
    started = time.perf_counter()
    stamp = utc_stamp()
    ts_utc = datetime.now(timezone.utc).isoformat()
    parallelism = spark.sparkContext.defaultParallelism

    df = read_pageviews(spark, month).cache()
    rows_in = df.count()
    result = (
        exclude_special_pages(keep_french_wikipedia(df))
        .groupBy("title")
        .agg(F.sum("views").alias("views_7d"))
        .orderBy(F.desc("views_7d"), F.asc("title"))
        .limit(100)
    )
    rows_out = result.count()
    output = make_output_path("top100", parallelism, stamp)
    result.coalesce(1).write.mode("errorifexists").option("header", True).csv(str(output))

    duration = round(time.perf_counter() - started, 3)
    append_manifest({
        "run_id": f"top100_{stamp}", "ts_utc": ts_utc, "job": "top100",
        "month": month, "parallelism": parallelism, "duration_s": duration,
        "rows_in": rows_in, "rows_out": rows_out,
    })
    spark.stop()


def run_monument(month: str, title: str) -> None:
    spark = build_spark(f"monument-{title}-{month}")
    started = time.perf_counter()
    stamp = utc_stamp()
    ts_utc = datetime.now(timezone.utc).isoformat()
    parallelism = spark.sparkContext.defaultParallelism

    df = read_pageviews(spark, month).cache()
    rows_in = df.count()
    result = (
        keep_french_wikipedia(df)
        .filter(F.col("title") == title)
        .groupBy("date")
        .agg(F.sum("views").alias("views"))
        .orderBy("date")
    )
    rows_out = result.count()
    job_label = f"monument_{title}"
    output = make_output_path(job_label, parallelism, stamp)
    result.coalesce(1).write.mode("errorifexists").option("header", True).csv(str(output))

    duration = round(time.perf_counter() - started, 3)
    append_manifest({
        "run_id": f"{job_label}_{stamp}", "ts_utc": ts_utc, "job": job_label,
        "month": month, "parallelism": parallelism, "duration_s": duration,
        "rows_in": rows_in, "rows_out": rows_out,
    })
    spark.stop()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="job", required=True)
    p_top = sub.add_parser("top100")
    p_top.add_argument("month")
    p_mon = sub.add_parser("monument")
    p_mon.add_argument("month")
    p_mon.add_argument("title")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    if args.job == "top100":
        run_top100(args.month)
    else:
        run_monument(args.month, args.title)
