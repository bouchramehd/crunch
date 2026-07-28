from __future__ import annotations

import csv
import os
import re
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType

DATA_ROOT = Path(os.getenv("DATA_ROOT", "./data"))
RAW_ROOT = DATA_ROOT / "raw"
OUT_ROOT = DATA_ROOT / "out"

SCHEMA = StructType([
    StructField("project", StringType(), False),
    StructField("title", StringType(), False),
    StructField("views", LongType(), False),
    StructField("bytes", LongType(), True),
])

EXCLUDED_PREFIXES = (
    "Spécial:", "Special:", "Wikipédia:", "Wikipedia:", "Catégorie:",
    "Category:", "Discussion:", "Talk:", "Utilisateur:", "User:",
    "Fichier:", "File:", "Modèle:", "Template:", "Portail:", "Portal:",
    "Aide:", "Help:", "MediaWiki:", "Projet:", "Project:",
)


def build_spark(app_name: str) -> SparkSession:
    return (
        SparkSession.builder
        .master("spark://localhost:7077")
        .appName(app_name)
        .config("spark.eventLog.enabled", "false")
        .getOrCreate()
    )


def read_pageviews(spark: SparkSession, month: str) -> DataFrame:
    if not re.fullmatch(r"\d{4}-\d{2}", month):
        raise ValueError("Le mois doit être au format AAAA-MM")

    pattern = str(RAW_ROOT / month / "*.gz")

    raw = spark.read.text(pattern).withColumn(
        "source_file", F.input_file_name()
    )

    parts = F.split(F.col("value"), " ")

    return (
        raw
        .filter(F.size(parts) >= 4)
        .select(
            parts.getItem(0).alias("project"),
            parts.getItem(1).alias("title"),
            parts.getItem(2).cast("long").alias("views"),
            parts.getItem(3).cast("long").alias("bytes"),
            "source_file",
        )
        .withColumn(
            "file_date",
            F.regexp_extract(
                "source_file",
                r"pageviews-(\d{8})-\d{6}\.gz$",
                1,
            ),
        )
        .withColumn("date", F.to_date("file_date", "yyyyMMdd"))
        .drop("file_date")
    )


def keep_french_wikipedia(df: DataFrame) -> DataFrame:
    return df.filter(F.col("project").isin("fr", "fr.m"))


def exclude_special_pages(df: DataFrame) -> DataFrame:
    condition = (
        F.col("title").isNotNull()
        & (F.col("title") != "-")
        & (~F.col("title").isin("Accueil_principal", "Main_Page"))
    )

    for prefix in EXCLUDED_PREFIXES:
        condition &= ~F.col("title").startswith(prefix)

    return df.filter(condition)


def utc_stamp() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def make_output_path(job_label: str, parallelism: int, stamp: str) -> Path:
    safe_job = re.sub(r"[^A-Za-z0-9_.-]+", "_", job_label)
    path = OUT_ROOT / f"{safe_job}_{stamp}_p{parallelism}"
    path.mkdir(parents=True, exist_ok=True)
    return path


def append_manifest(row: dict[str, object]) -> None:
    OUT_ROOT.mkdir(parents=True, exist_ok=True)

    manifest = OUT_ROOT / "runs.csv"

    fields = [
        "run_id",
        "ts_utc",
        "job",
        "month",
        "parallelism",
        "duration_s",
        "rows_in",
        "rows_out",
    ]

    write_header = not manifest.exists()

    with manifest.open("a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fields)

        if write_header:
            writer.writeheader()

        writer.writerow(row)