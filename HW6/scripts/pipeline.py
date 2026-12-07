#!/usr/bin/env python3
"""HW6: local PySpark + Iceberg SQL; run once against an empty warehouse.

JAVA_HOME="$PWD/HW4/.runtime/native/java/Contents/Home" SPARK_LOCAL_IP=127.0.0.1 \
  HW6/.venv/bin/python HW6/scripts/pipeline.py --input HW3/it_vacancies_2024.csv

A completed run is immutable. Use a different --warehouse, --catalog-db and
--output-dir for another run; existing tables are never silently overwritten.
"""
from __future__ import annotations

import argparse
import csv
from datetime import date, datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[2]
DEFAULT_HW6 = ROOT / "HW6"


def arguments():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--input", type=Path, default=ROOT / "HW3/it_vacancies_2024.csv")
    p.add_argument("--warehouse", type=Path, default=DEFAULT_HW6 / ".runtime/warehouse")
    p.add_argument("--catalog-db", type=Path, default=DEFAULT_HW6 / ".runtime/catalog.db")
    p.add_argument("--output-dir", type=Path, default=DEFAULT_HW6 / "results")
    p.add_argument("--hw3-results", type=Path, default=ROOT / "HW3/results")
    p.add_argument("--as-of-date", type=date.fromisoformat, default=date.today())
    p.add_argument("--master", default="local[2]")
    p.add_argument("--iceberg-jar", "--jar", type=Path, default=DEFAULT_HW6 / ".runtime/jars/iceberg-spark-runtime-3.5_2.12-1.7.2.jar", help="Iceberg runtime JAR (falls back to Maven when absent)")
    return p.parse_args()


def json_file(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8")


def rows(frame):
    return [r.asDict(recursive=True) for r in frame.collect()]


def csv_file(path, values, fields=None):
    values = list(values)
    if not values and fields is None:
        return
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields or list(values[0]))
        writer.writeheader()
        for value in values:
            writer.writerow({k: json.dumps(v, ensure_ascii=False) if isinstance(v, (list, dict)) else v
                             for k, v in value.items()})


def file_hash(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def build_spark(args):
    from pyspark.sql import SparkSession
    conf = (SparkSession.builder.appName("HW6-variant-9-Iceberg-SQL").master(args.master)
            .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
            .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.local.type", "hadoop")
            .config("spark.sql.catalog.local.warehouse", args.warehouse.as_uri())
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "4")
            .config("spark.default.parallelism", "2")
            .config("spark.sql.ansi.enabled", "false")
            .config("spark.ui.enabled", "false"))
    if args.iceberg_jar and args.iceberg_jar.is_file():
        conf = conf.config("spark.jars", str(args.iceberg_jar.resolve()))
    else:
        conf = conf.config("spark.jars.packages", "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.7.2")
    spark = conf.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def make_silver(spark, args):
    from pyspark.sql import functions as F, types as T
    # The exact HW3 selector runs on Spark workers, preserving the approved variant.
    spark.sparkContext.addPyFile(str(ROOT / "HW3/scripts/common.py"))

    @F.udf(T.BooleanType())
    def variant(name, role, key_skills, description):
        from common import is_variant
        return bool(is_variant(dict(name=name or "", role=role or "", key_skills=key_skills or "",
                                    description=description or "")))

    selected = spark.table("local.bronze.vacancies").where(
        variant("name", "role", "key_skills", "description"))
    selected.createOrReplaceTempView("selected_raw")
    typed = spark.sql(r"""
        SELECT *, CAST(vacancy_id AS BIGINT) AS vacancy_id_number,
          CAST(employer_id AS BIGINT) AS employer_id_number,
          to_date(published_at, 'yyyy-MM-dd') AS publication_date,
          to_date(snapshot_date, 'yyyy-MM-dd') AS snapshot_day,
          CAST(salary_from AS DOUBLE) AS salary_from_number,
          CAST(salary_to AS DOUBLE) AS salary_to_number,
          upper(trim(coalesce(currency, ''))) AS salary_currency,
          CASE lower(trim(gross)) WHEN 'true' THEN true WHEN 'false' THEN false END AS salary_gross,
          array_sort(array_distinct(filter(transform(split(coalesce(key_skills, ''), ';'),
            x -> lower(trim(regexp_replace(x, '[ \\t\\r\\n\\f\\x0B]+', ' ')))), x -> x <> ''))) AS skills
        FROM selected_raw
    """)
    typed.createOrReplaceTempView("typed_raw")
    typed = spark.sql("""
        SELECT *,
          CASE WHEN salary_from_number > 0 AND NOT isnan(salary_from_number)
            AND abs(salary_from_number) <> CAST('Infinity' AS DOUBLE)
            THEN salary_from_number END AS positive_from,
          CASE WHEN salary_to_number > 0 AND NOT isnan(salary_to_number)
            AND abs(salary_to_number) <> CAST('Infinity' AS DOUBLE)
            THEN salary_to_number END AS positive_to
        FROM typed_raw
    """)
    typed.createOrReplaceTempView("positive_raw")
    typed = spark.sql("""
        SELECT *, CASE WHEN positive_from IS NOT NULL AND positive_to IS NOT NULL
          THEN (positive_from + positive_to)/2 ELSE coalesce(positive_from, positive_to) END AS salary_midpoint
        FROM positive_raw
    """)
    typed.createOrReplaceTempView("midpoint_raw")
    cleaned = spark.sql("""
        SELECT *,
          CASE WHEN salary_currency IN ('RUR', 'RUB') AND salary_gross = false
               THEN salary_midpoint END AS legacy_salary,
          CASE WHEN salary_currency IN ('RUR', 'RUB') AND salary_gross IS NOT NULL
               THEN salary_midpoint * CASE WHEN salary_gross THEN 0.87 ELSE 1.0 END END AS candidate_salary_net
        FROM midpoint_raw
    """)
    # DQ1: без источника, ID, названия или роли вакансию нельзя надёжно определить.
    # Помечаем строку, но сохраняем её для честной сверки частот с ДЗ3.
    missing = (F.trim(F.coalesce(F.col("source"), F.lit(""))) == "") | F.col("vacancy_id_number").isNull() | (
        F.trim(F.coalesce(F.col("name"), F.lit(""))) == "") | F.col("role").isNull()
    # DQ2: неверная дата или дата из будущего исказит месячные партиции.
    # Заменяем её на null, исходную строку даты сохраняем.
    bad_date = F.col("publication_date").isNull() | (F.col("publication_date") > F.lit(args.as_of_date))
    # DQ3: границы зарплаты должны быть конечными положительными числами.
    # При неверном числе обнуляем зарплату, сама вакансия участвует в частотах.
    bad_number = F.lit(False)
    for raw, valid in (("salary_from", "positive_from"), ("salary_to", "positive_to")):
        present = F.trim(F.coalesce(F.col(raw), F.lit(""))) != ""
        bad_number = bad_number | (present & F.col(valid).isNull())
    # DQ4: нижняя граница выше верхней — вероятная ошибка источника.
    # Обнуляем зарплату, границы самостоятельно не переставляем.
    reversed_bounds = (F.col("positive_from") > F.col("positive_to"))
    # DQ5: зарплата на руки вне 10 000–2 000 000 рублей выглядит подозрительно.
    # Границы включены; выброс теряет только зарплату, а не место в выборке.
    out_of_range = F.col("candidate_salary_net").isNotNull() & ~F.col("candidate_salary_net").between(10000, 2000000)
    # DQ6: пустые навыки, повторы, регистр и пробелы по краям дробят стеки.
    # Проверяем результат нормализации перед построением сочетаний.
    bad_skills = F.expr("exists(skills, x -> x = '' OR x <> lower(x) OR x <> trim(x))") | (
        F.size("skills") != F.size(F.array_distinct("skills")))
    # DQ7: без признака gross или курса валют пересчёт нельзя воспроизвести.
    # Неизвестный gross и нерублёвые зарплаты остаются null.
    has_salary = F.col("salary_midpoint").isNotNull()
    bad_gross = has_salary & F.col("salary_gross").isNull()
    other_currency = has_salary & ~F.col("salary_currency").isin("RUR", "RUB")
    checks = {"missing_required": missing, "invalid_or_future_date": bad_date,
              "invalid_salary_number": bad_number, "reversed_salary_bounds": reversed_bounds,
              "salary_outside_range": out_of_range, "invalid_normalized_skills": bad_skills,
              "unknown_gross": bad_gross, "non_ruble_salary": other_currency}
    for name, condition in checks.items():
        cleaned = cleaned.withColumn("dq_" + name, F.coalesce(condition, F.lit(False)))
    cleaned = (cleaned.withColumn("salary_net", F.when(~(F.col("dq_invalid_salary_number") |
               F.col("dq_reversed_salary_bounds") | F.col("dq_salary_outside_range")), F.col("candidate_salary_net")))
               .withColumn("publication_date", F.when(~F.col("dq_invalid_or_future_date"), F.col("publication_date"))))
    cleaned.createOrReplaceTempView("cleaned_selected")
    spark.sql("""CREATE TABLE local.silver.vacancies USING iceberg
        PARTITIONED BY (months(publication_date)) TBLPROPERTIES ('format-version'='2',
        'write.format.default'='parquet') AS SELECT * FROM cleaned_selected""")
    silver = spark.table("local.silver.vacancies").cache()
    dq = silver.agg(*[F.sum(F.col("dq_" + name).cast("long")).alias(name) for name in checks]).first().asDict()
    # DQ8: повтор (source, vacancy_id) завысит частоты стеков.
    # При дубликатах останавливаем расчёт: правило удаления требует решения.
    duplicates = silver.groupBy("source", "vacancy_id").count().where("count > 1")
    dq["duplicate_identity_groups"] = duplicates.count()
    if dq["duplicate_identity_groups"]:
        raise ValueError("Duplicate vacancy identities found; inspect data before choosing deduplication")
    dq["selected_rows"] = silver.count()
    dq["with_skills"] = silver.where("size(skills) > 0").count()
    dq["legacy_salary_rows"] = silver.where("legacy_salary IS NOT NULL").count()
    dq["net_salary_rows"] = silver.where("salary_net IS NOT NULL").count()
    dq["gross_converted_rows"] = silver.where("salary_gross = true AND salary_net IS NOT NULL").count()
    examples = {}
    for name in checks:
        examples[name] = rows(silver.where("dq_" + name).select("source", "vacancy_id", "name", "published_at",
            "salary_from", "salary_to", "currency", "gross", "candidate_salary_net", "salary_net").limit(5))
    json_file(args.output_dir / "dq_checks.json", {"counts": dq, "examples": examples,
              "policy": "Keep vacancies and flags; null invalid salaries and dates; do not impute FX or tax flag.",
              "tax_assumption": "For the 2024 dataset gross=true means 13% NDFL: net=gross*0.87."})
    return silver, dq


def aggregate_stacks(spark):
    # Explode combinations in Spark SQL: strict increasing positions guarantee
    # exactly one occurrence of every unordered 1-, 2- and 3-skill stack per job.
    spark.table("local.silver.vacancies").createOrReplaceTempView("silver_input")
    single = spark.sql("""SELECT array(a) AS skills, salary_net, legacy_salary FROM silver_input
                           LATERAL VIEW posexplode(skills) x AS i, a""")
    pairs = spark.sql("""SELECT array(a,b) AS skills, salary_net, legacy_salary FROM silver_input
                          LATERAL VIEW posexplode(skills) x AS i, a
                          LATERAL VIEW posexplode(skills) y AS j, b WHERE i < j""")
    triples = spark.sql("""SELECT array(a,b,c) AS skills, salary_net, legacy_salary FROM silver_input
                          LATERAL VIEW posexplode(skills) x AS i, a
                          LATERAL VIEW posexplode(skills) y AS j, b
                          LATERAL VIEW posexplode(skills) z AS k, c WHERE i < j AND j < k""")
    single.unionByName(pairs).unionByName(triples).createOrReplaceTempView("all_stacks")
    aggregate = spark.sql("""SELECT size(skills) AS stack_size, skills, count(*) AS frequency,
        count(salary_net) AS n_salary, percentile(salary_net, 0.5) AS exact_median_salary,
        count(legacy_salary) AS legacy_n_salary, percentile(legacy_salary, 0.5) AS legacy_median_salary
        FROM all_stacks GROUP BY skills""").cache()
    aggregate.count()
    aggregate.createOrReplaceTempView("stack_statistics")
    return aggregate


def verify_hw3(spark, args, aggregate):
    from pyspark.sql import functions as F
    comparison = []
    summaries = []
    for k in (1, 2, 3):
        source = args.hw3_results / f"skills_{k}.csv"
        reference = spark.read.option("header", True).option("inferSchema", True).csv(str(source))
        reference = reference.select(F.array(*[F.col(f"skill_{i}") for i in range(1, k + 1)]).alias("skills"),
            F.col("frequency").cast("long").alias("reference_frequency"),
            F.col("n_salary").cast("long").alias("reference_n_salary"),
            F.col("median_salary").cast("double").alias("reference_median"))
        current = aggregate.where(F.col("stack_size") == k)
        checked = current.join(reference, "skills", "full")
        mismatch = checked.where(~F.col("frequency").eqNullSafe(F.col("reference_frequency")) |
            ~F.col("legacy_n_salary").eqNullSafe(F.col("reference_n_salary")) |
            ~F.col("legacy_median_salary").eqNullSafe(F.col("reference_median")))
        differences = mismatch.count()
        if differences:
            json_file(args.output_dir / f"hw3_unexpected_differences_{k}.json", rows(mismatch.limit(30)))
            raise AssertionError(f"HW3 exact legacy parity failed for k={k}: {differences} groups")
        top = rows(checked.orderBy(F.desc("frequency"), "skills").limit(10))
        for rank, record in enumerate(top, 1):
            record.update(stack_size=k, rank=rank,
                gold_hw3_median=record["exact_median_salary"] if record["n_salary"] >= 30 else None,
                gold_new_median=record["exact_median_salary"] if record["n_salary"] >= 10 else None)
            comparison.append(record)
        summaries.append({"stack_size": k, "groups": current.count(), "legacy_differences": differences,
            "occurrences": current.agg(F.sum("frequency")).first()[0],
            "net_salary_count_changed_groups": checked.where("n_salary <> reference_n_salary").count(),
            "net_median_changed_groups": checked.where(~F.col("exact_median_salary").eqNullSafe(F.col("reference_median"))).count(),
            "old_threshold_suppressed_groups": current.where("n_salary > 0 AND n_salary < 30").count()})
    csv_file(args.output_dir / "hw3_top10_comparison.csv", comparison)
    json_file(args.output_dir / "hw3_comparison.json", {"all_groups": summaries, "top10": comparison,
        "explanation": ["Exact HW3 semantics reproduced in Spark: RUB/RUR, gross=false only, positive finite endpoints, no median threshold; all groups must match.",
                        "HW6 net salary additionally includes gross=true multiplied by 0.87; invalid bounds and out-of-range salary are null.",
                        "Original HW3 published medians even for n<30. The tagged HW6 baseline follows the assignment's n>=30 rule, then n>=10."]})
    return summaries


def make_gold_versions(spark, args):
    spark.sql("""CREATE TABLE local.gold.skill_stacks USING iceberg TBLPROPERTIES
        ('format-version'='2', 'write.format.default'='parquet') AS
        SELECT stack_size, skills, frequency, n_salary,
          CASE WHEN n_salary >= 30 THEN exact_median_salary END AS median_salary,
          30 AS minimum_salary_observations FROM stack_statistics""")
    first_snapshot = spark.sql("SELECT snapshot_id FROM local.gold.skill_stacks.snapshots").first()[0]
    spark.sql(f"ALTER TABLE local.gold.skill_stacks CREATE TAG hw3 AS OF VERSION {first_snapshot}")
    spark.sql("""INSERT OVERWRITE local.gold.skill_stacks
        SELECT stack_size, skills, frequency, n_salary,
          CASE WHEN n_salary >= 10 THEN exact_median_salary END AS median_salary,
          10 AS minimum_salary_observations FROM stack_statistics""")
    old = spark.sql("SELECT * FROM local.gold.skill_stacks VERSION AS OF 'hw3'")
    new = spark.table("local.gold.skill_stacks")
    old.createOrReplaceTempView("gold_hw3")
    new.createOrReplaceTempView("gold_latest")
    compared = spark.sql("""SELECT n.stack_size, n.skills, n.frequency, n.n_salary,
        o.median_salary AS old_median, n.median_salary AS new_median
        FROM gold_latest n FULL OUTER JOIN gold_hw3 o ON n.skills = o.skills""").cache()
    from pyspark.sql import functions as F
    totals = compared.agg(F.count("*").alias("groups"),
        F.sum(F.when(F.col("old_median").isNull() & F.col("new_median").isNotNull(), 1).otherwise(0)).alias("newly_visible_medians"),
        F.sum(F.when(F.col("old_median").isNotNull(), 1).otherwise(0)).alias("old_visible_medians"),
        F.sum(F.when(F.col("new_median").isNotNull(), 1).otherwise(0)).alias("new_visible_medians"),
        F.sum(F.when(F.col("old_median").isNotNull() & ~F.col("old_median").eqNullSafe(F.col("new_median")), 1).otherwise(0)).alias("changed_existing_medians")).first().asDict()
    changes = compared.where("old_median IS NULL AND new_median IS NOT NULL")
    expected = new.where("n_salary >= 10 AND n_salary < 30").count()
    assert totals["newly_visible_medians"] == expected
    assert totals["changed_existing_medians"] == 0
    assert old.select("stack_size", "skills", "frequency", "n_salary").exceptAll(
        new.select("stack_size", "skills", "frequency", "n_salary")).count() == 0
    snapshots = rows(spark.sql("SELECT * FROM local.gold.skill_stacks.snapshots ORDER BY committed_at"))
    history = rows(spark.sql("SELECT * FROM local.gold.skill_stacks.history ORDER BY made_current_at"))
    refs = rows(spark.sql("SELECT * FROM local.gold.skill_stacks.refs"))
    json_file(args.output_dir / "snapshots.json", {"snapshots": snapshots, "history": history, "refs": refs})
    json_file(args.output_dir / "version_comparison.json", {"totals": totals,
        "by_stack_size": rows(compared.groupBy("stack_size").agg(F.count("*").alias("groups"),
            F.sum(F.when(F.col("old_median").isNull() & F.col("new_median").isNotNull(), 1).otherwise(0)).alias("newly_visible_medians")).orderBy("stack_size")),
        "examples": rows(changes.orderBy(F.desc("frequency"), "skills").limit(30))})
    csv_file(args.output_dir / "newly_visible_medians.csv", rows(changes.orderBy("stack_size", F.desc("frequency"), "skills")))
    for k in (1, 2, 3):
        for label, frame in (("hw3", old), ("new", new)):
            csv_file(args.output_dir / f"top10_{k}_{label}.csv", rows(frame.where(F.col("stack_size") == k)
                .orderBy(F.desc("frequency"), "skills").limit(10)))
    print("\nICEBERG SNAPSHOTS", flush=True)
    spark.sql("SELECT committed_at, snapshot_id, parent_id, operation FROM local.gold.skill_stacks.snapshots ORDER BY committed_at").show(truncate=False)
    print("\nICEBERG REFS", flush=True)
    spark.sql("SELECT * FROM local.gold.skill_stacks.refs").show(truncate=False)
    print("VERSION COMPARISON " + json.dumps(totals), flush=True)
    return totals, snapshots


def register_sqlite(spark, args):
    # HadoopCatalog gives direct Spark SQL; the SQLite SQLCatalog is a persistent
    # PyIceberg registry pointing at exactly the same committed metadata files.
    # Register after both writes: independent catalogs must not concurrently commit.
    from pyiceberg.catalog import load_catalog
    catalog = load_catalog("hw6", type="sql", uri="sqlite:///" + str(args.catalog_db),
                           warehouse=args.warehouse.as_uri())
    evidence = {}
    for namespace, name in (("bronze", "vacancies"), ("silver", "vacancies"), ("gold", "skill_stacks")):
        catalog.create_namespace_if_not_exists(namespace)
        qualified = f"local.{namespace}.{name}"
        metadata = spark.sql(f"SELECT file FROM {qualified}.metadata_log_entries ORDER BY timestamp DESC").first()[0]
        table = catalog.register_table(f"{namespace}.{name}", metadata)
        record = {"metadata_location": table.metadata_location, "schema": str(table.schema()),
                  "partition_spec": str(table.spec()), "current_snapshot_id": table.current_snapshot().snapshot_id,
                  "snapshot_ids": [s.snapshot_id for s in table.snapshots()],
                  "refs": {key: value.model_dump(mode="json") for key, value in table.refs().items()},
                  "sample": table.scan(limit=3).to_arrow().to_pylist()}
        if namespace == "gold":
            hw3_id = table.refs()["hw3"].snapshot_id
            record["hw3_sample"] = table.scan(snapshot_id=hw3_id, limit=3).to_arrow().to_pylist()
            assert all(r["minimum_salary_observations"] == 30 for r in record["hw3_sample"])
            assert all(r["minimum_salary_observations"] == 10 for r in record["sample"])
        evidence[f"{namespace}.{name}"] = record
    json_file(args.output_dir / "pyiceberg_sqlite.json", evidence)
    return evidence


def main():
    args = arguments()
    for name in ("input", "warehouse", "catalog_db", "output_dir", "hw3_results"):
        setattr(args, name, getattr(args, name).resolve())
    if not args.input.is_file():
        raise FileNotFoundError(args.input)
    if args.catalog_db.exists() or any((args.warehouse / ns / table).exists()
        for ns, table in (("bronze", "vacancies"), ("silver", "vacancies"), ("gold", "skill_stacks"))):
        raise FileExistsError("Existing Iceberg tables/catalog detected. Choose new paths for a clean run.")
    args.output_dir.mkdir(parents=True, exist_ok=True)
    args.warehouse.mkdir(parents=True, exist_ok=True)
    args.catalog_db.parent.mkdir(parents=True, exist_ok=True)
    started = datetime.now(timezone.utc)
    spark = build_spark(args)
    try:
        for namespace in ("bronze", "silver", "gold"):
            spark.sql(f"CREATE NAMESPACE IF NOT EXISTS local.{namespace}")
        # CSV contains quoted newlines and doubled quotes. Disabling inference
        # preserves every original column as STRING in the real Iceberg Bronze.
        bronze = (spark.read.option("header", True).option("inferSchema", False)
                  .option("multiLine", True).option("quote", '"').option("escape", '"')
                  .option("mode", "FAILFAST").option("encoding", "UTF-8").csv(str(args.input)))
        assert all(field.dataType.simpleString() == "string" for field in bronze.schema.fields)
        bronze.createOrReplaceTempView("raw_csv")
        spark.sql("""CREATE TABLE local.bronze.vacancies USING iceberg TBLPROPERTIES
            ('format-version'='2', 'write.format.default'='parquet') AS SELECT * FROM raw_csv""")
        bronze_count = spark.table("local.bronze.vacancies").count()
        assert bronze_count == 229388, f"Unexpected source row count: {bronze_count}"
        print(f"BRONZE rows={bronze_count}", flush=True)
        silver, dq = make_silver(spark, args)
        print("SILVER " + json.dumps(dq), flush=True)
        aggregate = aggregate_stacks(spark)
        verification = verify_hw3(spark, args, aggregate)
        print("HW3 VERIFICATION " + json.dumps(verification), flush=True)
        comparison, snapshots = make_gold_versions(spark, args)
        registry = register_sqlite(spark, args)
        schemas = {}
        for name in ("bronze.vacancies", "silver.vacancies", "gold.skill_stacks"):
            schemas[name] = spark.table("local." + name).schema.jsonValue()
        json_file(args.output_dir / "schemas.json", schemas)
        json_file(args.output_dir / "silver_partitions.json", rows(spark.sql(
            "SELECT * FROM local.silver.vacancies.partitions ORDER BY partition")))
        manifest = [{"path": str(p.relative_to(args.warehouse)), "bytes": p.stat().st_size}
                    for p in sorted(args.warehouse.rglob("*")) if p.is_file()]
        json_file(args.output_dir / "warehouse_objects.json", manifest)
        summary = {"variant": 9, "student": "Муртазалиев Матвей Асланович", "started_at": started,
            "finished_at": datetime.now(timezone.utc), "as_of_date": args.as_of_date,
            "source": str(args.input), "source_sha256": file_hash(args.input), "bronze_rows": bronze_count,
            "silver": dq, "hw3_verification": verification, "versions": comparison,
            "gold_snapshot_count": len(snapshots), "warehouse": str(args.warehouse),
            "sqlite_catalog": str(args.catalog_db), "registered_tables": list(registry),
            "spark_version": spark.version, "iceberg_runtime": "1.7.2", "complication": "Direct Spark SQL Iceberg reads/writes, partition transform, tag and time travel"}
        json_file(args.output_dir / "summary.json", summary)
        print("COMPLETED " + json.dumps(summary, ensure_ascii=False, default=str), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
