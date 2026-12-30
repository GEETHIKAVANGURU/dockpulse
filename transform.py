"""One row per facility and dispatch day. Input minutes are UTC minutes after midnight."""

from pyspark.sql import Window
from pyspark.sql import functions as F

SCHEMA = "shipment string, facility string, revision int, deadline int, dispatched int, _corrupt_record string"


def summarize(spark, path, output, rejected):
    raw = spark.read.schema(SCHEMA).json(str(path)).cache()
    try:
        n = raw.count()
        valid = (
            F.col("shipment").rlike("^[A-Z0-9-]+$")
            & F.col("facility").rlike("^[A-Z]{3}$")
            & (F.col("revision") > 0)
            & F.col("deadline").between(0, 1439)
            & F.col("dispatched").between(0, 1439)
            & F.col("_corrupt_record").isNull()
        )
        tagged = raw.withColumn("ok", F.coalesce(valid, F.lit(False)))
        bad = tagged.filter("not ok")
        invalid = bad.count()
        if not n or n == invalid:
            raise ValueError("No usable rows")
        bad.drop("ok").write.json(str(rejected))
        unique = tagged.filter("ok").drop("ok", "_corrupt_record").distinct()
        if unique.groupBy("shipment", "revision").count().filter("count > 1").take(1):
            raise ValueError("Conflicting versions for a shipment")
        rank = Window.partitionBy("shipment").orderBy(F.desc("revision"))
        latest = unique.withColumn("rn", F.row_number().over(rank)).filter("rn = 1")
        delay = F.col("dispatched") - F.col("deadline")
        daily = latest.groupBy("facility").agg(
            F.count("*").alias("shipments"),
            F.sum((delay <= 0).cast("long")).alias("on_time"),
            F.sum(F.greatest(delay, F.lit(0))).alias("late_minutes"),
        )
        daily.write.parquet(str(output))
        counts = spark.read.parquet(str(output)).collect()
        kept = sum(row.shipments for row in counts)
        if not 0 < kept <= n - invalid or any(
            not 0 <= r.on_time <= r.shipments for r in counts
        ):
            raise ValueError("Failed output reconciliation")
        return {
            "rows": n,
            "invalid": invalid,
            "superseded_or_duplicate": n - invalid - kept,
            "shipments": kept,
            "on_time": sum(r.on_time for r in counts),
            "facilities": len(counts),
        }
    finally:
        raw.unpersist()
