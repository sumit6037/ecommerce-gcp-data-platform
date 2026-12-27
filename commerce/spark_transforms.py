"""Reusable Spark transformations exercised with a local Spark session."""


def deduplicate(frame, keys):
    from pyspark.sql import Window, functions as F
    ranking = Window.partitionBy(*keys).orderBy(F.col("updated_at").desc(), F.col("record_hash").desc(),
                                               F.col("source_run_id").desc())
    return frame.withColumn("_rank", F.row_number().over(ranking)).filter("_rank=1").drop("_rank")


def line_amounts(frame):
    from pyspark.sql import functions as F
    return frame.withColumn("line_total", F.col("quantity") * F.col("unit_price"))
