"""Reusable Spark transformations exercised with a local Spark session."""


def deduplicate(frame, keys):
    from pyspark.sql import Window, functions as F
    ranking = Window.partitionBy(*keys).orderBy(F.col("updated_at").desc(), F.col("record_hash").desc(),
                                               F.col("source_run_id").desc())
    return frame.withColumn("_rank", F.row_number().over(ranking)).filter("_rank=1").drop("_rank")


def line_amounts(frame):
    from pyspark.sql import functions as F
    return frame.withColumn("line_total", F.col("quantity") * F.col("unit_price"))


def validate_item_values(frame):
    """Resolve validation before dropping the decimal used to detect fractions."""
    from pyspark.sql import functions as F
    frame = frame.withColumn("quantity_decimal", F.expr("try_cast(quantity AS DECIMAL(20,4))"))
    frame = frame.withColumn("unit_price", F.expr("try_cast(unit_price AS DECIMAL(20,4))"))
    invalid = (F.col("order_id").isNull() | F.col("item_id").isNull() | F.col("product_id").isNull()
               | F.col("quantity_decimal").isNull() | (F.col("quantity_decimal") <= 0)
               | (F.col("quantity_decimal") != F.floor("quantity_decimal"))
               | F.col("unit_price").isNull() | (F.col("unit_price") < 0))
    return (frame.withColumn("invalid", F.coalesce(invalid, F.lit(True)))
            .withColumn("quantity", F.col("quantity_decimal").cast("long")).drop("quantity_decimal"))
