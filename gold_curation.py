from pyspark.sql import functions as F
from pyspark.sql import Window as W

#functions to get dimensional tables and fact tables
def get_gold(spark, SILVER, GOLD):
    cases = spark.read.parquet(f"{SILVER}/cases_standardized").cache()
    tests = spark.read.parquet(f"{SILVER}/testing_standardized").cache()

    #dim_date
    all_dates = (
        cases.select("full_date")
        .union(tests.select("full_date"))
        .dropDuplicates()
    )

    dim_date = (
        all_dates
        .withColumn("date_id", F.date_format("full_date", "yyyyMMdd").cast("int"))
        .withColumn("year", F.year("full_date").cast("int"))
        .withColumn("month", F.month("full_date").cast("int"))
        .withColumn("day", F.dayofmonth("full_date").cast("int"))
        .withColumn("dow", F.dayofweek("full_date").cast("int"))
        .withColumn("is_weekend", F.col("dow").isin([1, 7]))
    )

    # small dimension table -> single file is fine, avoids scattering
    # a handful of rows across many partitions
    dim_date.coalesce(1).write.mode("overwrite").parquet(f"{GOLD}/dim_date")

    # dim_state
    dim_state = cases.select("state_code", "state_name").dropDuplicates()
    dim_state.coalesce(1).write.mode("overwrite").parquet(f"{GOLD}/dim_state")

    #fact_cases_state_daily
    w = W.partitionBy("state_code").orderBy("full_date")
    #transforming dataframe
    fact_cases = (
        cases
        .withColumn("date_id", F.date_format("full_date", "yyyyMMdd").cast("int"))
        .withColumn("new_cases",
                    F.greatest(F.col("cases_cum") - F.lag("cases_cum").over(w), F.lit(0)))
        .withColumn("new_deaths",
                    F.greatest(F.col("deaths_cum") - F.lag("deaths_cum").over(w), F.lit(0)))
        .select("date_id", "state_code", "cases_cum", "deaths_cum", "new_cases", "new_deaths")
    )
    #writing dataframe to gold layer s3 bucket
    (fact_cases
     .repartition("state_code")
     .write.mode("overwrite")
     .partitionBy("state_code")
     .parquet(f"{GOLD}/fact_cases_state_daily"))

    # fact_testing_state_daily
    w2 = W.partitionBy("state_code").orderBy("full_date")

    fact_tests = (
        tests
        .withColumn("date_id", F.date_format("full_date", "yyyyMMdd").cast("int"))
        .withColumn("new_tests",
                    F.greatest(F.col("tests_total_cum") - F.lag("tests_total_cum").over(w2), F.lit(0)))
        .withColumn("positivity_rate",
                    F.when(F.col("tests_total_cum") > 0,
                           (F.col("tests_pos_cum") / F.col("tests_total_cum")).cast("double")))
        .select("date_id", "state_code", "tests_total_cum", "tests_pos_cum",
                "tests_neg_cum", "new_tests", "positivity_rate")
    )
    #writing fact_tests dataframe to our s3 gold layer bucket
    (fact_tests
     .repartition("state_code")
     .write.mode("overwrite")
     .partitionBy("state_code")
     .parquet(f"{GOLD}/fact_testing_state_daily"))

#releasing the cache after it's use
    cases.unpersist()
    tests.unpersist()
#informative print to let us know about the status of execution of codes
    print("Gold complete.")

