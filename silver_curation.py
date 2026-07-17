from pyspark.sql import functions as F

def get_silver(spark, BRONZE, SILVER):
    upper_trim = lambda c: F.upper(F.trim(F.col(c)))
    # --- Lookup: state name <-> abbreviation ---
    # .cache() because this small table is joined twice below (cases + tests)
    states = (
        spark.read.option("header", True).csv(f"{BRONZE}/static/states_abv.csv")
        .select(
            upper_trim("Abbreviation").alias("state_code"),
            F.initcap(F.trim(F.col("State"))).alias("state_name"),
        )
        .cache()
    )

    #Cases (NYT state file: date, state, fips, cases, deaths)
    cases_raw = spark.read.option("header", True).csv(f"{BRONZE}/nytimes/us_states.csv")
    #transforming cases_std
    cases_std = (
        cases_raw
        .withColumn("full_date", F.to_date(F.col("date")))  # source format is yyyy-MM-dd
        .withColumn("state_name_raw", F.initcap(F.trim(F.col("state"))))
        .join(states, states.state_name == F.col("state_name_raw"), "left")
        .withColumn("cases_cum", F.col("cases").cast("long"))
        .withColumn("deaths_cum", F.col("deaths").cast("long"))
        .withColumn("year", F.year("full_date"))
        .withColumn("month", F.month("full_date"))
        .withColumn("day", F.dayofmonth("full_date"))
        .select("full_date", "state_code", "state_name", "cases_cum", "deaths_cum",
                 "year", "month", "day")
    )
    #cache to make our operations efficient by cutting down time taken by redundant operations
    cases_std = cases_std.cache()
    cases_before = cases_std.count()
    cases_std = cases_std.dropna(subset=["full_date", "state_code"])
    cases_after = cases_std.count()
    print(f"cases_std: kept {cases_after}/{cases_before} rows "
          f"({cases_before - cases_after} dropped — no match in states lookup, "
          f"e.g. territories not present in states_abv.csv)")

  #writing silver dataframe to silver layer in s3 bucket
    (cases_std.repartition("month", "day") \
        .write.mode("overwrite") \
        .partitionBy("month", "day") \
        .parquet(f"{SILVER}/cases_standardized"))

    #Testing (COVID Tracking: date(yyyyMMdd), state(code),
    #positive, negative, totalTestResults)
    tests_raw = spark.read.option("header",True).csv(f"{BRONZE}/covid_tracking/states_daily.csv")
    #transforming, extracting data and typecasting data types
    tests_std = (
        tests_raw
        .withColumn("full_date", F.to_date(F.col("date").cast("string"), "yyyyMMdd"))
        .withColumn("state_code", upper_trim("state"))
        .join(states.select("state_code", "state_name"), "state_code", "left")
        .withColumn("tests_total_cum", F.col("totalTestResults").cast("long"))
        .withColumn("tests_pos_cum", F.col("positive").cast("long"))
        .withColumn("tests_neg_cum", F.col("negative").cast("long"))
        .withColumn("year", F.year("full_date"))
        .withColumn("month", F.month("full_date"))
        .withColumn("day", F.dayofmonth("full_date"))
        .select("full_date", "state_code", "state_name", "tests_total_cum",
                 "tests_pos_cum", "tests_neg_cum", "year", "month", "day")
    )

    tests_std = tests_std.cache()
    tests_before = tests_std.count()
    tests_std = tests_std.dropna(subset=["full_date", "state_code"])
    tests_after = tests_std.count()
    print(f"tests_std: kept {tests_after}/{tests_before} rows "
          f"({tests_before - tests_after} dropped)")

    #writing silver data to silver layer in s3 bucket
    (tests_std.repartition("state_code", "year") \
        .write.mode("overwrite") \
        .partitionBy("state_code", "year") \
        .parquet(f"{SILVER}/testing_standardized"))

    print("Silver complete.")

#freeing the cache after you're done.
    cases_std.unpersist()
    tests_std.unpersist()
    states.unpersist()