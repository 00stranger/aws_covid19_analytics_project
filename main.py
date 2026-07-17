from hadoop_config import configure_hadoop
from pyspark.sql import SparkSession as ss
from silver_curation import get_silver
from gold_curation import get_gold

#main function
if __name__ == "__main__":
    spark = ss.builder.appName("aws_covid_analytics_project").getOrCreate()

    configure_hadoop(spark)
    #information for our bucket
    BUCKET = "manojs3zbucket"
    #url path for our medallion architecture layers
    BRONZE = f"s3a://{BUCKET}/covid19-analytics/bronze"
    SILVER = f"s3a://{BUCKET}/covid19-analytics/silver"
    GOLD =f"s3a://{BUCKET}/covid19-analytics/gold"

    #calling function to perform operations to extract silver data
    get_silver(spark, BRONZE, SILVER)
    # calling function to perform operations to extract silver data
    get_gold(spark, SILVER, GOLD)

