import os
from pathlib import Path
from dotenv import load_dotenv

# Always load .env from the same folder as this file, regardless of
# what directory `spark-submit` is run from.
env_path = Path(__file__).parent / ".env"
load_dotenv(dotenv_path=env_path)


def configure_hadoop(spark):
    """Configure Hadoop S3A settings on an existing SparkSession."""
    hadoop_conf = spark._jsc.hadoopConfiguration()
    hadoop_conf.set("fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
    hadoop_conf.set("fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
    hadoop_conf.set("fs.s3a.endpoint", os.environ.get("AWS_S3_ENDPOINT", "s3.amazonaws.com"))
    # Faster/less rename-heavy commit algorithm for S3 writes
    #hadoop_conf.set("mapreduce.fileoutputcommitter.algorithm.version", "2")

    # --- Commit protocol: avoid rename-based (copy+delete) commits on S3 ---
    hadoop_conf.set("fs.s3a.committer.name", "magic")
    hadoop_conf.set("fs.s3a.committer.magic.enabled", "true")
    spark.conf.set("spark.sql.sources.commitProtocolClass",
                   "org.apache.spark.internal.io.cloud.PathOutputCommitProtocol")
    spark.conf.set("spark.sql.parquet.output.committer.class",
                   "org.apache.spark.internal.io.cloud.BindingParquetOutputCommitter")

    # --- S3A client concurrency: many small partition-files need many
    #     parallel requests, not a small fixed pool ---
    hadoop_conf.set("fs.s3a.connection.maximum", "200")
    hadoop_conf.set("fs.s3a.threads.max", "20")
    hadoop_conf.set("fs.s3a.fast.upload", "true")
    hadoop_conf.set("fs.s3a.fast.upload.buffer", "array")

    # --- Shrink shuffle parallelism to match small dataset size ---
    # Default 200 shuffle partitions is wildly oversized for ~25k rows;
    # this reduces per-task overhead during the repartition() before write.
    spark.conf.set("spark.sql.shuffle.partitions", "16")