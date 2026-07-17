import os
from pathlib import Path
from dotenv import load_dotenv

#Always load .env from the same folder as this file.
env_path = Path(__file__).parent / ".env"
load_dotenv(dotenv_path=env_path)

#hadoop configuration setup to run the codebase successfully
def configure_hadoop(spark):
    """Configure Hadoop S3A settings on an existing SparkSession."""
    hadoop_conf = spark._jsc.hadoopConfiguration()
    hadoop_conf.set("fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
    hadoop_conf.set("fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
    hadoop_conf.set("fs.s3a.endpoint", os.environ.get("AWS_S3_ENDPOINT", "s3.amazonaws.com"))
