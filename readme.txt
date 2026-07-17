This project runs analysis on covid datasets. 
here we can see medallion architecture in action which fully utilizes services
like S3, AWS Glue, Athena, Redshift, and Pyspark. 


To Compile the codes: 
	spark-submit --packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262  main.py