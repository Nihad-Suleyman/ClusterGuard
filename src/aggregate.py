import sys
from pyspark.sql import SparkSession, functions as F
from common import HEADER
spark = SparkSession.builder.appName('ClusterGuard aggregation').getOrCreate()
df = spark.read.text(sys.argv[1])
key = F.when(F.col('value').rlike(HEADER), F.concat_ws('|',F.regexp_extract('value',HEADER,1),F.regexp_extract('value',HEADER,2))).otherwise('UNPARSED')
df.select(key.alias('event')).groupBy('event').count().select(F.concat_ws('\t','event',F.col('count').cast('string')).alias('value')).write.mode('error').text(sys.argv[2])
spark.stop()
