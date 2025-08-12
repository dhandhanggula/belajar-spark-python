from pyspark.sql import SparkSession
import sqlite3

def save_to_db(df, _):
  pd_df = df.toPandas()
  if pd_df.empty:
    return
  
  conn = sqlite3.connect('db.sqlite3')
  pd_df.to_sql("stream", conn, if_exists='append', index=False)
  conn.close()

spark = SparkSession.builder \
    .appName("Instances Producers Handler") \
    .getOrCreate()

stream_handler = spark.readStream \
    .format("csv") \
    .option("header", "true") \
    .schema("instance STRING, id INT, value STRING") \
    .load("output/") 

stream_output = stream_handler.writeStream \
    .foreachBatch(save_to_db) \
    .outputMode("append") \
    .trigger(processingTime="2 seconds") \
    .start()

stream_output.awaitTermination()