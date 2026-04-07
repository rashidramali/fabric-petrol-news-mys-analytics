# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "991ced97-21c5-40ec-b3e4-4d391622b46f",
# META       "default_lakehouse_name": "petrol_price_mys_db",
# META       "default_lakehouse_workspace_id": "30075ccf-0054-43e8-88a4-040055578c02",
# META       "known_lakehouses": [
# META         {
# META           "id": "991ced97-21c5-40ec-b3e4-4d391622b46f"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# from pyspark.sql.functions import input_file_name

# df = spark.read.option("multiLine", True).json("Files/bronze/bing_news/*/*.json") \
#     .withColumn("file_path", input_file_name())

# display(df.select("file_path").sort("file_path",ascending = True))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import input_file_name, regexp_extract, col

df = spark.read.option("multiLine", True).json("Files/bronze/bing_news/*/*.json")\
    .withColumn("file_path", input_file_name())\
    .withColumn("batch_id", regexp_extract(col("file_path"), r"/bing_news/([^/]+)/", 1))\
    .withColumn("source_file", regexp_extract(col("file_path"), r"/([^/]+)\.json$", 1))

display(df.select("file_path", "batch_id", "source_file").sort("source_file",ascending=True))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(df.limit(5))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

print(df.columns)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(df.select("organic_results").limit(1))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Explode & flatten JSON
from pyspark.sql.functions import explode, col

df_flat = df \
    .withColumn("organic_results", explode(col("organic_results"))) \
    .select(
        col("organic_results.date").alias("date"),
        col("organic_results.title").alias("title"),
        col("organic_results.source").alias("source"),
        col("organic_results.link").alias("link"),
        col("organic_results.snippet").alias("snippet"),
        col("batch_id"),
        col("source_file"),
        col("file_path")
    )

display(df_flat)

# flat --> enriched --> silver_ready --> after merge

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_flat.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Enrich the flattened dataframe
from pyspark.sql.functions import (col,regexp_extract,current_date,date_sub,to_timestamp,concat_ws,md5,lit)

df_enriched = df_flat \
    .withColumn("days_ago",regexp_extract(col("date"), r"(\d+)", 1).cast("int")) \
    .withColumn("actual_date",date_sub(current_date(), col("days_ago"))) \
    .withColumn("ingestion_ts",to_timestamp(col("batch_id"), "yyyyMMdd_HHmmss")) \
    .withColumn("hash",md5(concat_ws("||", col("title"), col("source"), col("link"))))\
    .withColumn("is_current",lit(True))

display(df_enriched)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_enriched.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# create silver_ready by drop duplicates of hash - dedup the hash
from pyspark.sql.functions import col

df_silver_ready = df_enriched.select(
    col("date"),
    col("title"),
    col("source"),
    col("link"),
    col("snippet"),
    col("days_ago"),
    col("actual_date"),
    col("batch_id"),
    col("ingestion_ts"),
    col("source_file"),
    col("file_path"),
    col("hash"),
    col("is_current")
).dropDuplicates(["link", "hash"])

display(df_silver_ready)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

print("Row count after dedup:", df_silver_ready.count())
print("Row count before dedup:", df_enriched.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# write into silver table
# manage schema drift with option mergeSchema True - manage additive-only

df_silver_ready.write\
.format("delta")\
.mode("overwrite")\
.option("mergeSchema", "true")\
.saveAsTable("petrol_price_mys_db.dbo.silver_bing_news_curated")



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# display(df_silver_ready)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# from delta.tables import DeltaTable

# target_table = "silver_bing_news_curated"
# delta_target = DeltaTable.forName(spark, target_table)

# (
#     delta_target.alias("t")
#     .merge(df_silver_ready.alias("s"),"t.hash = s.hash")
#     .whenNotMatchedInsertAll()
#     .execute()
# )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# from delta.tables import DeltaTable

# TARGET_TABLE = "silver_bing_news_curated"

# if not spark.catalog.tableExists(TARGET_TABLE):
#     print(f"Table {TARGET_TABLE} does not exist. Creating it now...")
#     df_silver_ready.write.format("delta").mode("overwrite").saveAsTable(TARGET_TABLE)
#     print(f"Table {TARGET_TABLE} created successfully.")

# else:
#     print(f"Table {TARGET_TABLE} already exists. Running MERGE...")    
#     delta_target = DeltaTable.forName(spark, TARGET_TABLE)
#     (
#         delta_target.alias("t")
#         .merge(df_silver_ready.alias("s"),"t.hash = s.hash")
#         .whenNotMatchedInsertAll()
#         .execute()
#     )    
#     print(f"MERGE into {TARGET_TABLE} completed successfully.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# "hash",md5(concat_ws("||", col("title"), col("source"), col("link"))))

from delta.tables import DeltaTable

TARGET_TABLE = "silver_bing_news_curated"

if not spark.catalog.tableExists(TARGET_TABLE):
    print(f"Table {TARGET_TABLE} does not exist. Creating it now...")
    df_silver_ready.write.format("delta").mode("overwrite").saveAsTable(TARGET_TABLE)
    print(f"Table {TARGET_TABLE} created successfully.")

else:
    print(f"Table {TARGET_TABLE} already exists. Running MERGE...")

    delta_target = DeltaTable.forName(spark, TARGET_TABLE)
    # Expire old current row when same link has different hash
    (
        delta_target.alias("t")
        .merge(df_silver_ready.alias("s"),"t.link = s.link AND t.is_current = true")
        .whenMatchedUpdate(
            condition="t.hash <> s.hash",
            set={"is_current": "false"}
        )
        .execute()
    )
    # Insert new row only if exact current version does not already exist    
    # For each row in source s, Spark try to find a row in target t where same link, same hash, active row is_current = true
    (
        delta_target.alias("t")
        .merge(df_silver_ready.alias("s"),"t.link = s.link AND t.hash = s.hash AND t.is_current = true") 
        .whenNotMatchedInsert(values={
            "date"          : "s.date",
            "title"         : "s.title",
            "source"        : "s.source",
            "link"          : "s.link",
            "snippet"       : "s.snippet",
            "days_ago"      : "s.days_ago",
            "actual_date"   : "s.actual_date",
            "batch_id"      : "s.batch_id",
            "ingestion_ts"  : "s.ingestion_ts",
            "source_file"   : "s.source_file",
            "file_path"     : "s.file_path",
            "hash"          : "s.hash",
            "is_current"    : "CAST(true AS BOOLEAN)"    
        })
        .execute()
    )  
    print(f"MERGE into {TARGET_TABLE} completed successfully.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

print("Source rows this run     :", df_silver_ready.count())
df_after_merge = spark.table("silver_bing_news_curated")
print("Target rows after merge  :", df_after_merge.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# display(df_after_merge.groupBy("hash").count().filter("count > 1"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(df_after_merge)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(df_after_merge.filter("is_current = false"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import count

display(
    spark.table(TARGET_TABLE)
         .filter("is_current = true")
         .groupBy("link")
         .agg(count("*").alias("current_count"))
         .filter("current_count > 1")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(
    spark.table(TARGET_TABLE)
         .groupBy("link")
         .agg(count("*").alias("version_count"))
         .orderBy(col("version_count").desc())
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(
    spark.table(TARGET_TABLE)
         .filter(col("link") == "https://www.msn.com/en-my/news/other/the-diesel-asymmetry-and-what-malaysia-s-subsidy-design-means-for-mobility/ar-AA1YRl9l?ocid=BingNewsVerp") 
         .orderBy(col("is_current").desc(), col("ingestion_ts").desc())
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df = spark.sql("SELECT * FROM petrol_price_mys_db.dbo.silver_bing_news_curated LIMIT 1000")
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("INSERT INTO silver_bing_news_curated VALUES ('10d', 'rashid', 'rashid', 'rashid', 'rashid', 10, '2026-03-27','batchid','2026-04-02 23:56:36','pg2222','filepath','hash','true')")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
