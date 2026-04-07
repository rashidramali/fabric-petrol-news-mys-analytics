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

# TEST call BING NEWS API

import requests
import json

# ==============================
# CONFIG
# ==============================
API_KEY = "e31d3060b37a576fe52cde94d2264646f053cba8fd0cd35343f783a4f3e00b11"
QUERY1 = "oil price shock malaysia subsidy inflation transmission mechanism"

# SerpAPI URL
BASE_URL = "https://serpapi.com/search.json"

# ==============================
# MAKE API CALL
# ==============================
params = {
    "engine": "bing_news",
    "q": QUERY1,
    "mkt": "en-my",
    "cc": "my",
    "api_key": API_KEY
}

response = requests.get(BASE_URL, params=params)

if response.status_code == 200:
    data = response.json()
    # Display JSON in readable format
    print(json.dumps(data, indent=2))
else:
    print(f"Error: {response.status_code}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# TEST call GOOGLE NEWS API

import requests
import json

# ==============================
# CONFIG
# ==============================
API_KEY = "e31d3060b37a576fe52cde94d2264646f053cba8fd0cd35343f783a4f3e00b11"
QUERY1 = "oil price shock malaysia subsidy inflation transmission mechanism"

# SerpAPI URL
BASE_URL = "https://serpapi.com/search.json"

# ==============================
# MAKE API CALL
# ==============================
params = {
    "engine": "google_news",
    "q": QUERY1,
    "location": "Malaysia",
    "google_domain": "google.com.my",
    "hl": "ms",
    "gl": "my",
    "api_key": API_KEY
}

response = requests.get(BASE_URL, params=params)

if response.status_code == 200:
    data = response.json()
    # Display JSON in readable format
    print(json.dumps(data, indent=2))
else:
    print(f"Error: {response.status_code}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# TEST Ingest GOOGLE SEARCH

import requests
import json
from datetime import datetime
from zoneinfo import ZoneInfo  # Python 3.9+ for timezone support
import notebookutils

# ==============================
# CONFIG
# ==============================
API_KEY = "e31d3060b37a576fe52cde94d2264646f053cba8fd0cd35343f783a4f3e00b11"
QUERY1 = "oil price shock malaysia subsidy inflation transmission mechanism"

# OneLake ABFS path to Bronze
BASE_PATH = (
    "abfss://petrol_price_mys_analytics@onelake.dfs.fabric.microsoft.com/"
    "petrol_price_mys_db.Lakehouse/Files/bronze/google_search"
)

BASE_URL = "https://serpapi.com/search.json"

# ------------------------------
# CREATE TIMESTAMPED FOLDER (Malaysia time)
# ------------------------------
my_time = datetime.now(ZoneInfo("Asia/Kuala_Lumpur"))
ts_folder = my_time.strftime("%Y%m%d_%H%M%S")
ingestion_path = f"{BASE_PATH}/{ts_folder}"

notebookutils.fs.mkdirs(ingestion_path)
print(f"[INFO] Created ingestion folder: {ingestion_path}")

# ------------------------------
# FETCH PAGES UNTIL NO MORE RESULTS
# ------------------------------
page_num = 0
while True:
    start = page_num * 10  # SerpAPI paginates by 10 results per page
    params = {
        "engine": "google",
        "q": QUERY1,
        "location": "Malaysia",
        "google_domain": "google.com.my",
        "hl": "ms",
        "gl": "my",
        "start": start,
        "api_key": API_KEY
    }

    response = requests.get(BASE_URL, params=params)
    response.raise_for_status()
    data = response.json()

    # Stop if no results returned
    if not data.get("organic_results"):
        print("[INFO] No more results, stopping.")
        break

    # Save JSON file for this page
    file_path = f"{ingestion_path}/page{page_num + 1}.json"
    notebookutils.fs.put(file_path, json.dumps(data, indent=2), overwrite=True)
    print(f"[INFO] Saved page {page_num + 1} to {file_path}")

    page_num += 1

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df = spark.read.option("multiline", "true").json("Files/bronze/google_search/query_1/20260402_181440/page1.json")
# df now is a Spark DataFrame containing JSON data from "Files/bronze/google_search/query_1/20260402_181440/page1.json".
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_org_res = df.select("organic_results")
display(df_org_res)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# TEST Ingest BING NEWS

import requests
import json
from datetime import datetime
from zoneinfo import ZoneInfo  # Python 3.9+ for timezone support
import notebookutils

# ==============================
# CONFIG
# ==============================
API_KEY = "e31d3060b37a576fe52cde94d2264646f053cba8fd0cd35343f783a4f3e00b11"
QUERY1 = "oil price shock malaysia subsidy inflation transmission mechanism"

# OneLake ABFS path to Bronze
BASE_PATH = (
    "abfss://petrol_price_mys_analytics@onelake.dfs.fabric.microsoft.com/"
    "petrol_price_mys_db.Lakehouse/Files/bronze/bing_news"
)

BASE_URL = "https://serpapi.com/search.json"

# ------------------------------
# CREATE TIMESTAMPED FOLDER (Malaysia time)
# ------------------------------
my_time = datetime.now(ZoneInfo("Asia/Kuala_Lumpur"))
ts_folder = my_time.strftime("%Y%m%d_%H%M%S")
ingestion_path = f"{BASE_PATH}/{ts_folder}"

notebookutils.fs.mkdirs(ingestion_path)
print(f"[INFO] Created ingestion folder: {ingestion_path}")

# ------------------------------
# FETCH PAGES UNTIL NO MORE RESULTS
# ------------------------------
page_num = 0
while True:
    first = page_num * 10  # paginate by 10 results per page

    params = {
        "engine": "bing_news",
        "q": QUERY1,
        "mkt": "en-my",
        "cc": "my",
        "first": first,
        "api_key": API_KEY
    }

    response = requests.get(BASE_URL, params=params)
    response.raise_for_status()
    data = response.json()

    # Stop if no news results returned
    if not data.get("organic_results"):
        print("[INFO] No more results, stopping.")
        break

    # Save JSON file for this page
    file_path = f"{ingestion_path}/page{page_num + 1}.json"
    notebookutils.fs.put(file_path, json.dumps(data, indent=2), overwrite=True)
    print(f"[INFO] Saved page {page_num + 1} to {file_path}")

    page_num += 1

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df = spark.read.option("multiline", "true").json("Files/bronze/bing_news/20260402_235636/page5.json")
# df now is a Spark DataFrame containing JSON data from "Files/bronze/bing_news/20260402_235636/page100.json".
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df = df.select("organic_results")
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import explode
df_exploded = df.select(explode(df["organic_results"]).alias("json_object"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(df_exploded)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

list_JSON = df_exploded.toJSON().collect()
print(list_JSON[3])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# JSON string to JSON dictionary

import json
news_json = json.loads(list_JSON[3])
print(news_json)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

print(news_json['json_object']['date'])
print(news_json['json_object']['title'])
print(news_json['json_object']['source'])
print(news_json['json_object']['link'])
print(news_json['json_object']['snippet'])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

date = []
title = []
source = []
link = []
snippet = []
bad_records = []

# Process each JSON object in the list
for json_str in list_JSON:
    try:
        # Parse JSON string into dictionary
        # using if isinstance to handle parsing risk if json_str already have dictionary
        if isinstance(json_str, str):
            article = json.loads(json_str)
        else:
            article = json_str

        obj = article.get("json_object", {})

        if all([obj.get("date"), obj.get("title"), obj.get("source"), obj.get("link"), obj.get("snippet")]):
            date.append(obj.get("date"))
            title.append(obj.get("title"))
            source.append(obj.get("source"))
            link.append(obj.get("link"))
            snippet.append(obj.get("snippet"))
        else:
            bad_records.append(article)

    except Exception as e:
        print(f"Error processing JSON object: {e}")
        # track bad records
        bad_records.append(json_str)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

snippet

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# define schema for proper table structure

from pyspark.sql.types import StructType, StructField, StringType

# combine lists using zip function
data = list(zip(date, title, source, link, snippet))

# defien schema
schema = StructType([
    StructField("date", StringType(), True),
    StructField("title", StringType(), True),
    StructField("source", StringType(), True),
    StructField("link", StringType(), True),
    StructField("snippet", StringType(), True)
])

# create dataframe
df_cleaned = spark.createDataFrame(data, schema = schema)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(df_cleaned)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col, regexp_extract, current_date, date_sub, date_format, when, to_date

df_cleaned_final = df_cleaned \
.withColumn(
    "days_ago",
    regexp_extract(col("date"), r"(\d+)", 1) # extract number from "15d" 
    .cast("int") # cast to integer
).withColumn(
    "actual_date",
    date_format(
        date_sub(current_date(), col("days_ago")), # subtract from today
        "dd-MMM-yyyy"
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(df_cleaned_final)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
