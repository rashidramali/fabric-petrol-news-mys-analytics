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

df = spark.sql("SELECT * FROM petrol_price_mys_db.dbo.silver_bing_news_curated WHERE is_current = 'true'")
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
