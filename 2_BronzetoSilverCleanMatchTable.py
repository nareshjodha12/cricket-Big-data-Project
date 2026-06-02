# Databricks notebook source
# MAGIC %sql
# MAGIC select * from workspace.default.cricket_bronze_current_matches

# COMMAND ----------


import json
from pyspark.sql.functions import *
from pyspark.sql.types import *

# COMMAND ----------

# MAGIC %md
# MAGIC ### Reading bronze data

# COMMAND ----------

bronze_df=spark.table('workspace.default.cricket_bronze_current_matches')

raw_json=bronze_df.select('raw_json').collect()[0]['raw_json']
api_data=json.loads(raw_json)

matches=api_data.get("data",[])

print("Total Matches Found: ",len(matches))
print(matches[0]if len(matches)>0 else "No Matches Found")

# COMMAND ----------

silver_rows=[]

for match in matches:
    teams=match.get('teams',[])
    score=match.get('score',[])

team_1=teams[0] if len(teams)>0 else None
team_2=teams[1] if len(teams)>1 else None

score_1=None
score_2=None
if len(score)>0:
    s1=score[0]
    score_1 = f"{s1.get('r',0)}/{s1.get('w',0)}/{s1.get('o',0)} overs"


if len(score)>1:
    s2=score[1]
    score_2 = f"{s1.get('r',0)}/{s2.get('w',0)}/{s2.get('o',0)} overs"

    
silver_rows.append({
    'match_id': match.get('id'),
    'match_date': match.get('date'),
    'team_1': team_1,
    'team_2': team_2,
    'score_1': score_1,
    'score_2': score_2,
    'league_name': match.get('name'),
    'league_code': match.get('code')
})
 
print("Silver rows prepared: ", len(silver_rows))

    

# COMMAND ----------

silver_schema = StructType([
    StructField('match_id', StringType(), True),
    StructField('match_date', StringType(), True),
    StructField('team_1', StringType(), True),
    StructField('team_2', StringType(), True),
    StructField('score_1', StringType(), True),
    StructField('score_2', StringType(), True),
    StructField('league_name', StringType(), True),
    StructField('league_code', StringType(), True)
])

silver_df=spark.createDataFrame(silver_rows,silver_schema)\
    .withColumn('match_date',to_date(col('match_date')))\
        .withColumn("loaded_at", current_timestamp())
display(silver_df)
    

# COMMAND ----------

silver_df.write\
    .format('delta')\
    .mode('append')\
    .option('overwriteSchema','true')\
    .saveAsTable('workspace.default.cricket_silver_current_matches')

print("Silver Table Created Successfully!!!")
