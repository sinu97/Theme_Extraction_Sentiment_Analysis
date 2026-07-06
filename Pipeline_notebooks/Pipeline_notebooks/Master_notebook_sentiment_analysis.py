# Databricks notebook source
# MAGIC %run ./utils/InitialScripts

# COMMAND ----------

!pip install bs4
!pip install lxml

# COMMAND ----------

!pip install azure-ai-textanalytics --pre
!pip install azure-identity

# COMMAND ----------

!pip install tqdm

# COMMAND ----------

# MAGIC %r
# MAGIC notebook_current <- "Master_notebook_sentiment_analysis"
# MAGIC notebook_status <- status_getter_and_start_of_notebook(sc=sc,meta_data=meta_data,delta_table_name=delta_table_name,notebook_current=notebook_current)
# MAGIC 
# MAGIC if(notebook_status=="completed"){
# MAGIC   dbutils.notebook.exit(value="Notebook_Ran")
# MAGIC }
# MAGIC 
# MAGIC notebook_status

# COMMAND ----------

import os
import numpy as np
import pandas as pd
from bs4 import BeautifulSoup
from html import unescape
import json
from concurrent.futures import ThreadPoolExecutor

# COMMAND ----------

env

# COMMAND ----------

review_df = spark.read.parquet(staging_file_location+'/review_merged_productdim_withicube_incr',header=True,inferSchema=True)
print(review_df.count())
if env == 'dev' or env =='preprod':
   review_df = review_df.limit(2000)
else:
  review_df = review_df
  
print('shape of the dataframe',review_df.count())
print('number of unique review',len(review_df.select('reviewContent').distinct().collect()))
print('number of unique reviewsignature',len(review_df.select('reviewSignature').distinct().collect()))

#deduplicate the review data based on reviewsignature
review_df_dedup = review_df.drop_duplicates(['reviewSignature'])
print('shape of the dataframe after deduplication',review_df_dedup.count())

# COMMAND ----------

# DBTITLE 1,Appending delimiter for the review which does not have
def find_last_seperator(text):
  text = str(text)
  text = re.sub(r"[\([{})\]]", "", text)
  text = list(text)
  if len(text)>0 and text[-1] not in ['.','?','!','!!!','\n']:
        text.append('.')
        return ''.join(text)
  else:
      return ''.join(text)
dataUDF = F.udf(find_last_seperator,StringType())
review_df_dedup = review_df_dedup.withColumn('reviewContent', dataUDF('reviewContent'))

# COMMAND ----------

# DBTITLE 1,Basic preprocessing
review_df_dedup = review_df_dedup.withColumn('review',F.concat(F.col('reviewContent'),F.lit(' '),F.col('reviewTitle')))
def basic_preprocessing(text):
  text = str(text)
  text = re.sub(r"[\([{})\]]", "", text)
  text = "".join(i for i in text if ord(i)<128)
  text = re.sub(r"&#039;", "", text)
  text = re.sub(r"&amp;", "", text)
  text = BeautifulSoup(unescape(text), 'lxml')
  text = text.text
  # additional removal
  text = text.replace("#" , " ")
  text = text.replace(":" , " ")
  text = text.replace(";" , " ")
  text = text.replace("@" , " ")
  text = text.replace("=" , " is equal to ")
  text = text.replace("<" , " ")
  text = text.replace(">" , " ")
  text = text.replace("-" , " ")
  text = text.replace("^" , " ")
  text = text.replace('"' , " ")
  return text
dataUDF = F.udf(basic_preprocessing,StringType())
review_df_dedup = review_df_dedup.withColumn('review', dataUDF('review'))

# COMMAND ----------

# DBTITLE 1,Saving the review dataframe for api calling in part files
review_df_api = review_df_dedup.select(['reviewSignature','review'])
review_df_api.repartition(200).write.mode('overwrite').format("parquet").option("header","true").save(staging_file_location+'/review_data_api')

# COMMAND ----------

part_file_list = []
list_file = dbutils.fs.ls(staging_file_location+'/review_data_api')
for file in list_file:
  file_path = file.path
  if file_path.split(".")[-1] == "parquet":
    part_file_list.append(file_path)
len(part_file_list)

# COMMAND ----------

#creating list_of_list
part_file_list_final = []
for i in range(0,5):
    part_file_list_final.append(part_file_list[i*40:(i+1)*40])
len(part_file_list_final),len(part_file_list_final[0])

# COMMAND ----------

def call_child_notebook(part_file_list_final):
      dbutils.notebook.run(path ='/app/cmi/ratings_and_reviews/Pipeline_notebooks/Child_notebook_sentiment_analysis', timeout_seconds =80000, arguments = {"file_path_list":  str(part_file_list_final),"staging_file_location":staging_file_location,"datalake_name":datalake_name,"container_name":container_name,"keyvault_name":kv_name,"api_endpoint":api_endpoint})

# COMMAND ----------

with ThreadPoolExecutor(5) as executor:
  executor.map(call_child_notebook, part_file_list_final)

# COMMAND ----------

# MAGIC %r
# MAGIC update_status_of_notebook(sc,notebook_current,notebook_status="completed")
