# Databricks notebook source
!pip install azure-storage-file-datalake

# COMMAND ----------

!pip install azure-identity

# COMMAND ----------

!pip install azure-ai-textanalytics --pre

# COMMAND ----------

!pip install tqdm

# COMMAND ----------

from azure.storage.filedatalake import DataLakeServiceClient
from azure.identity import ClientSecretCredential
from azure.core.credentials import AzureKeyCredential
from azure.ai.textanalytics import TextAnalyticsClient
from azure.core.exceptions import HttpResponseError
from azure.core.exceptions import ServiceResponseError
from azure.core.exceptions import ServiceRequestError

import os
import math
from tqdm import tqdm
import json
import numpy as np
import time
import ast

# COMMAND ----------

dbutils.widgets.text("datalake_name", "npusdvdatalakesta","datalake_name")
dbutils.widgets.text("container_name", "restricted-dataoperations","container_name")
dbutils.widgets.text("keyvault_name", "npusdvrridkey","keyvault_name")
dbutils.widgets.text('file_path_list','')
dbutils.widgets.text('api_endpoint','')
dbutils.widgets.text('staging_file_location','abfss://restricted-dataoperations@npusdvdatalakesta.dfs.core.windows.net/staging/cmi_ratings_reviews')

# COMMAND ----------

datalake_name = dbutils.widgets.get("datalake_name")
container_name = dbutils.widgets.get("container_name")
kv_name = dbutils.widgets.get("keyvault_name")
url = 'https://'+datalake_name+'.dfs.core.windows.net/'
part_file_list = dbutils.widgets.get('file_path_list')
api_endpoint = dbutils.widgets.get('api_endpoint')
staging_file_location = dbutils.widgets.get('staging_file_location')

# COMMAND ----------

client_secret_key = 'cmi-rating-rewards-spn-secret'
client_id_key = 'cmi-rating-rewards-spn-id'
tenant_id_key = 'tenant-id'
client_secret = dbutils.secrets.get(scope = kv_name, key = client_secret_key)
client_id = dbutils.secrets.get(scope = kv_name, key = client_id_key)
tenant_id = dbutils.secrets.get(scope = kv_name, key = tenant_id_key)

# COMMAND ----------

def Adlsg2_authentication(account_name,kv_name,client_secret_key,client_id_key,directory_id_key):
    """
    Function to give the proper authentication to the ADLS location

    Parameters:
    ------------
    account_name: datalake name
    kv_name: keyvault name
    client_secret_key: encrypted key
    client_id_key: encrypted key
    directory_id_key: encrypted key
    """
    client_secret=dbutils.secrets.get(scope = kv_name, key = client_secret_key)
    client_id=dbutils.secrets.get(scope = kv_name, key = client_id_key)
    directory_id=dbutils.secrets.get(scope = kv_name, key = directory_id_key)
    spark.conf.set("fs.azure.account.auth.type.{}.dfs.core.windows.net".format(account_name), "OAuth")
    spark.conf.set("fs.azure.account.oauth.provider.type.{}.dfs.core.windows.net".format(account_name), "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider")
    spark.conf.set("fs.azure.account.oauth2.client.id.{}.dfs.core.windows.net".format(account_name), client_id)
    spark.conf.set("fs.azure.account.oauth2.client.secret.{}.dfs.core.windows.net".format(account_name), client_secret)
    spark.conf.set("fs.azure.account.oauth2.client.endpoint.{}.dfs.core.windows.net".format(account_name), "https://login.microsoftonline.com/{}/oauth2/token".format(directory_id))
Adlsg2_authentication(datalake_name,kv_name,client_secret_key,client_id_key,tenant_id_key)

# COMMAND ----------

# DBTITLE 1,Creating text analytics client
api_key = dbutils.secrets.get(scope = kv_name,key='cmi-rating-rewards-lang-secret')
text_analytics_client = TextAnalyticsClient(endpoint=api_endpoint, credential=AzureKeyCredential(api_key))

# COMMAND ----------

part_file_list = ast.literal_eval(part_file_list)
part_file_list

# COMMAND ----------

sentiment_analysis_result = os.path.join(staging_file_location,'sentiment_analysis_api_result')
os.makedirs(sentiment_analysis_result,exist_ok=True)

# COMMAND ----------

def get_api_result(file_path):
  file_name = file_path.split('/')[-1].split('tid')[0]
  review_df = spark.read.parquet(file_path,header=True,inferSchema=True)
  review_df_pd = review_df.toPandas()
  review_list = review_df_pd['review'].tolist()
  iteration = math.ceil(len(review_list)/10)
  final_result_json = []

  for i in tqdm(range(iteration)):
    if i == iteration - 1:
        data_set_10 = review_list[i*10:]
    else:
        data_set_10 = review_list[i*10 : (i+1)*10]
    
    no_result_flag = True
    while no_result_flag:
      try:
        result = text_analytics_client.analyze_sentiment(data_set_10)
        no_result_flag = False
      except HttpResponseError:
        time.sleep(.1)
      except ServiceResponseError:
        time.sleep(.1)
      except ServiceRequestError:
        time.sleep(.1)
  
    for doc in result:
      if not doc.is_error:
          final_dict = {}
          final_dict["overall_sentiment"] = doc.sentiment
          final_dict["overall_confidence_scores"] = [{"positive" : doc.confidence_scores.positive, "neutral" : doc.confidence_scores.neutral, "negative" : doc.confidence_scores.negative}]

          text_list = []
          for i in range(len(doc.sentences)):
              temp_dict = {}
              temp_dict["text"] = doc.sentences[i].text
              temp_dict["sentiment"] = doc.sentences[i].sentiment
              temp_dict["confidence_scores"] = [{"positive" : doc.sentences[i].confidence_scores.positive, "neutral" : doc.sentences[i].confidence_scores.neutral, "negative" : doc.sentences[i].confidence_scores.negative}]
              text_list.append(temp_dict)

          final_dict["sentences"] = text_list
          final_result_json.append(json.dumps(final_dict))
        
      else:
        error_dict = {'error':None}
        final_result_json.append(json.dumps(error_dict))
        
  review_df_pd['API_result'] = np.array(final_result_json)
  review_df_sp = spark.createDataFrame(review_df_pd)
  review_df_sp.repartition(1).write.mode('overwrite').format("parquet").option("header","true").save(sentiment_analysis_result+'/api_result_'+file_name)

for file in part_file_list:
   get_api_result(file)
