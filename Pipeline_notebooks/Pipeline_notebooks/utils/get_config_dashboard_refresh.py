# Databricks notebook source
#Approach for reading files Without using spark
%pip install azure-storage-file-datalake
%pip install azure-identity
%pip install pyyaml

# COMMAND ----------

import yaml
import json
#from azure.storage.filedatalake import BlobServiceClient
from azure.storage.filedatalake import DataLakeServiceClient
from azure.identity import ClientSecretCredential
import io

# COMMAND ----------

dbutils.widgets.removeAll()
dbutils.widgets.text('config_path', '', 'Path to YAML Config File')
config_file_path = dbutils.widgets.get('config_path')
dbutils.widgets.text('required_data','','Parameter')
parameter = dbutils.widgets.get('required_data')
dbutils.widgets.text('account_name','','')
account_name = dbutils.widgets.get('account_name')
dbutils.widgets.text('container_name','','')
container_name = dbutils.widgets.get('container_name')#'restricted-dataoperations'
dbutils.widgets.text('keyvault_name','','')
kv_name = dbutils.widgets.get('keyvault_name')

# COMMAND ----------

#kv_name = 'npusdvrridkey'
#account_name = 'npusdvdatalakesta'
client_secret=dbutils.secrets.get(scope = kv_name, key = 'cmi-rating-rewards-spn-secret')
client_id=dbutils.secrets.get(scope = kv_name, key = 'cmi-rating-rewards-spn-id')
tenant_id=dbutils.secrets.get(scope = kv_name, key = 'tenant-id')

# COMMAND ----------

def Adlsg2_authentication(account_name,kv_name,client_secret,client_id,tenant_id):
    spark.conf.set("fs.azure.account.auth.type.{}.dfs.core.windows.net".format(account_name), "OAuth")
    spark.conf.set("fs.azure.account.oauth.provider.type.{}.dfs.core.windows.net".format(account_name), "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider")
    spark.conf.set("fs.azure.account.oauth2.client.id.{}.dfs.core.windows.net".format(account_name), client_id)
    spark.conf.set("fs.azure.account.oauth2.client.secret.{}.dfs.core.windows.net".format(account_name), client_secret)
    spark.conf.set("fs.azure.account.oauth2.client.endpoint.{}.dfs.core.windows.net".format(account_name), "https://login.microsoftonline.com/{}/oauth2/token".format(tenant_id))

# COMMAND ----------

Adlsg2_authentication(account_name,kv_name,client_secret,client_id,tenant_id)

# COMMAND ----------

account_url = "https://"+account_name+".dfs.core.windows.net/"

# COMMAND ----------

credential = ClientSecretCredential(tenant_id, client_id, client_secret)
blob_service_client = DataLakeServiceClient(account_url=account_url, credential=credential)
file_client = blob_service_client.get_file_client(file_system=container_name, file_path=config_file_path)

# COMMAND ----------

def read_files(file_client):
  with io.BytesIO() as f:
    downloader = file_client.download_file()
    result_to_bytes = downloader.readall()
    bytes_to_str = result_to_bytes.decode('utf8').replace("'", '"')
    result_to_yaml = yaml.safe_load(bytes_to_str)
    return result_to_yaml

# COMMAND ----------

config = read_files(file_client)

# COMMAND ----------

if parameter=="parameter_objects":
  dbutils.notebook.exit(value=json.dumps(config[parameter]))
else:
  dbutils.notebook.exit(value=json.dumps(config[parameter][0]))
