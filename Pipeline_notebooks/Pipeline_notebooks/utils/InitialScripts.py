# Databricks notebook source
# MAGIC %pip install azure-storage-file-datalake

# COMMAND ----------

# MAGIC %pip install azure-identity

# COMMAND ----------

!pip install spacy 

# COMMAND ----------

# MAGIC %sh python -m spacy download en_core_web_sm

# COMMAND ----------

!pip install pyyaml

# COMMAND ----------

!pip install inflect

# COMMAND ----------

!pip install nltk

# COMMAND ----------

!pip install TextBlob

# COMMAND ----------

# MAGIC 
# MAGIC %pip install num2words

# COMMAND ----------

dbutils.widgets.text("config_path", "apps/cmi_ratings_reviews/config.yaml","config_path")
dbutils.widgets.text("datalake_name", "npusdvdatalakesta","datalake_name")
dbutils.widgets.text("container_name", "restricted-dataoperations","container_name")
dbutils.widgets.text("keyvault_name", "npusdvrridkey","keyvault_name")

# COMMAND ----------

config_path =  dbutils.widgets.get("config_path")
datalake_name = dbutils.widgets.get("datalake_name")
container_name = dbutils.widgets.get("container_name")
kv_name = dbutils.widgets.get("keyvault_name")
url = 'https://'+datalake_name+'.dfs.core.windows.net/'

# COMMAND ----------

import yaml
import os
import re
import ast
import sys
import glob
import spacy
import logging
import numpy as np
import pandas as pd
from inflect import engine
from functools import reduce
from nltk.tag import pos_tag
# from textblob import TextBlob
from num2words import num2words
from spacy.lang.en import English
from difflib import get_close_matches
from spacy.lang.en.stop_words import STOP_WORDS
from spacy.lang.en.lemmatizer import Lemmatizer
from sklearn.metrics import confusion_matrix
from nltk.tokenize import word_tokenize, RegexpTokenizer

import databricks.koalas as ks
from typing import Iterable
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import *
import pyspark.sql.functions as F
from pyspark.ml import Pipeline
from pyspark.ml.feature import RegexTokenizer, NGram, StopWordsRemover
from azure.storage.filedatalake import DataLakeServiceClient
from azure.identity import ClientSecretCredential
import io
inflect = engine()

# COMMAND ----------

from pyspark.sql.functions import col
from pyspark.sql.functions import split
from pyspark.sql.functions import explode
from pyspark.sql.functions import length
from pyspark.sql.functions import regexp_replace
from pyspark.sql.functions import lit
from pyspark.sql.functions import lower
from pyspark.sql.functions import array
from pyspark.sql.functions import when
from pyspark.sql import DataFrame

# COMMAND ----------

kv_name = kv_name
client_secret_key = 'cmi-rating-rewards-spn-secret'
client_id_key = 'cmi-rating-rewards-spn-id'
tenant_id_key = 'tenant-id'
client_secret = dbutils.secrets.get(scope = kv_name, key = client_secret_key)
client_id = dbutils.secrets.get(scope = kv_name, key = client_id_key)
tenant_id = dbutils.secrets.get(scope = kv_name, key = tenant_id_key)

# COMMAND ----------

notebookName = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get().split("/")[-1]
notebookName

# COMMAND ----------

# MAGIC %run ./Constants

# COMMAND ----------

# MAGIC %run ./CustomLogger

# COMMAND ----------

# MAGIC %run ./Function

# COMMAND ----------

Adlsg2_authentication(datalake_name,kv_name,client_secret_key,client_id_key,tenant_id_key)

# COMMAND ----------

credential = ClientSecretCredential(tenant_id, client_id, client_secret)
blob_service_client = DataLakeServiceClient(account_url=url, credential=credential)
file_client = blob_service_client.get_file_client(file_system=container_name, file_path= config_path)

# COMMAND ----------

# Read the config file
config = read_files(file_client)

# Initate Spark Instance for specific instance
spark = SparkSession.builder.appName(notebookName).getOrCreate()

# COMMAND ----------

data_source_dir = config['data_source_dir']
staging_file_location = config['staging_files_dir']
solution_file_location = config['solution_files_dir']
fetched_data_location = os.path.join(staging_file_location,"ADLS_Data"+"_"+month_name)

product_location = config['Directories']['product']
product_groups_location = config['Directories']['product_groups']
product_links_location = config['Directories']['product_links']
product_reviews_location = config['Directories']['product_reviews']

taxonomy_file_location = config['apps_files_dir']

final_tagging_result = os.path.join(staging_file_location,config['Directories']['Final Tagging Results'])
direct_matching_result = os.path.join(staging_file_location,config['Directories']['Tags folder']['Direct mapping'])
prefix_suffix_result = os.path.join(staging_file_location,config['Directories']['Tags folder']['Prefix/Suffix mapping'])
ngram_result = os.path.join(staging_file_location,config['Directories']['Tags folder']['NGram mapping'])
pos_result = os.path.join(staging_file_location,config['Directories']['Tags folder']['Pos mapping'])

account_name_data = config['OAuthParams']['account_name_data']
account_name_general = config['OAuthParams']['account_name_general']

taxonomy_file = config['References']['Taxonomy']
expression_name_file = config['References']['expression_name']

datetime = config['datetime']

review_with_icube_product = os.path.join(config['solution_files_dir'],config['Directories']['Delta_tables']['4sight_review_with_icube_product_attributes'])
review_with_icube_theme = os.path.join(config['solution_files_dir'],config['Directories']['Delta_tables']['4sight_review_with_icube_theme'])
theme_category = os.path.join(config['solution_files_dir'],config['Directories']['Delta_tables']['theme_category_mapping'])
product_with_icube_sales = os.path.join(config['solution_files_dir'],config['Directories']['Delta_tables']['4sight_product_with_icube_sales_attributes'])

icube_source_dir = config['icube_files_dir']

api_endpoint = config['api_endpoint']
env = config['env']

# COMMAND ----------

db_location = "'" +config['apps_files_dir']+'/ratings_reviews_reference_metadata'+ "'" 

# COMMAND ----------

# MAGIC %run ./Job_Run_Metadata_1

# COMMAND ----------


