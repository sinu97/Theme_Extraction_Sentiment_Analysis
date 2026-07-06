# Databricks notebook source
# MAGIC %pip install spacy 
# MAGIC %pip install num2words

# COMMAND ----------

# MAGIC %run ./utils/InitialScripts

# COMMAND ----------

# MAGIC %r
# MAGIC notebook_current <- "DataPreprocessing_with_icubedata"
# MAGIC notebook_status <- status_getter_and_start_of_notebook(sc=sc,meta_data=meta_data,delta_table_name=delta_table_name,notebook_current=notebook_current)
# MAGIC 
# MAGIC if(notebook_status=="completed"){
# MAGIC   dbutils.notebook.exit(value="Notebook_Ran")
# MAGIC }
# MAGIC 
# MAGIC notebook_status

# COMMAND ----------

Adlsg2_authentication(account_name_general,kv_name,client_secret_key,client_id_key,tenant_id_key)

# COMMAND ----------

review_df = spark.read.parquet(staging_file_location+'/review_merged_productdim_withicube_incr',header=True,inferSchema=True)
review_df.count()

# COMMAND ----------

review_df_filter = review_df.select(columns_needed_processing)
review_df_filter = review_df_filter.withColumn('review', 
                    F.concat(F.col('reviewContent'),F.lit('@'),F.lit('reviewTitle:'),F.col('reviewTitle')))

# COMMAND ----------

load_model = spacy.load('en_core_web_sm', disable = ['parser','ner'])
review_df_filter = preprocessing_function(review_df_filter,"review")
review_df_filter.write.mode('overwrite').parquet(staging_file_location+'/preprocessed_data_with_icube_incr')

# COMMAND ----------

review_df_filter = spark.read.parquet(staging_file_location+'/preprocessed_data_with_icube_incr',header=True,inferSchema=True)
review_df_filter = split_text_to_sentence(review_df_filter,"review")
review_df_filter.write.mode('overwrite').parquet(staging_file_location+'/preprocessed_data_with_icube_incr')

# COMMAND ----------

review_df_filter = spark.read.parquet(staging_file_location+'/preprocessed_data_with_icube_incr',header=True,inferSchema=True)
review_df_filter = review_df_filter.withColumn("separation", (F.split(F.col('ReviewSents'), r":"))[0])
review_df_filter = review_df_filter.withColumn('separation', F.regexp_replace('separation', ' ', ''))
review_df_filter = review_df_filter.withColumn("review_title_flag", \
              F.when(review_df_filter["separation"] == 'reviewtitle', 1).otherwise(0))
review_df_filter = review_df_filter.drop(*['separation'])
review_df_filter.write.mode('overwrite').parquet(staging_file_location+'/preprocessed_data_with_icube_incr')

# COMMAND ----------

review_df_filter = spark.read.parquet(staging_file_location+'/preprocessed_data_with_icube_incr',header=True,inferSchema=True)
review_df_filter = review_df_filter.withColumn("row_id", F.monotonically_increasing_id())
review_df_filter.write.mode('overwrite').parquet(staging_file_location+'/preprocessed_data_with_icube_incr')

# COMMAND ----------

review_df_filter = spark.read.parquet(staging_file_location+'/preprocessed_data_with_icube_incr',header=True,inferSchema=True)
review_df_filter = review_df_filter.withColumn('ReviewSents', F.regexp_replace('ReviewSents', 'reviewtitle :', ''))
review_df_filter.write.mode('overwrite').parquet(staging_file_location+'/preprocessed_data_with_icube_incr')

# COMMAND ----------

review_df_filter = spark.read.parquet(staging_file_location+'/preprocessed_data_with_icube_incr',header=True,inferSchema=True)
display(review_df_filter)

# COMMAND ----------

# MAGIC %r
# MAGIC update_status_of_notebook(sc,notebook_current,notebook_status="completed")

# COMMAND ----------


