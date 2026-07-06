# Databricks notebook source
# MAGIC %run ./utils/InitialScripts

# COMMAND ----------

# MAGIC %r
# MAGIC notebook_current <- "word cloud creation"
# MAGIC notebook_status <- status_getter_and_start_of_notebook(sc=sc,meta_data=meta_data,delta_table_name=delta_table_name,notebook_current=notebook_current)
# MAGIC 
# MAGIC if(notebook_status=="completed"){
# MAGIC   dbutils.notebook.exit(value="Notebook_Ran")
# MAGIC }
# MAGIC 
# MAGIC notebook_status

# COMMAND ----------

# DBTITLE 1,Taxonomy file
taxonomy_file_without_proximity = spark.read.option("multiline", "true").option("quote", '"').option("header", "true").option("escape", "\\").option("escape",'"').csv(taxonomy_file_location+'/'+taxonomy_file)

taxonomy_file_with_proximity = spark.read.option("multiline", "true").option("quote", '"').option("header", "true").option("escape", "\\").option("escape",'"').csv(taxonomy_file_location+'/'+'taxonomy_processing_R&R_proximity_themes.csv')

taxonomy_file_without_proximity = taxonomy_file_without_proximity.toPandas()
taxonomy_file_with_proximity = taxonomy_file_with_proximity.toPandas()
taxonomy_file = pd.concat([taxonomy_file_without_proximity,taxonomy_file_with_proximity],ignore_index=True)
taxonomy_file.head()

# COMMAND ----------

# DBTITLE 1,Preprocessing themes
def rename_variety(theme):
  if theme == 'variety':
    return 'Variety Product'
  else:
    return theme
def rename_theme(theme):
  return theme.strip()

taxonomy_file['theme_processed'] = taxonomy_file.Theme.apply(lambda x:rename_variety(x))
taxonomy_file['theme_processed_final'] = taxonomy_file.theme_processed.apply(lambda x:rename_theme(x))
taxonomy_file = taxonomy_file[~taxonomy_file['Theme'].isin(['Lifestage (ALL)'])]
taxonomy_file = taxonomy_file[~((taxonomy_file['Theme']=='Weight Management') & (taxonomy_file['taxonomy_file']=='TH'))]
taxonomy_file_sp = spark.createDataFrame(taxonomy_file)
taxonomy_file_sp = taxonomy_file_sp.select(['Theme Boolean','theme_processed_final'])
taxonomy_file_sp =  taxonomy_file_sp.withColumnRenamed('theme_processed_final',"theme")

# COMMAND ----------

# DBTITLE 1,Reading the  theme+sentiment delta table
sentiment_prediction_final = os.path.join(solution_file_location,'4sight_review_by_theme_sentiment')
df_prediction_theme = spark.read.format('delta').load(sentiment_prediction_final)

# COMMAND ----------

# DBTITLE 1,Joining the theme table with taxonomy file
df_prediction_theme =  df_prediction_theme.join(taxonomy_file_sp, on=["theme"], how="left")
df_prediction_theme = df_prediction_theme.na.fill(value="untagged",subset=["Theme Boolean"])
df_prediction_theme = df_prediction_theme.na.fill(value="unmapped",subset=["mapped_strings"])

# COMMAND ----------

# DBTITLE 1,taxonomy preprocessing
def taxonomy_processing(taxonomy):
    taxonomy = taxonomy.lower()
    taxonomy = re.sub("â|â", "", taxonomy)
    taxonomy = re.sub("�", " ", taxonomy)
    taxonomy = re.sub("\n", " ", taxonomy)
    taxonomy = re.sub("\xa0", " ", taxonomy)
    taxonomy = re.sub(" +", " ", taxonomy)
    taxonomy = taxonomy.strip()

    condition = taxonomy
    taxonomy = taxonomy.replace("B", "b")
    taxonomy = taxonomy.translate(
        str.maketrans("", "", """!"$%&\()*,./:;<=>?@[\\]^_`{|}~""")
    )
  
    taxonomy_split = taxonomy.split(" or ")
    taxonomy_split = [pat.split(" and not ") for pat in taxonomy_split]
    # Unlist the list of lists
    taxonomy_split = [pat for sublist in taxonomy_split for pat in sublist]
    taxonomy_split = [pat.split(" and ") for pat in taxonomy_split]
    taxonomy_split = [pat for sublist in taxonomy_split for pat in sublist]
    taxonomy_split = [word.strip() for word in taxonomy_split]
    taxonomy_split = list(set(taxonomy_split))
    taxonomy_split = sorted(taxonomy_split, key=len, reverse=True)
    return list(taxonomy_split)
  
dataUDF = F.udf(taxonomy_processing,StringType())
df_prediction_theme = df_prediction_theme.withColumn("keywords_list", dataUDF("Theme Boolean"))

# COMMAND ----------

# DBTITLE 1,Find intersection between taxonomy wordlist and mapped strings wordlist
def find_intersection(row):
  mapped_strings = row[0]
  taxnomy_words = row[1]
  taxnomy_words = taxnomy_words.replace('[','')
  taxnomy_words = taxnomy_words.replace(']','')
  taxonomy_words_list = taxnomy_words.split(',')
  taxonomy_words_list = [x.strip() for x in taxonomy_words_list]
  if mapped_strings.find(',')!=-1:
    mapped_words = mapped_strings.split(',')
  else:
    mapped_words = mapped_strings.split(' ')
  mapped_words = [x.strip() for x in mapped_words]
  return sorted(list(set(taxonomy_words_list).intersection(set(mapped_words))))

dataUDF = F.udf(lambda arr: find_intersection(arr), StringType())
df_prediction_theme = df_prediction_theme.withColumn('word_cloud', dataUDF(F.array("mapped_strings", "keywords_list")))

# COMMAND ----------

# DBTITLE 1,Back filling the empty word cloud column with mapped strings
def back_fill(row):
  mapped_strings = row[0]
  word_cloud = row[1]
  if word_cloud == '[]':
    return mapped_strings
  else:
    word_cloud = word_cloud.replace('[','')
    word_cloud = word_cloud.replace(']','')
    return word_cloud
dataUDF = F.udf(lambda arr: back_fill(arr), StringType())
df_prediction_theme = df_prediction_theme.withColumn('word_cloud_final', dataUDF(F.array("mapped_strings", "word_cloud")))

# COMMAND ----------

df_prediction_theme = df_prediction_theme.drop(*['Theme Boolean','keywords_list','word_cloud'])
def replace(column, value):
    return when(column != value, column).otherwise(lit(None))
  
df_prediction_theme = df_prediction_theme.withColumn("mapped_strings", replace(col("mapped_strings"), "unmapped"))
df_prediction_theme = df_prediction_theme.withColumn("word_cloud_final", replace(col("word_cloud_final"), "unmapped"))
print(df_prediction_theme.count())
min_date = df_prediction_theme.agg({"review_data_created": "min"}).rdd.collect()[0]
max_date = df_prediction_theme.agg({"review_data_created": "max"}).rdd.collect()[0]
print(min_date,max_date)

# COMMAND ----------

# MAGIC %sql
# MAGIC Create Database if not exists ratings_reviews

# COMMAND ----------

df_prediction_theme.write.partitionBy("run_date").format("delta").mode("overwrite") \
     .option("overwriteSchema", "true")\
     .saveAsTable("ratings_reviews.4sight_review_by_theme_sentiment",path=sentiment_prediction_final)

# COMMAND ----------

final_df = spark.read.format('delta').load(sentiment_prediction_final)
print(final_df.count())
min_date = final_df.agg({"review_data_created": "min"}).rdd.collect()[0]
max_date = final_df.agg({"review_data_created": "max"}).rdd.collect()[0]
print(min_date,max_date)

# COMMAND ----------

# MAGIC %r
# MAGIC update_status_of_notebook(sc,notebook_current,notebook_status="completed")

# COMMAND ----------

# MAGIC %sql
# MAGIC TRUNCATE TABLE ratings_reviews.ratings_reviews_reference_metadata;
