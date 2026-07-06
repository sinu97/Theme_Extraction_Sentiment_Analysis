# Databricks notebook source
# MAGIC %run ./utils/InitialScripts

# COMMAND ----------

# MAGIC %r
# MAGIC notebook_current <- "Direct Mapping for litter themes"
# MAGIC notebook_status <- status_getter_and_start_of_notebook(sc=sc,meta_data=meta_data,delta_table_name=delta_table_name,notebook_current=notebook_current)
# MAGIC 
# MAGIC if(notebook_status=="completed"){
# MAGIC   dbutils.notebook.exit(value="Notebook_Ran")
# MAGIC }
# MAGIC 
# MAGIC notebook_status

# COMMAND ----------

pd.set_option('display.max_colwidth', 500)

# COMMAND ----------

Adlsg2_authentication(account_name_general,kv_name,client_secret_key,client_id_key,tenant_id_key)

# COMMAND ----------

# reading the saved prepocessed review_df 
review_df_filter = spark.read.parquet(staging_file_location+'/preprocessed_data_with_icube_incr',header=True,inferSchema=True,)
review_df_filter.count()

# COMMAND ----------

#filtering litter review
litter_review = review_df_filter[review_df_filter['c_category']=='CAT LITTER']
litter_review = litter_review.withColumn('Raw_review', 
                    F.concat(F.col('reviewContent'),F.lit('@'),F.lit('reviewTitle:'),F.col('reviewTitle')))
litter_review.write.mode('overwrite').parquet(staging_file_location+'/litter_review_incr')

# COMMAND ----------

# DBTITLE 1,Taxonomy file
taxonomy_file_without_proximity = spark.read.option("multiline", "true").option("quote", '"').option("header", "true").option("escape", "\\").option("escape",'"').csv(taxonomy_file_location+'/'+taxonomy_file)
taxonomy_file_without_proximity.count()

# COMMAND ----------

taxonomy_file_with_proximity = spark.read.option("multiline", "true").option("quote", '"').option("header", "true").option("escape", "\\").option("escape",'"').csv(taxonomy_file_location+'/'+'taxonomy_processing_R&R_proximity_themes.csv')
taxonomy_file_with_proximity.count()

# COMMAND ----------

taxonomy_file_without_proximity = taxonomy_file_without_proximity.toPandas()
taxonomy_file_with_proximity = taxonomy_file_with_proximity.toPandas()

# COMMAND ----------

taxonomy_file_df = pd.concat([taxonomy_file_without_proximity,taxonomy_file_with_proximity],ignore_index=True)
taxonomy_file_df = taxonomy_file_df[~((taxonomy_file_df['Theme']=='Weight Management') & (taxonomy_file_df['taxonomy_file']=='TH'))]
taxonomy_file_df.head()

# COMMAND ----------

taxonomy_file_df = taxonomy_file_df[~taxonomy_file_df['Theme'].isin(exclusion_theme_list)]
taxonomy_file_df.shape

# COMMAND ----------

taxonomy_file_df = taxonomy_file_df.replace(to_replace ="Variety",value ="Formula Variety")
taxonomy_file_df = taxonomy_file_df.replace(to_replace ="variety",value ="Variety Product")

# COMMAND ----------

taxonomy_file_df["Theme Boolean"]=taxonomy_file_df["Theme Boolean"].apply(lambda x:re.sub('OR 0% OR','OR',x))
#taxonomy change for clumping litter
taxonomy_file_df["Theme Boolean"]= taxonomy_file_df.apply(lambda x:  x["Theme Boolean"]+clumping_litter_text if x["Theme"]== 'Clumping  Litter' else x["Theme Boolean"], axis=1)

# COMMAND ----------

taxonomy_file_df["Keywords_list"], taxonomy_file_df["Processed_taxonomy"] = zip(*taxonomy_file_df["Theme Boolean"].map(taxonomy_processing))
taxonomy_file_df.head()

# COMMAND ----------

litter_taxonomy = taxonomy_file_df[(taxonomy_file_df['Cycle']=='Cat Litter') | (taxonomy_file_df['Cycle']=='Litter')]
litter_taxonomy.Cycle.unique(),litter_taxonomy.shape

# COMMAND ----------

litter_taxonomy = litter_taxonomy[["Theme", "Keywords_list", "Processed_taxonomy","taxonomy_file"]]
litter_taxonomy = ks.from_pandas(litter_taxonomy).to_spark()
litter_taxonomy = litter_taxonomy.withColumn("Keywords_list", F.concat_ws("; ", "Keywords_list"))

# COMMAND ----------

theme_distinct = litter_taxonomy.select('Theme').distinct().collect()
theme_distinct = [row.Theme for row in theme_distinct]
len(theme_distinct)

# COMMAND ----------

from pyspark import StorageLevel
litter_review_filter = litter_review.select(["row_id", "ReviewSents"]).persist(StorageLevel.MEMORY_ONLY)
litter_review_filter.count()

# COMMAND ----------

df_list = []
for theme in theme_distinct:
  df_theme = litter_taxonomy[litter_taxonomy['Theme']==theme]
  theme_keyword = df_theme.collect()[0][1]
  Processed_taxonomy = df_theme.collect()[0][2]
  taxonomy_file = df_theme.collect()[0][3]
  litter_review_temp = litter_review_filter.withColumn('Theme',F.lit(theme))
  litter_review_temp = litter_review_temp.withColumn('Keywords_list',F.lit(theme_keyword))
  litter_review_temp = litter_review_temp.withColumn('Processed_taxonomy',F.lit(Processed_taxonomy))
  litter_review_temp = litter_review_temp.withColumn('taxonomy_file',F.lit(taxonomy_file))
  direct_mapping = F.udf(lambda arr: direct_match(arr), StringType())
  litter_review_temp = litter_review_temp.withColumn('Matched_Strings', direct_mapping(F.array("ReviewSents", "Keywords_list", "Processed_taxonomy")))
  litter_review_temp = litter_review_temp.filter(F.col("Matched_Strings").isNotNull())
  df_list.append(litter_review_temp)
df_concat_litter = reduce(DataFrame.unionAll, df_list)

# COMMAND ----------

os.makedirs(direct_matching_result,exist_ok=True)
complete_litter_taggings = df_concat_litter.join(litter_review.drop(*["ReviewSents","reviewContent","reviewTitle","review"]), on=["row_id"], how="left")
complete_litter_taggings.repartition(5).write.mode('overwrite').format("csv").option("header","true").save(direct_matching_result+'/complete_litter_taggings_incr')

# COMMAND ----------

# MAGIC %r
# MAGIC update_status_of_notebook(sc,notebook_current,notebook_status="completed")
