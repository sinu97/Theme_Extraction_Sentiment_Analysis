# Databricks notebook source
# MAGIC %run ./utils/InitialScripts

# COMMAND ----------

# MAGIC %r
# MAGIC notebook_current <- "Direct Mapping for petfood category"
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

# DBTITLE 1,Pet food review dataframe
petfood_review_df = review_df_filter[(review_df_filter['c_category']=='DOG FOOD') | (review_df_filter['c_category']=='CAT FOOD') ]
petfood_review_df = petfood_review_df.withColumn('Raw_review', 
                    F.concat(F.col('reviewContent'),F.lit('@'),F.lit('reviewTitle:'),F.col('reviewTitle')))
petfood_review_df.write.mode('overwrite').parquet(staging_file_location+'/petfood_review_incr')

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

#Taxonomy change for allergy_food intolerance
taxonomy_file_df["Theme Boolean"]=taxonomy_file_df.apply(lambda x:re.sub('OR Sensitivity OR','OR',x['Theme Boolean']) if x['Theme']=='Allergy-Food Intolerance' else x['Theme Boolean'],axis=1)
taxonomy_file_df["Theme Boolean"]=taxonomy_file_df.apply(lambda x:re.sub('OR sensitivity OR','OR',x['Theme Boolean']) if x['Theme']=='Allergy-Food Intolerance' else x['Theme Boolean'],axis=1)
taxonomy_file_df["Theme Boolean"]=taxonomy_file_df.apply(lambda x:re.sub('OR sensitive OR','OR',x['Theme Boolean']) if x['Theme']=='Allergy-Food Intolerance' else x['Theme Boolean'],axis=1)

#Taxonomy change for senior pets
taxonomy_file_df["Theme Boolean"]= taxonomy_file_df.apply(lambda x:  x["Theme Boolean"]+senior_pet_text if x["Theme"]== 'Senior Pets' else x["Theme Boolean"], axis=1)

#Taxonomy change for sprouted grain
taxonomy_file_df["Theme Boolean"] = taxonomy_file_df.apply(lambda x: x["Theme Boolean"].replace("brussels", "brussels OR brussel OR brussle") if x['Theme']=='Sprouted (Grain)' else x["Theme Boolean"], axis=1)

# COMMAND ----------

taxonomy_file_df["Keywords_list"], taxonomy_file_df["Processed_taxonomy"] = zip(*taxonomy_file_df["Theme Boolean"].map(taxonomy_processing))
taxonomy_file_df.head()

# COMMAND ----------

pet_taxonomy = taxonomy_file_df[(taxonomy_file_df['Cycle']=='Pet Food') | (taxonomy_file_df['Cycle']=='Gen 1') | (taxonomy_file_df['Cycle']=='Gen 2')]
pet_taxonomy.Cycle.unique(),pet_taxonomy.shape

# COMMAND ----------

pet_taxonomy = pet_taxonomy[["Theme", "Keywords_list", "Processed_taxonomy","taxonomy_file"]]
pet_taxonomy = ks.from_pandas(pet_taxonomy).to_spark()
pet_taxonomy = pet_taxonomy.withColumn("Keywords_list", F.concat_ws("; ", "Keywords_list"))

# COMMAND ----------

theme_distinct = pet_taxonomy.select('Theme').distinct().collect()
theme_distinct = [row.Theme for row in theme_distinct]
len(theme_distinct)

# COMMAND ----------

from pyspark import StorageLevel
petfood_review_df_filter = petfood_review_df.select(["row_id", "ReviewSents"]).persist(StorageLevel.MEMORY_ONLY)
petfood_review_df_filter.count()

# COMMAND ----------

df_list = []
for theme in theme_distinct:
  df_theme = pet_taxonomy[pet_taxonomy['Theme']==theme]
  theme_keyword = df_theme.collect()[0][1]
  Processed_taxonomy = df_theme.collect()[0][2]
  taxonomy_file = df_theme.collect()[0][3]
  petfood_review_df_temp = petfood_review_df_filter.withColumn('Theme',F.lit(theme))
  petfood_review_df_temp = petfood_review_df_temp.withColumn('Keywords_list',F.lit(theme_keyword))
  petfood_review_df_temp = petfood_review_df_temp.withColumn('Processed_taxonomy',F.lit(Processed_taxonomy))
  petfood_review_df_temp = petfood_review_df_temp.withColumn('taxonomy_file',F.lit(taxonomy_file))
  direct_mapping = F.udf(lambda arr: direct_match(arr), StringType())
  petfood_review_df_temp = petfood_review_df_temp.withColumn('Matched_Strings', direct_mapping(F.array("ReviewSents", "Keywords_list", "Processed_taxonomy")))
  petfood_review_df_temp = petfood_review_df_temp.filter(F.col("Matched_Strings").isNotNull())
  df_list.append(petfood_review_df_temp)
df_concat_petfood = reduce(DataFrame.unionAll, df_list)

# COMMAND ----------

os.makedirs(direct_matching_result,exist_ok=True)
complete_petfood_taggings = df_concat_petfood.join(petfood_review_df.drop(*["ReviewSents","reviewContent","reviewTitle","review"]), on=["row_id"], how="left")
complete_petfood_taggings.repartition(10).write.mode('overwrite').format("parquet").option("header","true").save(direct_matching_result+'/complete_petfood_taggings_incr')

# COMMAND ----------

# MAGIC %r
# MAGIC update_status_of_notebook(sc,notebook_current,notebook_status="completed")

# COMMAND ----------


