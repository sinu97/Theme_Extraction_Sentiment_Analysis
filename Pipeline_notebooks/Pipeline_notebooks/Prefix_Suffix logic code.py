# Databricks notebook source
# MAGIC %run ./utils/InitialScripts

# COMMAND ----------

# MAGIC %r
# MAGIC notebook_current <- "Prefix_Suffix logic code"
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

#reading the direct matching result for the petfood
petfood_direct_mapping_result = spark.read.parquet(direct_matching_result+'/complete_petfood_taggings_incr',header=True,inferSchema=True)
petfood_direct_mapping_result.count()

# COMMAND ----------

#reading the direct matching result for litter category
litter_direct_mapping_result = spark.read.format("csv").option("delimiter",",").option("multiline",True).option("header",True).load(direct_matching_result+'/complete_litter_taggings_incr')
litter_direct_mapping_result.count()

# COMMAND ----------

len(petfood_direct_mapping_result.select('Theme').distinct().collect())

# COMMAND ----------

len(litter_direct_mapping_result.select('Theme').distinct().collect())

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
TaxoNomy = pd.concat([taxonomy_file_without_proximity,taxonomy_file_with_proximity],ignore_index=True)
TaxoNomy.head()

# COMMAND ----------

# DBTITLE 1,Filtering the free themes from taxonomy file
theme_names = list(TaxoNomy["Theme"])
FREE_THEMES = [theme_name for theme_name in theme_names  if ("No " in theme_name or " Free" in theme_name)]
FREE_THEMES = [theme for theme in FREE_THEMES if theme not in exclusion_list_free_themes]
len(FREE_THEMES)

# COMMAND ----------

# DBTITLE 1,Separating out litter and petfood free themes
FREE_THEMES_litter = [ x  for x in FREE_THEMES if str(x).find('Litter')!= -1]
FREE_THEMES_petfood = list(set(FREE_THEMES).difference(set(FREE_THEMES_litter)))
print(len(FREE_THEMES_litter),len(FREE_THEMES_petfood))

# COMMAND ----------

# DBTITLE 1,Free themes petfood
free_theme_taggings_petfood = petfood_direct_mapping_result.filter(F.col("Theme").isin(FREE_THEMES_petfood))
theme_list = free_theme_taggings_petfood.select('Theme').distinct().collect()
theme_list = [row.Theme for row in theme_list]
len(theme_list)

# COMMAND ----------

# DBTITLE 1,Direct Matching on free themes petfood
free_theme_filter = F.udf(lambda arr: free_theme_additional_chk(arr), StringType())
free_theme_taggings_petfood = free_theme_taggings_petfood.withColumn('FinalMappedStrings', free_theme_filter(F.array("ReviewSents", "Matched_Strings", "Processed_taxonomy")))
free_theme_taggings_petfood = free_theme_taggings_petfood.filter(F.col("FinalMappedStrings").isNotNull())

# COMMAND ----------

free_theme_taggings_petfood_defined = petfood_direct_mapping_result[petfood_direct_mapping_result['Theme'].isin(free_themes_petfood_defined)]
theme_list = free_theme_taggings_petfood_defined.select('Theme').distinct().collect()
theme_list = [row.Theme for row in theme_list]
len(theme_list)

# COMMAND ----------

# DBTITLE 1,Direct matching for free themes petfood with defined threshold
free_theme_filter = F.udf(lambda arr: free_theme_additional_chk_defined(arr), StringType())
free_theme_taggings_petfood_defined = free_theme_taggings_petfood_defined.withColumn('FinalMappedStrings', free_theme_filter(F.array("ReviewSents", "Matched_Strings", "Processed_taxonomy","Theme")))
free_theme_taggings_petfood_defined = free_theme_taggings_petfood_defined.filter(F.col("FinalMappedStrings").isNotNull())

# COMMAND ----------

free_theme_taggings_petfood_final = free_theme_taggings_petfood.unionByName(free_theme_taggings_petfood_defined)
len(free_theme_taggings_petfood_final.select('Theme').distinct().collect())

# COMMAND ----------

os.makedirs(prefix_suffix_result,exist_ok=True)

# COMMAND ----------

# DBTITLE 1,Saving the result of free themes petfood
free_theme_taggings_petfood_final.repartition(5).write.mode('overwrite').format("csv").option("header", "true").save(prefix_suffix_result+'/petfood_taggings_free_theme_incr')

# COMMAND ----------

# DBTITLE 1,Filter the free themes litter
free_theme_taggings_litter = litter_direct_mapping_result.filter(F.col("Theme").isin(FREE_THEMES_litter))
theme_list = free_theme_taggings_litter.select('Theme').distinct().collect()
theme_list = [row.Theme for row in theme_list]
len(theme_list)

# COMMAND ----------

# DBTITLE 1,Direct matching on free themes litter
free_theme_filter = F.udf(lambda arr: free_theme_additional_chk_litter(arr), StringType())
free_theme_taggings_litter = free_theme_taggings_litter.withColumn('FinalMappedStrings', free_theme_filter(F.array("ReviewSents", "Matched_Strings", "Processed_taxonomy")))
free_theme_taggings_litter = free_theme_taggings_litter.filter(F.col("FinalMappedStrings").isNotNull())

# COMMAND ----------

# DBTITLE 1,Saving the result of free themes litter
free_theme_taggings_litter.repartition(5).write.mode('overwrite').format("com.databricks.spark.csv").option("header", "true").save(prefix_suffix_result+'/litter_taggings_free_theme_incr')

# COMMAND ----------

# MAGIC %r
# MAGIC update_status_of_notebook(sc,notebook_current,notebook_status="completed")

# COMMAND ----------


