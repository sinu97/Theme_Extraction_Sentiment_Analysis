# Databricks notebook source
# MAGIC %run ./utils/InitialScripts

# COMMAND ----------

# MAGIC %r
# MAGIC notebook_current <- "Ngram logic code for defined proximity"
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

#reading the direct matching result for all category themes
allcategory_direct_mapping_result = spark.read.format("csv").option("delimiter",",").option("multiline",True).option("header",True).load(direct_matching_result+'/complete_allcategory_taggings_incr')

# COMMAND ----------

#reading the direct matching result for petfood category
petfood_direct_mapping_result = spark.read.parquet(direct_matching_result+'/complete_petfood_taggings_incr',header=True,inferSchema=True)
petfood_direct_mapping_result = petfood_direct_mapping_result[~((petfood_direct_mapping_result['Theme']=='Weight Management') & (petfood_direct_mapping_result['taxonomy_file']=='TH'))]

# COMMAND ----------

#reading the litter matching result for litter category
litter_direct_mapping_result = spark.read.format("csv").option("delimiter",",").option("multiline",True).option("header",True).load(direct_matching_result+'/complete_litter_taggings_incr')

# COMMAND ----------

#reading the main merged data to bring the reviewsignature column to remove the duplications
review_merged_productdim = spark.read.parquet(staging_file_location+'/review_merged_productdim_withicube_incr',header=True,
        inferSchema=True,)
review_merged_productdim_filter = review_merged_productdim.select(['id','reviewSignature'])
review_merged_productdim_filter.count()

# COMMAND ----------

#bring the review signature column in all category direct matching result
allcategory_direct_mapping_result = allcategory_direct_mapping_result.join(review_merged_productdim_filter, on=["id"], how="inner")
# bring the review signature column in petfood category direct matching result
petfood_direct_mapping_result = petfood_direct_mapping_result.join(review_merged_productdim_filter, on=["id"], how="inner")
# bring the review signature column in litter category direct matching result
litter_direct_mapping_result = litter_direct_mapping_result.join(review_merged_productdim_filter, on=["id"], how="inner")

# COMMAND ----------

# DBTITLE 1,Taxonomy file
taxonomy_file_without_proximity = spark.read.option("multiline", "true").option("quote", '"').option("header", "true").option("escape", "\\").option("escape",'"').csv(taxonomy_file_location+'/'+taxonomy_file)

# COMMAND ----------

taxonomy_file_with_proximity = spark.read.option("multiline", "true").option("quote", '"').option("header", "true").option("escape", "\\").option("escape",'"').csv(taxonomy_file_location+'/'+'taxonomy_processing_R&R_proximity_themes.csv')

# COMMAND ----------

taxonomy_file_without_proximity = taxonomy_file_without_proximity.toPandas()
taxonomy_file_with_proximity = taxonomy_file_with_proximity.toPandas()
TaxoNomy = pd.concat([taxonomy_file_without_proximity,taxonomy_file_with_proximity],ignore_index=True)

# COMMAND ----------

# Create a list of Taxonomy words
TaxoNomy_words = list(TaxoNomy["Theme Boolean"])
TaxoNomy_words = [re.sub("[^\sa-zA-Z0-9]", " ", words) for words in TaxoNomy_words]
TaxoNomy_words = [re.sub("\xa0|\n", " ", words) for words in TaxoNomy_words]
TaxoNomy_words = [words.replace(" +", " ") for words in TaxoNomy_words]
TaxoNomy_words = [words.split(" ") for words in TaxoNomy_words]
TaxoNomy_words = [pat for sublist in TaxoNomy_words for pat in sublist]
TaxoNomy_words = [word for word in TaxoNomy_words if (len(word)>2 or word in ["gi","no","iv"])]
TaxoNomy_words = [word for word in TaxoNomy_words if not (word in ["barf", "barfs"])]
TaxoNomy_words = list(set(TaxoNomy_words))

# COMMAND ----------

all_category_ngram_themes = []
petfood_ngram_themes = []
litter_ngram_themes = []
for keys in all_ngram_dict.keys():
  all_category_ngram_themes.append(keys)
for keys in petfood_ngram_dict.keys():
  petfood_ngram_themes.append(keys)
for keys in litter_ngram_dict.keys():
  litter_ngram_themes.append(keys)
len(all_category_ngram_themes),len(petfood_ngram_themes),len(litter_ngram_themes)

# COMMAND ----------

# DBTITLE 1,Filter litter category dataframe for ngram
n_gram_taggings_litter_category = litter_direct_mapping_result.filter(F.col("Theme").isin(litter_ngram_themes))
theme_list = n_gram_taggings_litter_category.select('Theme').distinct().collect()
theme_list = [row.Theme for row in theme_list]
len(theme_list)

# COMMAND ----------

ngram_df_list_litter_category = main_ngram_function_same_proximity(n_gram_taggings_litter_category,litter_ngram_dict,litter_ngram_themes)
ngram_litter_category_single_proximity = reduce(DataFrame.unionAll, ngram_df_list_litter_category)
ngram_litter_category_single_proximity = ngram_litter_category_single_proximity.drop(*['reviewSignature'])

# COMMAND ----------

# DBTITLE 1,Filter all category dataframe for ngram
n_gram_taggings_all_category = allcategory_direct_mapping_result.filter(F.col("Theme").isin(all_category_ngram_themes))
theme_list = n_gram_taggings_all_category.select('Theme').distinct().collect()
theme_list = [row.Theme for row in theme_list]
len(theme_list)

# COMMAND ----------

ngram_df_list_all_category = main_ngram_function_same_proximity(n_gram_taggings_all_category,all_ngram_dict,all_category_ngram_themes)
ngram_all_category_single_proximity = reduce(DataFrame.unionAll, ngram_df_list_all_category)
ngram_all_category_single_proximity = ngram_all_category_single_proximity.drop(*['reviewSignature'])

# COMMAND ----------

# DBTITLE 1,For petfood category
n_gram_taggings_petfood = petfood_direct_mapping_result.filter(F.col("Theme").isin(petfood_ngram_themes))
theme_list = n_gram_taggings_petfood.select('Theme').distinct().collect()
theme_list = [row.Theme for row in theme_list]
len(theme_list)

# COMMAND ----------

ngram_df_list_petfood = main_ngram_function_same_proximity(n_gram_taggings_petfood,petfood_ngram_dict,petfood_ngram_themes)
ngram_petfood_single_proximity = reduce(DataFrame.unionAll, ngram_df_list_petfood)
ngram_petfood_single_proximity = ngram_petfood_single_proximity.drop(*['reviewSignature'])

# COMMAND ----------

# DBTITLE 1,Petfood multiple proximity
ngram_petfood_multiple_proximity = main_ngram_function_multiple_proximity(petfood_direct_mapping_result,petfood_multiple_ngram_dict)
ngram_petfood_multiple_proximity = ngram_petfood_multiple_proximity.drop(*['reviewSignature','string_list','Flag'])

# COMMAND ----------

# DBTITLE 1,All category multiple proximity
ngram_all_category_multiple_proximity = main_ngram_function_multiple_proximity(allcategory_direct_mapping_result,all_category_multiple_ngram_dict)
ngram_all_category_multiple_proximity = ngram_all_category_multiple_proximity.drop(*['reviewSignature','string_list','Flag'])

# COMMAND ----------

# DBTITLE 1,Combined result of same and multiple proximity themes
df_ngram_petfood_final = ngram_petfood_single_proximity.unionByName(ngram_petfood_multiple_proximity)
df_ngram_allcategory_final = ngram_all_category_single_proximity.unionByName(ngram_all_category_multiple_proximity)

# COMMAND ----------

# DBTITLE 1,Saving the result
os.makedirs(ngram_result,exist_ok=True)
df_ngram_allcategory_final.repartition(5).write.mode('overwrite').format("com.databricks.spark.csv").option("header", "true").save(ngram_result+"/all_category_taggings_ngram_proximity_incr")
df_ngram_petfood_final.repartition(5).write.mode('overwrite').format("com.databricks.spark.csv").option("header", "true").save(ngram_result+"/petfood_taggings_ngram_proximity_incr")

# COMMAND ----------

ngram_litter_category_single_proximity.repartition(5).write.mode('overwrite').format("com.databricks.spark.csv").option("header", "true").save(ngram_result+"/litter_taggings_ngram_proximity_incr")

# COMMAND ----------

# MAGIC %r
# MAGIC update_status_of_notebook(sc,notebook_current,notebook_status="completed")

# COMMAND ----------


