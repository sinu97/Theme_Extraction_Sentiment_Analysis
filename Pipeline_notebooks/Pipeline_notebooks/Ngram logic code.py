# Databricks notebook source
# MAGIC %run ./utils/InitialScripts

# COMMAND ----------

# MAGIC %r
# MAGIC notebook_current <- "Ngram logic code"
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

# DBTITLE 1,Filter petfood dataframe
n_gram_taggings_petfood = petfood_direct_mapping_result.filter(F.col("Theme").isin(ngram_theme_petfood))
theme_list = n_gram_taggings_petfood.select('Theme').distinct().collect()
theme_list = [row.Theme for row in theme_list]
len(theme_list)

# COMMAND ----------

# DBTITLE 1,Creating n_grams for petfood
stopwordList = list(np.setdiff1d(StopWordsRemover().getStopWords(),TaxoNomy_words)) + ["and", "or", "the"]
stopwordList = [word for word in stopwordList if word != "of"]

# Tokenize 
n_gram_taggings_petfood = RegexTokenizer(inputCol="ReviewSents", outputCol="words", pattern="\\W").transform(n_gram_taggings_petfood)

# Transform existing dataframe with the StopWordsRemover
n_gram_taggings_petfood = StopWordsRemover(inputCol="words", outputCol="filtered" ,stopWords=stopwordList).transform(n_gram_taggings_petfood)

# Ngram 
n_gram_taggings_petfood = NGram(inputCol="filtered", outputCol="n-gram").setN(4).transform(n_gram_taggings_petfood)

# COMMAND ----------

# DBTITLE 1,direct matching based on ngrams
n_gram_taggings_petfood = n_gram_taggings_petfood.drop("words", "filtered","Matched_Strings")
n_gram_taggings_petfood = n_gram_taggings_petfood.withColumn("n-gram", F.explode(F.col("n-gram")))
direct_mapping = F.udf(lambda arr: direct_match(arr), StringType())
n_gram_taggings_petfood = n_gram_taggings_petfood.withColumn('Matched_Strings', direct_mapping(F.array("n-gram", "Keywords_list", "Processed_taxonomy")))
n_gram_taggings_petfood = n_gram_taggings_petfood.filter(F.col("Matched_Strings").isNotNull())
n_gram_taggings_petfood = n_gram_taggings_petfood.withColumnRenamed("n-gram", "FinalMappedStrings")

# COMMAND ----------

os.makedirs(ngram_result,exist_ok=True)

# COMMAND ----------

n_gram_taggings_petfood.repartition(5).write.mode('overwrite').format("com.databricks.spark.csv").option("header", "true").save(ngram_result+"/petfood_taggings_ngram_theme_incr")

# COMMAND ----------

# DBTITLE 1,Filter litter dataframe
n_gram_taggings_litter = litter_direct_mapping_result.filter(F.col("Theme").isin(ngram_theme_litter))
theme_list = n_gram_taggings_litter.select('Theme').distinct().collect()
theme_list = [row.Theme for row in theme_list]
len(theme_list)

# COMMAND ----------

# DBTITLE 1,Creating ngrams for litter
stopwordList = list(np.setdiff1d(StopWordsRemover().getStopWords(),TaxoNomy_words)) + ["and", "or", "the"]
stopwordList = [word for word in stopwordList if word != "of"]

# Tokenize 
n_gram_taggings_litter = RegexTokenizer(inputCol="ReviewSents", outputCol="words", pattern="\\W").transform(n_gram_taggings_litter)

# Transform existing dataframe with the StopWordsRemover
n_gram_taggings_litter = StopWordsRemover(inputCol="words", outputCol="filtered" ,stopWords=stopwordList).transform(n_gram_taggings_litter)

# Ngram 
n_gram_taggings_litter = NGram(inputCol="filtered", outputCol="n-gram").setN(4).transform(n_gram_taggings_litter)

# COMMAND ----------

n_gram_taggings_litter = n_gram_taggings_litter.drop("words", "filtered","Matched_Strings")
n_gram_taggings_litter = n_gram_taggings_litter.withColumn("n-gram", F.explode(F.col("n-gram")))
direct_mapping = F.udf(lambda arr: direct_match(arr), StringType())
n_gram_taggings_litter = n_gram_taggings_litter.withColumn('Matched_Strings', direct_mapping(F.array("n-gram", "Keywords_list", "Processed_taxonomy")))
n_gram_taggings_litter = n_gram_taggings_litter.filter(F.col("Matched_Strings").isNotNull())
n_gram_taggings_litter = n_gram_taggings_litter.withColumnRenamed("n-gram", "FinalMappedStrings")

# COMMAND ----------

n_gram_taggings_litter.repartition(5).write.mode('overwrite').format("com.databricks.spark.csv").option("header", "true").save(ngram_result+"/litter_taggings_ngram_theme_incr")

# COMMAND ----------

# MAGIC %r
# MAGIC update_status_of_notebook(sc,notebook_current,notebook_status="completed")

# COMMAND ----------


