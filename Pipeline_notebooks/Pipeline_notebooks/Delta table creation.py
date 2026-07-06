# Databricks notebook source
# MAGIC %run ./utils/InitialScripts

# COMMAND ----------

# MAGIC %r
# MAGIC notebook_current <- "Delta table creation"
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

df_petfood_taggings_final = spark.read.format("csv").option("delimiter",",").option("multiline",True).option("header",True).load(final_tagging_result+'/petfood_taggings_final_after_pos_incr')
df_litter_taggings_final = spark.read.format("csv").option("delimiter",",").option("multiline",True).option("header",True).load(final_tagging_result+'/litter_taggings_final_before_pos_incr')
df_allcategory_taggings_final = spark.read.format("csv").option("delimiter",",").option("multiline",True).option("header",True).load(final_tagging_result+'/allcategory_taggings_final_after_pos_incr')

# COMMAND ----------

# DBTITLE 1,All review tagging combined
df_review_tagging_combined = df_litter_taggings_final.unionByName(df_petfood_taggings_final).unionByName(df_allcategory_taggings_final)

# COMMAND ----------

# DBTITLE 1,Reading review merged product file
review_merged_productdim = spark.read.parquet(staging_file_location+'/review_merged_productdim_withicube_incr',header=True,
        inferSchema=True,)
review_merged_productdim.count()

# COMMAND ----------

review_merged_productdim_filter = review_merged_productdim.select(['id','owner','reviewWebsite','c_brand_group','reviewDataCreated','reviewSignature','product_key'])
df_review_tagging_combined = df_review_tagging_combined.join(review_merged_productdim_filter, on=["id"], how="inner")

# COMMAND ----------

# DBTITLE 1,Creating theme dataset
df_theme = df_review_tagging_combined.select(['id','ReviewSents','Theme','reviewDataCreated','FinalMappedStrings','reviewSignature','Raw_review'])
df_theme = df_theme.dropDuplicates(["id","ReviewSents","reviewSignature","Theme"])
df_theme.count()

# COMMAND ----------

# DBTITLE 1,Bringing the category column for R&R themes
taxonomy_file_without_proximity = spark.read.option("multiline", "true").option("quote", '"').option("header", "true").option("escape", "\\").option("escape",'"').csv(taxonomy_file_location+'/'+taxonomy_file)

taxonomy_file_with_proximity = spark.read.option("multiline", "true").option("quote", '"').option("header", "true").option("escape", "\\").option("escape",'"').csv(taxonomy_file_location+'/'+'taxonomy_processing_R&R_proximity_themes.csv')

taxonomy_file_without_proximity = taxonomy_file_without_proximity.toPandas()
taxonomy_file_with_proximity = taxonomy_file_with_proximity.toPandas()
taxonomy_file = pd.concat([taxonomy_file_without_proximity,taxonomy_file_with_proximity],ignore_index=True)
taxonomy_file.head()

# COMMAND ----------

def rename_variety(theme):
  if theme == 'variety':
    return 'Variety Product'
  else:
    return theme
  
def rename_theme(theme):
  return theme.strip()

taxonomy_RR = taxonomy_file[taxonomy_file['taxonomy_file']=='R&R']
taxonomy_RR = taxonomy_RR.drop(['Abbrevations Used','ADD_FREE','comparison'],axis=1)
taxonomy_RR['theme_processed'] = taxonomy_RR.Theme.apply(lambda x:rename_variety(x))
taxonomy_RR['theme_processed_final'] = taxonomy_RR.theme_processed.apply(lambda x:rename_theme(x))
taxonomy_RR = ks.from_pandas(taxonomy_RR).to_spark()
taxonomy_RR = taxonomy_RR.select(['theme_processed_final','Category','taxonomy_file'])

# COMMAND ----------

# DBTITLE 1,Bringing the trends column for TH themes
expression_dim = read_icube_data(icube_source_dir+"/claims/expression_dim/")
expression_dim_filter = expression_dim.select(['expression_name','trend'])
expression_dim_filter_dedup = expression_dim_filter.dropDuplicates(["expression_name","trend"])

# COMMAND ----------

expression_name = spark.read.csv(taxonomy_file_location+'/expression_name.csv',header=True,inferSchema=True,)
expression_name = expression_name.withColumnRenamed('expression_name', 'Theme')

# COMMAND ----------

taxonomy_TH = taxonomy_file[taxonomy_file['taxonomy_file']=='TH']
taxonomy_TH = taxonomy_TH[['Theme','taxonomy_file']]
taxonomy_TH = spark.createDataFrame(taxonomy_TH)
taxonomy_TH = taxonomy_TH.join(expression_name, on=["Theme"], how="left")

# COMMAND ----------

taxonomy_TH = taxonomy_TH.withColumnRenamed("trend","category/trend")
taxonomy_RR = taxonomy_RR.withColumnRenamed('theme_processed_final',"Theme")
taxonomy_RR =  taxonomy_RR.withColumnRenamed('Category',"category/trend")
theme_combined = taxonomy_RR.unionByName(taxonomy_TH)
theme_combined = theme_combined.withColumnRenamed('Theme', 'theme')
display(theme_combined)

# COMMAND ----------

def rename_theme_combined(theme):
  return theme.strip()

theme_combined_pd = theme_combined.toPandas()
theme_combined_pd['theme'] = theme_combined_pd.theme.apply(lambda x:rename_theme_combined(x))
theme_combined_sp = spark.createDataFrame(theme_combined_pd)
theme_combined_sp = theme_combined_sp[~theme_combined_sp['theme'].isin(['Lifestage (ALL)'])]
theme_combined_sp = theme_combined_sp[~((theme_combined_sp['Theme']=='Weight Management') & (theme_combined_sp['taxonomy_file']=='TH'))]
display(theme_combined_sp)

# COMMAND ----------

# MAGIC %sql
# MAGIC Create Database if not exists ratings_reviews

# COMMAND ----------

import calendar
from datetime import datetime
 
c = calendar.Calendar(firstweekday=calendar.SUNDAY)
monthcal = c.monthdatescalendar(datetime.today().year, datetime.today().month)
 
try:
    specific_days = [day for week in monthcal for day in week if
            day.weekday() == calendar.WEDNESDAY and day.month == datetime.today().month]
    print(specific_days)
except IndexError:
    print('No date found')
import datetime
today = datetime.date.today()
first = today.replace(day=1)
lastMonth = first - datetime.timedelta(days=1)
previous_month = lastMonth.strftime("%b")
print('previuos month',previous_month)
print("today date is",today)

# COMMAND ----------

df_theme_prev = spark.read.format('delta').load(review_with_icube_theme)
print(df_theme_prev.count())

# COMMAND ----------

# DBTITLE 1,Saving the final review_mapped_theme data
if today == specific_days[2] and previous_month =='Apr':
  print('delta table updation monthly when previous month is April')
  df_theme_prev = spark.read.format('delta').load(review_with_icube_theme)
  df_theme_prev = df_theme_prev.withColumn('run_date',F.lit('2022-04-10'))
  df_theme = df_theme.withColumn('run_date',F.lit(str(today)))
  df_theme_union = df_theme_prev.unionByName(df_theme)
  df_theme_union.write.partitionBy("run_date").format("delta").mode("overwrite") \
     .option("overwriteSchema", "true")\
     .saveAsTable("ratings_reviews.4sight_review_with_theme_expression",path=review_with_icube_theme)

else:
  print('delta table updation weekly')
  df_theme_prev = spark.read.format('delta').load(review_with_icube_theme)
  df_theme = df_theme.withColumn('run_date',F.lit(str(today)))
  df_theme_union = df_theme_prev.unionByName(df_theme)
  df_theme_union.write.partitionBy("run_date").format("delta").mode("overwrite") \
     .option("overwriteSchema", "true")\
     .saveAsTable("ratings_reviews.4sight_review_with_theme_expression",path=review_with_icube_theme)
  
  

# COMMAND ----------

list_file = dbutils.fs.ls(review_with_icube_theme)
for file in list_file:
  file_path = file.path
  if file_path.split('/')[-1].find('part')==-1:
     print(file_path)

# COMMAND ----------

# DBTITLE 1,Saving the theme mapped category
# MAGIC %sql
# MAGIC DROP TABLE IF EXISTS ratings_reviews.theme_category_mapped

# COMMAND ----------

theme_combined_sp.write \
   .format("delta") \
   .mode("overwrite") \
   .option("overwriteSchema", "true")\
   .saveAsTable("ratings_reviews.theme_category_mapped",path=theme_category)

# COMMAND ----------

from datetime import datetime
from dateutil.relativedelta import relativedelta
five_yrs_ago = str(datetime.now() - relativedelta(years=5))
five_yrs_ago_date = five_yrs_ago.split(' ')[0]
print(review_merged_productdim.count())
print(five_yrs_ago_date)
review_merged_productdim = review_merged_productdim[review_merged_productdim['reviewDataCreated']>=five_yrs_ago_date]
min_date = review_merged_productdim.agg({"reviewDataCreated": "min"}).rdd.collect()[0]
max_date = review_merged_productdim.agg({"reviewDataCreated": "max"}).rdd.collect()[0]
print(min_date,max_date,review_merged_productdim.count())

# COMMAND ----------

# DBTITLE 1,Saving the review merged product dim table
review_merged_productdim = review_merged_productdim.withColumnRenamed('lastSeen', 'last_seen')
review_merged_productdim = review_merged_productdim.withColumnRenamed('reviewContent', 'review_content')
review_merged_productdim = review_merged_productdim.withColumnRenamed('reviewRating', 'review_rating')
review_merged_productdim = review_merged_productdim.withColumnRenamed('reviewWebsite', 'review_website')
review_merged_productdim = review_merged_productdim.withColumnRenamed('reviewData', 'review_data')
review_merged_productdim = review_merged_productdim.withColumnRenamed('reviewUser', 'review_user')
review_merged_productdim = review_merged_productdim.withColumnRenamed('reviewTitle', 'review_title')
review_merged_productdim = review_merged_productdim.withColumnRenamed('reviewDataDiscovered', 'review_data_discovered')
review_merged_productdim = review_merged_productdim.withColumnRenamed('reviewDataCreated', 'review_data_created')
review_merged_productdim = review_merged_productdim.withColumnRenamed('reviewSignature', 'review_signature')
review_merged_productdim = review_merged_productdim.withColumnRenamed('productDataCreated', 'product_data_created')

# COMMAND ----------

#review_website,owner,base_size,c_brand_group,c_brand_expanded,c_category,c_flavours,c_form,c_lifestage,c_price_class,c_segment,c_subcategory,c_subsegment,c_vendor,c_wheel_form,brand_low,item,brand_high,brand_owner, brand_owner_high,c_brand
review_merged_productdim = review_merged_productdim.withColumn('review_website', F.initcap(F.col('review_website')))
review_merged_productdim = review_merged_productdim.withColumn('owner', F.initcap(F.col('owner')))
review_merged_productdim = review_merged_productdim.withColumn('base_size', F.initcap(F.col('base_size')))
review_merged_productdim = review_merged_productdim.withColumn('c_brand_group', F.initcap(F.col('c_brand_group')))
review_merged_productdim = review_merged_productdim.withColumn('c_brand_expanded', F.initcap(F.col('c_brand_expanded')))
review_merged_productdim = review_merged_productdim.withColumn('c_category', F.initcap(F.col('c_category')))
review_merged_productdim = review_merged_productdim.withColumn('c_flavors', F.initcap(F.col('c_flavors')))
review_merged_productdim = review_merged_productdim.withColumn('c_form', F.initcap(F.col('c_form')))
review_merged_productdim = review_merged_productdim.withColumn('c_lifestage', F.initcap(F.col('c_lifestage')))
review_merged_productdim = review_merged_productdim.withColumn('c_price_class', F.initcap(F.col('c_price_class')))
review_merged_productdim = review_merged_productdim.withColumn('c_segment', F.initcap(F.col('c_segment')))
review_merged_productdim = review_merged_productdim.withColumn('c_subcategory', F.initcap(F.col('c_subcategory')))
review_merged_productdim = review_merged_productdim.withColumn('c_subsegment', F.initcap(F.col('c_subsegment')))
review_merged_productdim = review_merged_productdim.withColumn('c_vendor', F.initcap(F.col('c_vendor')))
review_merged_productdim = review_merged_productdim.withColumn('c_wheel_form', F.initcap(F.col('c_wheel_form')))
review_merged_productdim = review_merged_productdim.withColumn('brand_low', F.initcap(F.col('brand_low')))
review_merged_productdim = review_merged_productdim.withColumn('brand_high', F.initcap(F.col('brand_high')))
review_merged_productdim = review_merged_productdim.withColumn('brand_owner', F.initcap(F.col('brand_owner')))
review_merged_productdim = review_merged_productdim.withColumn('brand_owner_high', F.initcap(F.col('brand_owner_high')))
review_merged_productdim = review_merged_productdim.withColumn('c_brand', F.initcap(F.col('c_brand')))
review_merged_productdim = review_merged_productdim.withColumn('name', F.initcap(F.col('name')))
review_merged_productdim = review_merged_productdim.withColumn('item', F.initcap(F.col('item')))
review_merged_productdim = review_merged_productdim.withColumn('c_vendor_expanded', F.initcap(F.col('c_vendor_expanded')))
review_merged_productdim = review_merged_productdim.withColumn('c_brand_group_expanded', F.initcap(F.col('c_brand_group_expanded')))

# COMMAND ----------

review_merged_productdim_prev = spark.read.format('delta').load(review_with_icube_product)
min_date = review_merged_productdim_prev.agg({"review_data_created": "min"}).rdd.collect()[0]
max_date = review_merged_productdim_prev.agg({"review_data_created": "max"}).rdd.collect()[0]
review_merged_productdim_prev.count(),min_date,max_date

# COMMAND ----------

from delta.tables import *
if today == specific_days[2] and previous_month =='Apr':
  print('delta table updation monthly when previous month is April')
  deltaTable = DeltaTable.forPath(spark, review_with_icube_product)
  deltaTable.delete(F.col('review_data_created') < five_yrs_ago_date)
  review_merged_productdim_prev = deltaTable.toDF()
  print(review_merged_productdim_prev.count())
  review_merged_productdim_prev = review_merged_productdim_prev.withColumn('run_date',F.lit('2022-04-10'))
  review_merged_productdim = review_merged_productdim.withColumn('run_date',F.lit(str(today)))
  review_merged_productdim_union = review_merged_productdim_prev.unionByName(review_merged_productdim)
  review_merged_productdim_union.write.partitionBy("run_date").format("delta").mode("overwrite") \
     .option("overwriteSchema", "true")\
     .saveAsTable("ratings_reviews.4sight_review_with_icube_product_attributes",path=review_with_icube_product)

else:
  print('delta table updation weekly')
  deltaTable = DeltaTable.forPath(spark, review_with_icube_product)
  deltaTable.delete(F.col('review_data_created') < five_yrs_ago_date)
  review_merged_productdim_prev = deltaTable.toDF()
  review_merged_productdim = review_merged_productdim.withColumn('run_date',F.lit(str(today)))
  review_merged_productdim_union = review_merged_productdim_prev.unionByName(review_merged_productdim)
  review_merged_productdim_union.write.partitionBy("run_date").format("delta").mode("overwrite") \
     .option("overwriteSchema", "true")\
     .saveAsTable("ratings_reviews.4sight_review_with_icube_product_attributes",path=review_with_icube_product)
  
  

# COMMAND ----------

review_merged_productdim_now = spark.read.format('delta').load(review_with_icube_product)
min_date = review_merged_productdim_now.agg({"review_data_created": "min"}).rdd.collect()[0]
max_date = review_merged_productdim_now.agg({"review_data_created": "max"}).rdd.collect()[0]
review_merged_productdim_now.count(),min_date,max_date

# COMMAND ----------

list_file = dbutils.fs.ls(review_with_icube_product)
for file in list_file:
  file_path = file.path
  if file_path.split('/')[-1].find('part')==-1:
     print(file_path)

# COMMAND ----------

# DBTITLE 1,Reading Market facts and market_dim
market_facts = read_icube_data(icube_source_dir+"/market/market_facts/")
market_dim = read_icube_data(icube_source_dir+"/market/market_dim/")

# COMMAND ----------

market_dim_filter = market_dim.select(['nielsen_market_key','aggregate_name'])
market_facts = market_facts.withColumn("date_key", F.to_date(F.col("date_key").cast("string"), \
    'yyyyMMdd'))
market_facts = market_facts.withColumn('year',F.year("date_key"))
market_facts = market_facts.withColumn('month',F.month("date_key"))
market_facts = market_facts.withColumn('month_year', 
                    F.concat(F.col('month').cast('string'),F.lit('-'),F.col('year').cast('string')))
market_facts_joined_dim = market_facts.join(market_dim_filter, on=["nielsen_market_key"], how="left")

# COMMAND ----------

market_facts_joined_dim = market_facts_joined_dim.filter(~F.col('aggregate_name').isin(['AOC+PR']))
market_facts_joined_dim.select('aggregate_name').distinct().collect()

# COMMAND ----------

market_facts_joined_dim = market_facts_joined_dim.dropDuplicates(['product_key','month_year'])

# COMMAND ----------

df_group = market_facts_joined_dim.groupBy(['product_key','month_year']).agg(F.sum("sales_dollars").alias("sum_sales_dollars"),F.avg("acv").alias("avg_acv"))
display(df_group)

# COMMAND ----------

# DBTITLE 1,Saving the market facts table
df_group.write \
   .format("delta") \
   .mode("overwrite") \
   .option("overwriteSchema", "true")\
   .saveAsTable("ratings_reviews.4sight_product_with_icube_sales_attributes",path=product_with_icube_sales)

# COMMAND ----------

# DBTITLE 1,Sentiment Analysis result saving
sentiment_prediction_custom_model = os.path.join(staging_file_location,'sentiment_prediction_custom_model')
sentiment_prediction = spark.read.format("csv").option("delimiter",",").option("multiline",True).option("header",True).load(sentiment_prediction_custom_model+'/sentiment_prediction_custom_model_all_class_incr')
sentiment_prediction.count()

# COMMAND ----------

sentiment_prediction = sentiment_prediction.drop(*['preprocessed_reviewsents','prediction_score'])
def preprocessing(df,column):
  text = df[column]
  text = str(text)
  text = text.lower()
  text =list(text)
  if len(text)>3 and text[-1] in ['.','?','!','\n'] and text[-2] not in ['!'] and text[-3] not in ['!']:
       text_final = ''.join(text[:-1])
  elif len(text)>3 and text[-1] in ['!'] and text[-2] in ['!'] and text[-3] not in ['!']:
       text_final =  ''.join(text[:-2])
  elif len(text)>3 and text[-1] in ['!'] and text[-2] in ['!'] and text[-3] in ['!']:
       text_final=  ''.join(text[:-3])
  else:
       text_final =  ''.join(text)
  sent_words = text_final.split()
  for i, word in enumerate(sent_words):
      if word.isdigit():
        sent_words[i] = num2words(int(word))
  processedtext = " ".join(sent_words)
  #lemmatization
  doc = load_model(processedtext)
  processedtext = " ".join([token.lemma_ for token in doc])
  
  return (df.reviewSignature,df.reviewsents,df.sentiment,df.actual_encode,df.sentiment_score,processedtext)

load_model = spacy.load('en_core_web_sm', disable = ['parser','ner'])
sentiment_prediction_part= sentiment_prediction.repartition(100)
processedtext = sentiment_prediction_part.rdd.map(lambda x: preprocessing(x,'reviewsents'))
columns = sentiment_prediction.columns+['pre_reviewsents']
preprocessed_sentiment_prediction = processedtext.toDF(columns)
preprocessed_sentiment_prediction.write.mode('overwrite').parquet(staging_file_location+'/preprocessed_sentiment_prediction_incr')

# COMMAND ----------

preprocessed_sentiment_prediction = spark.read.parquet(staging_file_location+'/preprocessed_sentiment_prediction_incr',header=True,inferSchema=True)
review_df = spark.read.parquet(staging_file_location+'/review_merged_productdim_withicube_incr',header=True,
        inferSchema=True,)
review_df_filter = review_df.select(['id','reviewSignature','reviewDataCreated'])
preprocessed_sentiment_prediction.count(),review_df_filter.count()

# COMMAND ----------

sentiment_prediction_id = review_df_filter.join(preprocessed_sentiment_prediction, on=["reviewSignature"], how="left")
sentiment_prediction_id = sentiment_prediction_id.filter(F.col("reviewsents").isNotNull())
sentiment_prediction_id.count(),len(sentiment_prediction_id.select('reviewSignature').distinct().collect())

# COMMAND ----------

sentiment_prediction_id = sentiment_prediction_id.drop(*['reviewsents'])
sentiment_prediction_id = sentiment_prediction_id.withColumnRenamed('pre_reviewsents', 'ReviewSents')

# COMMAND ----------

sentiment_prediction_id = sentiment_prediction_id[sentiment_prediction_id['reviewDataCreated']>=five_yrs_ago_date]
min_date = sentiment_prediction_id.agg({"reviewDataCreated": "min"}).rdd.collect()[0]
max_date = sentiment_prediction_id.agg({"reviewDataCreated": "max"}).rdd.collect()[0]
print(min_date,max_date)

# COMMAND ----------

sentiment_prediction_id = sentiment_prediction_id.withColumn('id_sent_sig', F.concat(F.col('id'),F.col('ReviewSents'),F.col('reviewSignature')))
sentiment_prediction_id_dedup = sentiment_prediction_id.drop_duplicates(['id_sent_sig'])

# COMMAND ----------

review_mapped_theme = spark.read.format("delta").load(review_with_icube_theme)
print(review_mapped_theme.count())
review_mapped_theme = review_mapped_theme[review_mapped_theme['reviewDataCreated']>=five_yrs_ago_date]
min_date = review_mapped_theme.agg({"reviewDataCreated": "min"}).rdd.collect()[0]
max_date = review_mapped_theme.agg({"reviewDataCreated": "max"}).rdd.collect()[0]
print(min_date,max_date,review_mapped_theme.count())

# COMMAND ----------

review_mapped_theme = review_mapped_theme.withColumn('id_sent_sig', F.concat(F.col('id'),F.col('ReviewSents'),F.col('reviewSignature')))
prediction_df_final = sentiment_prediction_id_dedup.join(review_mapped_theme.drop(*['ReviewSents','reviewSignature','id','reviewDataCreated']), on=["id_sent_sig"], how="left")

prediction_df_final_filter = prediction_df_final.select(['id','reviewSignature','reviewDataCreated','Raw_review','ReviewSents','sentiment','sentiment_score','FinalMappedStrings','Theme'])

prediction_df_final_filter = prediction_df_final_filter.withColumnRenamed('ReviewSents', 'review_sents')
prediction_df_final_filter = prediction_df_final_filter.withColumnRenamed('Raw_review', 'review')
prediction_df_final_filter = prediction_df_final_filter.withColumnRenamed('reviewSignature', 'review_signature')
prediction_df_final_filter = prediction_df_final_filter.withColumnRenamed('Theme', 'theme')
prediction_df_final_filter = prediction_df_final_filter.withColumnRenamed('FinalMappedStrings', 'mapped_strings')
prediction_df_final_filter = prediction_df_final_filter.withColumnRenamed('reviewDataCreated', 'review_data_created')
prediction_df_final_filter = prediction_df_final_filter.na.fill(value="untagged",subset=["theme"])
prediction_df_final_filter = prediction_df_final_filter.na.fill(value="unmapped",subset=["mapped_strings"])
prediction_df_final_filter = prediction_df_final_filter[~prediction_df_final_filter['theme'].isin('Lifestage (ALL)')]

# COMMAND ----------

def replace(column, value):
    return when(column != value, column).otherwise(lit(None))
  
prediction_df_final_filter = prediction_df_final_filter.withColumn("theme", replace(col("theme"), "untagged"))
prediction_df_final_filter = prediction_df_final_filter.withColumn("mapped_strings", replace(col("mapped_strings"), "unmapped"))

# COMMAND ----------

sentiment_prediction_final = os.path.join(solution_file_location,'4sight_review_by_theme_sentiment')
os.makedirs(sentiment_prediction_final,exist_ok=True)
sentiment_prediction_final

# COMMAND ----------

prediction_df_final_filter.count()

# COMMAND ----------

prediction_df_final_filter_prev = spark.read.format('delta').load(sentiment_prediction_final)
print(prediction_df_final_filter_prev.count())
min_date = prediction_df_final_filter_prev.agg({"review_data_created": "min"}).rdd.collect()[0]
max_date = prediction_df_final_filter_prev.agg({"review_data_created": "max"}).rdd.collect()[0]
print(min_date,max_date)

# COMMAND ----------

from delta.tables import *
if today == specific_days[2] and previous_month =='Apr':
  print('delta table updation monthly when previous month is April')
  deltaTable = DeltaTable.forPath(spark, sentiment_prediction_final)
  deltaTable.delete(F.col('review_data_created') < five_yrs_ago_date)
  prediction_df_final_filter_prev = deltaTable.toDF()
  print(prediction_df_final_filter_prev.count())
  prediction_df_final_filter_prev = prediction_df_final_filter_prev.withColumn('run_date',F.lit('2022-04-10'))
  prediction_df_final_filter = prediction_df_final_filter.withColumn('run_date',F.lit(str(today)))
  prediction_df_union = prediction_df_final_filter_prev.unionByName(prediction_df_final_filter)
  prediction_df_union.write.partitionBy("run_date").format("delta").mode("overwrite") \
     .option("overwriteSchema", "true")\
     .saveAsTable("ratings_reviews.4sight_review_by_theme_sentiment",path=sentiment_prediction_final)

else:
  print('delta table updation weekly')
  deltaTable = DeltaTable.forPath(spark, sentiment_prediction_final)
  deltaTable.delete(F.col('review_data_created') < five_yrs_ago_date)
  prediction_df_final_filter_prev = deltaTable.toDF()
  prediction_df_final_filter_prev = prediction_df_final_filter_prev.drop(*['word_cloud_final'])
  prediction_df_final_filter = prediction_df_final_filter.withColumn('run_date',F.lit(str(today)))
  prediction_df_union = prediction_df_final_filter_prev.unionByName(prediction_df_final_filter)
  prediction_df_union.write.partitionBy("run_date").format("delta").mode("overwrite") \
     .option("overwriteSchema", "true")\
     .saveAsTable("ratings_reviews.4sight_review_by_theme_sentiment",path=sentiment_prediction_final)
  
  

# COMMAND ----------

prediction_df_final_filter_now = spark.read.format('delta').load(sentiment_prediction_final)
min_date = prediction_df_final_filter_now.agg({"review_data_created": "min"}).rdd.collect()[0]
max_date = prediction_df_final_filter_now.agg({"review_data_created": "max"}).rdd.collect()[0]
prediction_df_final_filter_now.count(),min_date,max_date

# COMMAND ----------

# MAGIC %r
# MAGIC update_status_of_notebook(sc,notebook_current,notebook_status="completed")

# COMMAND ----------


