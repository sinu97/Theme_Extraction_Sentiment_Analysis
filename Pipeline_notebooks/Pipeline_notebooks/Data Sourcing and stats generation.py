# Databricks notebook source
# MAGIC %run ./utils/InitialScripts

# COMMAND ----------

# MAGIC %r
# MAGIC notebook_current <- "Data Sourcing and stats generation"
# MAGIC notebook_status <- status_getter_and_start_of_notebook(sc=sc,meta_data=meta_data,delta_table_name=delta_table_name,notebook_current=notebook_current)
# MAGIC 
# MAGIC if(notebook_status=="completed"){
# MAGIC   dbutils.notebook.exit(value="Notebook_Ran")
# MAGIC }
# MAGIC 
# MAGIC notebook_status

# COMMAND ----------

Adlsg2_authentication(account_name_data,kv_name,client_secret_key,client_id_key,tenant_id_key)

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

# COMMAND ----------

import datetime
today = datetime.date.today()
first = today.replace(day=1)
lastMonth = first - datetime.timedelta(days=1)
previous_month = lastMonth.strftime("%b")
print('today is',today)
print('previuos month',previous_month)

# COMMAND ----------

ADLS_data_product_review = os.path.join(staging_file_location,'ADLS_data_product_review')
os.makedirs(ADLS_data_product_review,exist_ok=True)

# COMMAND ----------

def find_old_new_data(ADLS_data_product_review):
  
  product_review_list = dbutils.fs.ls(ADLS_data_product_review)
  products_review_old = spark.read.parquet(product_review_list[-2].path,header=True,inferschema=True)
  products_review_new = spark.read.parquet(product_review_list[-1].path,header=True,inferschema=True)
  return products_review_old,products_review_new
   
if today == specific_days[2] and previous_month == 'Apr':
  print('monthly datafetching when previous month is april')
  products_review_old = spark.read.parquet(staging_file_location+'/ADLS_Data_Apr/product_reviews/')

  products = spark.read.format("delta").load(data_source_dir+"products/")
  products_link = spark.read.format("delta").load(data_source_dir+"product_links/")
  products_review_new = spark.read.format("delta").load(data_source_dir+"product_reviews/")
 
  products_review_new.write.mode('overwrite').parquet(ADLS_data_product_review+'/'+str(today))
  
else:
      print('weekly datafetching')
      products = spark.read.format("delta").load(data_source_dir+"products/")
      products_link = spark.read.format("delta").load(data_source_dir+"product_links/")
      products_review = spark.read.format("delta").load(data_source_dir+"product_reviews/")

      products_review.write.mode('overwrite').parquet(ADLS_data_product_review+'/'+str(today))
      products_review_old,products_review_new = find_old_new_data(ADLS_data_product_review)


# COMMAND ----------

print(products_review_old.count(),products.count(),products_link.count(),products_review_new.count())
products_review_old= products_review_old.filter(F.col("id").isNotNull())
products_review_new = products_review_new.filter(F.col("id").isNotNull())
print(products_review_old.count(),products_review_new.count())

# COMMAND ----------

def join_with_aliases(left, right, on, how, right_prefix):
    renamed_right = right.selectExpr( [ col + f" as {col}{right_prefix}" for col in right.columns if col not in on]+ on)
    return left.join(renamed_right, on=on, how=how)
  
def take_incremental_review(products_review_old,products_review_new):

  product_reviews_new_merge = join_with_aliases(left=products_review_new,right=products_review_old,on=["id"],how="left",right_prefix="_right")
  product_reviews_null = product_reviews_new_merge.filter(F.col("reviewSignature_right").isNull())
  product_reviews_not_null = product_reviews_new_merge.filter(F.col("reviewSignature_right").isNotNull())
  
  if product_reviews_null.count()==0:
     products_review_incr = products_review_new
  else:
    products_review_incr = product_reviews_null
  return products_review_incr
    
products_review_incr =  take_incremental_review(products_review_old,products_review_new)
print(products_review_incr.count())

drop_columns = [col  for col in products_review_incr.columns if col.find('_right')!=-1]
products_review_incr = products_review_incr.select([col for col in products_review_incr.columns if col not in drop_columns])

# COMMAND ----------

dataUDF = F.udf(get_upc,StringType())
products = products.withColumn("upc", dataUDF("name"))
display(products)

# COMMAND ----------

len(products.select('id').distinct().collect()),len(products.select('upc').distinct().collect())

# COMMAND ----------

products = products.filter(~products.upc.isin(['Nestle Purina']))

# COMMAND ----------

dataUDF = F.udf(flag_1st_3rdparty,StringType())
products = products.withColumn("flag_1st_3rdparty", dataUDF("name"))
display(products)

# COMMAND ----------

products_link = products_link.withColumn('productDataCreated', 
                                         F.to_date(products_link.productDataCreated.cast(dataType=t.TimestampType()),'yyyy-MM-dd HH:mm:ss.SSSS'))

# COMMAND ----------

len(products_link.select('product').distinct().collect())

# COMMAND ----------

len(list(set((products.select('id').distinct().collect())).intersection(set(products_link.select('product').distinct().collect()))))

# COMMAND ----------

len(list(set((products.select('id').distinct().collect())).difference(set(products_link.select('product').distinct().collect()))))

# COMMAND ----------

# DBTITLE 1,Filtering the required columns
products_link_filter = products_link.select(product_link_columns)
products_filter = products.select(product_data_columns+['flag_1st_3rdparty'])

# COMMAND ----------

products_link_filter = products_link_filter.withColumnRenamed("product","product_id")
products_filter = products_filter.withColumnRenamed("id","product_id")

# COMMAND ----------

link_merged_product = products_link_filter.join(products_filter, on=["product_id"], how="inner")
display(link_merged_product)

# COMMAND ----------

print(link_merged_product.count(),len(link_merged_product.select('product_id').distinct().collect()),len(link_merged_product.select('upc').distinct().collect()),len(link_merged_product.select('id').distinct().collect()))

# COMMAND ----------

columns = ['verified','translatedEnTitle','translatedEnDate','translatedEnContent','alerted','analyzed','color','deleted','language','reviewStatus',
          'size','style']
for cols in columns:
  products_review_incr.groupBy(cols).count().orderBy('count', ascending=False).show()

# COMMAND ----------

products_review_filter = products_review_incr.select(product_review_columns+['verified'])
products_review_filter = products_review_filter.drop(*['reviewSignature2'])

# COMMAND ----------

products_review_filter = products_review_filter.withColumn('lastSeen', 
                                         F.to_date(products_review_filter.lastSeen.cast(dataType=t.TimestampType()),'yyyy-MM-dd HH:mm:ss.SSSS'))
products_review_filter = products_review_filter.withColumn('reviewData', 
                                         F.to_date(products_review_filter.reviewData.cast(dataType=t.TimestampType()),'yyyy-MM-dd HH:mm:ss.SSSS'))
products_review_filter = products_review_filter.withColumn('reviewDataDiscovered', 
                                         F.to_date(products_review_filter.reviewDataDiscovered.cast(dataType=t.TimestampType()),'yyyy-MM-dd HH:mm:ss.SSSS'))
products_review_filter = products_review_filter.withColumn('reviewDataCreated', 
                                         F.to_date(products_review_filter.reviewDataCreated.cast(dataType=t.TimestampType()),'yyyy-MM-dd HH:mm:ss.SSSS'))
display(products_review_filter)

# COMMAND ----------

len(products_review_filter.select('productLink').distinct().collect())

# COMMAND ----------

link_merged_product = link_merged_product.withColumnRenamed("id","link_id")
products_review_filter = products_review_filter.withColumnRenamed("productLink","link_id")

# COMMAND ----------

len(list(set(link_merged_product.select('link_id').distinct().collect()).intersection(set(products_review_filter.select('link_id').distinct().collect()))))

# COMMAND ----------

df_merged_final =  products_review_filter.join(link_merged_product, on=["link_id"], how="inner")
display(df_merged_final)

# COMMAND ----------

df_merged_final = df_merged_final.withColumn("upc", F.lpad(F.col("upc"), 12, '0'))

# COMMAND ----------

len(df_merged_final.select('link_id').distinct().collect()),len(df_merged_final.select('upc').distinct().collect())

# COMMAND ----------

df_merged_final = df_merged_final.withColumn("reviewWebsite", \
              F.when(df_merged_final["reviewWebsite"].isin(amazon_version_website), 'amazon.com').otherwise(df_merged_final["reviewWebsite"]))

# COMMAND ----------

df_website = df_merged_final.groupby('reviewWebsite').count()
display(df_website)

# COMMAND ----------

def preprocessed_review_website(text):
    text = str(text)
    return text.split('.')[0]
  
dataUDF = F.udf(preprocessed_review_website,StringType())
df_merged_final = df_merged_final.withColumn("reviewWebsite", dataUDF("reviewWebsite"))
display(df_merged_final)

# COMMAND ----------

df_merged_final = df_merged_final[~df_merged_final['reviewWebsite'].isin(['influenster'])]
df_merged_final = df_merged_final[df_merged_final['reviewDataCreated']>='2014-01-01']
min_date = df_merged_final.agg({"reviewDataCreated": "min"}).rdd.collect()[0]
max_date = df_merged_final.agg({"reviewDataCreated": "max"}).rdd.collect()[0]
print(min_date,max_date)

# COMMAND ----------

df_merged_final.count()

# COMMAND ----------

# DBTITLE 1,Reading Icube data
product_dim = read_icube_data(icube_source_dir+"/product/product_dim/")

# COMMAND ----------

from pyspark.sql.window import Window
product_dim = product_dim.withColumn("rank", F.row_number().over(Window.partitionBy("upc").orderBy(F.col("last_modified_d").desc())))
product_dim = product_dim.filter(F.col("rank") == 1).drop("rank")

# COMMAND ----------

product_dim_filter = product_dim.select(product_dim_columns+['c_vendor_expanded','c_brand_group_expanded'])
product_dim_filter = product_dim_filter.withColumn("upc", F.lpad(F.col("upc"), 12, '0'))

# COMMAND ----------

print(len(product_dim_filter.select('upc').distinct().collect()), len(df_merged_final.select('upc').distinct().collect()))
print(len(set(df_merged_final.select('upc').distinct().collect()).intersection(product_dim_filter.select('upc').distinct().collect())))

# COMMAND ----------

review_merged_productdim_fullreview =  df_merged_final.join(product_dim_filter, on=["upc"], how="inner")
display(review_merged_productdim_fullreview)

# COMMAND ----------

upc_not_having_sales = [1780018740,106864999,3810013056,5000016926,5000042264,5580052003]
review_merged_productdim_fullreview = review_merged_productdim_fullreview.filter(~review_merged_productdim_fullreview.upc.isin(['005000042264']))

# COMMAND ----------

review_merged_productdim_fullreview.write.mode('overwrite').parquet(staging_file_location+'/review_merged_productdim_withicube_incr')

# COMMAND ----------

# MAGIC %r
# MAGIC update_status_of_notebook(sc,notebook_current,notebook_status="completed")

# COMMAND ----------


