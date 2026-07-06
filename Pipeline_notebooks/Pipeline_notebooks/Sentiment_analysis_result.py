# Databricks notebook source
# MAGIC %run ./utils/InitialScripts

# COMMAND ----------

# MAGIC %r
# MAGIC notebook_current <- "Sentiment_analysis_result"
# MAGIC notebook_status <- status_getter_and_start_of_notebook(sc=sc,meta_data=meta_data,delta_table_name=delta_table_name,notebook_current=notebook_current)
# MAGIC 
# MAGIC if(notebook_status=="completed"){
# MAGIC   dbutils.notebook.exit(value="Notebook_Ran")
# MAGIC }
# MAGIC 
# MAGIC notebook_status

# COMMAND ----------

import json
import pandas as pd
from tqdm import tqdm

# COMMAND ----------

def seperate_out_error_review(result):
    result = json.loads(result)
    for key in result.keys():
      if key == 'error':
        return 1
      else:
        return 0

# COMMAND ----------

def split_result(result):
    result = json.loads(result)
    text_list =[]
    sentiment_list =[]
    pos_score_list = []
    neg_score_list = []
    neu_score_list = []
    overall_sentiment = result['overall_sentiment']
    overall_score = result['overall_confidence_scores'][0]
    overall_positive = overall_score['positive']
    overall_negative = overall_score['negative']
    overall_neutral = overall_score['neutral']
    for value in result['sentences']:
        text_list.append(value['text'])
        sentiment_list.append(value['sentiment'])
        scores = value['confidence_scores'][0]
        pos_score_list.append(scores['positive'])
        neg_score_list.append(scores['negative'])
        neu_score_list.append(scores['neutral'])
        
    return pd.Series([text_list,sentiment_list,pos_score_list,neg_score_list,neu_score_list,overall_positive,overall_negative,overall_neutral,overall_sentiment])

# COMMAND ----------

def explode(df):
    df['tmp']=df.apply(lambda row: list(zip(row['reviewsents'],row['sentiment'],row['pos_score'],row['neg_score'],row['neu_score'])), axis=1) 
    df=df.explode('tmp')
    df[['reviewsents','sentiment','pos_score','neg_score','neu_score']]=pd.DataFrame(df['tmp'].tolist(), index=df.index)
    df.drop(columns='tmp', inplace=True)
    return df

# COMMAND ----------

df_list = []
error_df = pd.DataFrame()
for file in dbutils.fs.ls(staging_file_location+'/sentiment_analysis_api_result/'):
  df_sp = spark.read.parquet(file.path)
  df_pd = df_sp.toPandas()
  df_pd['error_flag']= df_pd.API_result.apply(lambda x: seperate_out_error_review(x))
  df_pd_no_error = df_pd[df_pd['error_flag']==0]
  df_pd_no_error = df_pd_no_error.drop(['error_flag'],axis=1)
  df_list.append(df_pd_no_error)
  df_pd_error = df_pd[df_pd['error_flag']==1]
  error_df = pd.concat([error_df,df_pd_error],axis=0,ignore_index=True)

# COMMAND ----------

sentiment_analysis_split_result_incr = os.path.join(staging_file_location,'sentiment_analysis_api_result_splited_incr')
os.makedirs(sentiment_analysis_split_result_incr,exist_ok=True)
import datetime
today = str(datetime.date.today())
today

# COMMAND ----------

for i in range(0,4):
  df_list_taken = df_list[i*50:(i+1)*50]
  df_list_sp = []
  for df in tqdm(df_list_taken):
      df[['reviewsents','sentiment','pos_score','neg_score','neu_score','overall_pos','overall_neg','overall_neu','overall_sentiment']]= df.API_result.apply(lambda x:split_result(x))
      df = explode(df)
      df_sp = spark.createDataFrame(df)
      df_list_sp.append(df_sp)
  df_concat_part = reduce(DataFrame.unionAll, df_list_sp)
  df_concat_part.write.partitionBy('overall_sentiment').option("header","true").mode('overwrite').csv(sentiment_analysis_split_result_incr+'/part'+str(i))

# COMMAND ----------

df_list_split = []
for file in dbutils.fs.ls(sentiment_analysis_split_result_incr):
      file_name = file.name
      if file_name.find('part')!=-1:
        df= spark.read.format("csv").option("delimiter",",").option("multiline",True).option("header",True).load(file.path)
        df_list_split.append(df)

# COMMAND ----------

df_final = reduce(DataFrame.unionAll, df_list_split)
sentiment_analysis_final_result_incr = os.path.join(staging_file_location,'sentiment_analysis_api_result_final_incr')
os.makedirs(sentiment_analysis_final_result_incr,exist_ok=True)
df_final.write.option("header","true").mode('overwrite').csv(sentiment_analysis_final_result_incr+'/final_combined_result'+'/'+today)

# COMMAND ----------

df = spark.read.format("csv").option("delimiter",",").option("multiline",True).option("header",True).load(sentiment_analysis_final_result_incr+'/final_combined_result'+'/'+today)
df.count()

# COMMAND ----------

df_grouped = df.groupby('sentiment').agg(F.count('reviewSignature').alias('unique_review'))
display(df_grouped)

# COMMAND ----------

# MAGIC %r
# MAGIC update_status_of_notebook(sc,notebook_current,notebook_status="completed")

# COMMAND ----------


