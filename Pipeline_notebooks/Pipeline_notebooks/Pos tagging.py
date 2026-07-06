# Databricks notebook source
# MAGIC %pip install spacy 
# MAGIC %pip install num2words

# COMMAND ----------

# MAGIC %run ./utils/InitialScripts

# COMMAND ----------

# MAGIC %r
# MAGIC notebook_current <- "Pos tagging"
# MAGIC notebook_status <- status_getter_and_start_of_notebook(sc=sc,meta_data=meta_data,delta_table_name=delta_table_name,notebook_current=notebook_current)
# MAGIC 
# MAGIC if(notebook_status=="completed"){
# MAGIC   dbutils.notebook.exit(value="Notebook_Ran")
# MAGIC }
# MAGIC 
# MAGIC notebook_status

# COMMAND ----------

import nltk
import spacy
import string
import difflib
import itertools
from nltk.tag import pos_tag
from textblob import TextBlob
from nltk.tokenize import word_tokenize, RegexpTokenizer

# load spacy english package
nlp = spacy.load(r'en_core_web_sm')

# COMMAND ----------

Adlsg2_authentication(account_name_general,kv_name,client_secret_key,client_id_key,tenant_id_key)

# COMMAND ----------

# DBTITLE 1,Reading the direct mapped result for petfood
petfood_direct_mapping_result = spark.read.parquet(direct_matching_result+'/complete_petfood_taggings_incr',header=True,inferSchema=True)
petfood_direct_mapping_result = petfood_direct_mapping_result[~((petfood_direct_mapping_result['Theme']=='Weight Management') & (petfood_direct_mapping_result['taxonomy_file']=='TH'))]

# COMMAND ----------

# DBTITLE 1,Reading the prefix/suffix logic result for petfood
petfood_free_theme_result = spark.read.format("csv").option("delimiter",",").option("multiline",True).option("header",True).load(prefix_suffix_result+'/petfood_taggings_free_theme_incr')

# COMMAND ----------

# DBTITLE 1,Reading the ngram logic result for petfood
petfood_ngram_result = spark.read.format("csv").option("delimiter",",").option("multiline",True).option("header",True).load(ngram_result+"/petfood_taggings_ngram_theme_incr")

# COMMAND ----------

# DBTITLE 1,Reading the ngram logic with defined proximity result for petfood
petfood_ngram_proximity_result = spark.read.format("csv").option("delimiter",",").option("multiline",True).option("header",True).load(ngram_result+"/petfood_taggings_ngram_proximity_incr")

# COMMAND ----------

free_theme_list = petfood_free_theme_result.select('Theme').distinct().collect()
free_theme_list = [row.Theme for row in free_theme_list]
print('length of the free theme list',len(free_theme_list))

ngram_theme_list = ngram_theme_petfood
print('length of the ngram theme list',len(ngram_theme_list))

ngram_proximity_theme_list = []
for key in petfood_ngram_dict.keys():
  ngram_proximity_theme_list.append(key)
for key in petfood_multiple_ngram_dict.keys():
  theme_dict = petfood_multiple_ngram_dict[key]
  for key in theme_dict.keys():
    ngram_proximity_theme_list.append(key)
ngram_proximity_theme_list = list(set(ngram_proximity_theme_list)) 
print('length of the ngram proximity theme list',len(ngram_proximity_theme_list))

# COMMAND ----------

exclusion_list = list(set((free_theme_list+ngram_theme_list+ngram_proximity_theme_list)))
petfood_direct_mapping_result_v1 = petfood_direct_mapping_result.filter(~F.col('Theme').isin(exclusion_list))
petfood_direct_mapping_result_v1 = petfood_direct_mapping_result_v1.withColumn("FinalMappedStrings", F.col("Matched_Strings"))

# COMMAND ----------

# DBTITLE 1,All petfood logics combined
all_petfood_tagging_combined = petfood_direct_mapping_result_v1.unionByName(petfood_free_theme_result).unionByName(petfood_ngram_result).unionByName(petfood_ngram_proximity_result)

# COMMAND ----------

exclusion_text_pettheme_list = ['Bone Health','Liver Health','Novel Protein','Potato Free','Organic','Lifestage (ALL)','Senior Pets','Skin and Coat Health','Whole Food Usage','Antibiotic Free','Beef Free','Fermented Foods','Lamb Free','Customized DTC','Steroid Free','Insect Protein']
df_with_exclusion_text_list = []
for theme in exclusion_text_pettheme_list:
      df_theme = exclusion_text(all_petfood_tagging_combined,theme,'ReviewSents')
      df_with_exclusion_text_list.append(df_theme) 
df_final_with_exclusion_text = reduce(DataFrame.unionAll, df_with_exclusion_text_list)

# COMMAND ----------

multiple_exclusion_text_petfood_list = ['Calming','Alternative Protein','Food Traceability']

df_calming = all_petfood_tagging_combined[all_petfood_tagging_combined['Theme']=='Calming']
df_calming = text_removal_calming(df_calming)

df_alternative_protein = all_petfood_tagging_combined[all_petfood_tagging_combined['Theme']=='Alternative Protein']
df_alternative_protein = text_removal_alternative_protein(df_alternative_protein)

df_food_trace = all_petfood_tagging_combined[all_petfood_tagging_combined['Theme']=='Food Traceability']
df_food_trace = text_removal_food_trace(df_food_trace)

df_final_with_multiple_text = df_calming.unionByName(df_alternative_protein).unionByName(df_food_trace)

# COMMAND ----------

all_petfood_tagging_combined_final = all_petfood_tagging_combined[~all_petfood_tagging_combined['Theme'].isin(exclusion_text_pettheme_list+multiple_exclusion_text_petfood_list)]
all_petfood_tagging_combined_final = all_petfood_tagging_combined_final.unionByName(df_final_with_exclusion_text).unionByName(df_final_with_multiple_text)

#senior pets final text removal
df_senior_pet = all_petfood_tagging_combined_final[all_petfood_tagging_combined_final['Theme']=='Senior Pets']
df_senior_pet = text_removal_senior_pets(df_senior_pet)
all_petfood_tagging_combined_final = all_petfood_tagging_combined_final[~all_petfood_tagging_combined_final['Theme'].isin(['Senior Pets'])]
all_petfood_tagging_combined_final = all_petfood_tagging_combined_final.unionByName(df_senior_pet)
print(len(all_petfood_tagging_combined_final.select('Theme').distinct().collect()))

# COMMAND ----------

os.makedirs(final_tagging_result,exist_ok=True)

# COMMAND ----------

# DBTITLE 1,Saving petfood tagging before pos
all_petfood_tagging_combined_final.repartition(5).write.mode('overwrite').format("com.databricks.spark.csv").option("header", "true").save(final_tagging_result+'/petfood_taggings_final_before_pos_incr')

# COMMAND ----------

# DBTITLE 1,Reading the direct mapped result for litter
litter_direct_mapping_result = spark.read.format("csv").option("delimiter",",").option("multiline",True).option("header",True).load(direct_matching_result+'/complete_litter_taggings_incr')

# COMMAND ----------

# DBTITLE 1,Reading the prefix/suffix logic result for litter
litter_free_theme_result = spark.read.format("csv").option("delimiter",",").option("multiline",True).option("header",True).load(prefix_suffix_result+'/litter_taggings_free_theme_incr')

# COMMAND ----------

# DBTITLE 1,Reading the ngram logic result for litter
litter_ngram_result = spark.read.format("csv").option("delimiter",",").option("multiline",True).option("header",True).load(ngram_result+"/litter_taggings_ngram_theme_incr")

# COMMAND ----------

# DBTITLE 1,Reading the ngram logic with defined proximity result for litter
litter_ngram_proximity_result = spark.read.format("csv").option("delimiter",",").option("multiline",True).option("header",True).load(ngram_result+"/litter_taggings_ngram_proximity_incr")

# COMMAND ----------

free_theme_list = litter_free_theme_result.select('Theme').distinct().collect()
free_theme_list = [row.Theme for row in free_theme_list]
print('length of the free theme list',len(free_theme_list))

ngram_theme_list = ngram_theme_litter
print('length of the ngram theme list',len(ngram_theme_list))

ngram_proximity_theme_list = []
for key in litter_ngram_dict.keys():
  ngram_proximity_theme_list.append(key)
print('length of the ngram proximity theme list',len(ngram_proximity_theme_list))

# COMMAND ----------

exclusion_list = list(set((free_theme_list+ngram_theme_list+ngram_proximity_theme_list)))
litter_direct_mapping_result_v1 = litter_direct_mapping_result.filter(~F.col('Theme').isin(exclusion_list))
litter_direct_mapping_result_v1 = litter_direct_mapping_result_v1.withColumn("FinalMappedStrings", F.col("Matched_Strings"))

# COMMAND ----------

# DBTITLE 1,All litter tagging combined
all_litter_tagging_combined = litter_direct_mapping_result_v1.unionByName(litter_free_theme_result).unionByName(litter_ngram_result).unionByName(litter_ngram_proximity_result)

# COMMAND ----------

exclusion_text_littertheme_list = ['Sustainable Litter','Wood Litter','Walnut Litter','Clay Free Litter','Grain Free Litter','Biodegradable Litter','Vet Recommended Litter']
df_with_exclusion_text_list = []
for theme in exclusion_text_littertheme_list:
  if theme not in ['Walnut Litter']:
      df_theme = exclusion_text(all_litter_tagging_combined,theme,'ReviewSents')
      df_with_exclusion_text_list.append(df_theme)
  else:
    df_theme = exclusion_text(all_litter_tagging_combined,theme,'Raw_review')
    df_with_exclusion_text_list.append(df_theme)
df_final_with_exclusion_text = reduce(DataFrame.unionAll, df_with_exclusion_text_list)

# COMMAND ----------

all_litter_tagging_combined_final = all_litter_tagging_combined[~all_litter_tagging_combined['Theme'].isin(exclusion_text_littertheme_list)]
all_litter_tagging_combined_final = all_litter_tagging_combined_final.unionByName(df_final_with_exclusion_text)

# COMMAND ----------

#extra text exclusion for wood_litter theme
df_wood = all_litter_tagging_combined_final[all_litter_tagging_combined_final['Theme']=='Wood Litter']
df_wood = text_removal_wood_litter(df_wood)
all_litter_tagging_combined_final = all_litter_tagging_combined_final[~all_litter_tagging_combined_final['Theme'].isin(['Wood Litter'])]
all_litter_tagging_combined_final = all_litter_tagging_combined_final.unionByName(df_wood)
print(len(all_litter_tagging_combined_final.select('Theme').distinct().collect()))

# COMMAND ----------

# DBTITLE 1,Saving all litter tagging combined
all_litter_tagging_combined_final.repartition(5).write.mode('overwrite').format("com.databricks.spark.csv").option("header", "true").save(final_tagging_result+'/litter_taggings_final_before_pos_incr')

# COMMAND ----------

# DBTITLE 1,Pos tagging for specific pet themes
pos_udf = F.udf(lambda arr: posValidation(arr), StringType())
all_petfood_tagging_combined_final = all_petfood_tagging_combined_final.withColumn('POSValidation',pos_udf(F.array("Theme", "Raw_review")))
removedTaggingsPOS = all_petfood_tagging_combined_final.filter(F.col("POSValidation") == "FP")
all_petfood_tagging_combined_final = all_petfood_tagging_combined_final.filter(F.col("POSValidation") != "FP")
all_petfood_tagging_combined_final = all_petfood_tagging_combined_final.drop("POSValidation")

# COMMAND ----------

# DBTITLE 1,Pos tagging for feedback petfood theme
free_themes = ['Ancient Grain','Sprouted (Grain)','MIND Diet']
free_themes_tagged = all_petfood_tagging_combined_final[all_petfood_tagging_combined_final['Theme'].isin(free_themes)]
free_themes_tagged= free_themes_tagged.select("*").toPandas()
if free_themes_tagged.shape[0]>0:
  free_themes_tagged['Taggings_ordered'] = free_themes_tagged.apply(tagggins_rearrange, axis=1) 
else:
  free_themes_tagged['Taggings_ordered'] = None
  
free_themes_tagged.Theme.unique()

# COMMAND ----------

nltk.download('punkt')
nltk.download('averaged_perceptron_tagger')

# COMMAND ----------

## Pos Tagging
from nltk import pos_tag
from nltk import word_tokenize
import pandas as pd
free_themes_patterns = []
word_pos_list = []
pos_patterns = []
words_pattern = []
for each_claim in range(free_themes_tagged.shape[0]):
    pos_taggings = pos_tag(word_tokenize(free_themes_tagged['ReviewSents'].iloc[each_claim]))
    free_themes_patterns.append(pos_taggings)
    add_list = []
    word_list = free_themes_tagged['Taggings_ordered'].iloc[each_claim].split(",")
    word_list = [word.strip() for word in word_list]
    append_blind = False
    words_temp = []
    matched_counter = 0
    pattern_temp = []
    for tagging in pos_taggings:
        if "-".join(word_list)==tagging[0].strip() or "-".join(word_list[::-1])==tagging[0].strip():
            add_list.append(tagging)
            pattern_temp.append(tagging[1])
            words_temp.append(tagging[0])
        if tagging[0].strip() in word_list:
            matched_counter+=1
           
            add_list.append(tagging)
            pattern_temp.append(tagging[1])
            words_temp.append(tagging[0])
           
            if append_blind and matched_counter>=len(word_list):
                append_blind=False
            else:
                append_blind=True
            continue
        if append_blind:
            
            add_list.append(tagging)
            pattern_temp.append(tagging[1])
            words_temp.append(tagging[0]) 
    word_pos_list.append(add_list)
    pos_patterns.append(pattern_temp)
    words_pattern.append(words_temp)
free_themes_tagged['pos_taggings'] = pd.Series(free_themes_patterns)
free_themes_tagged['word_pos_list'] = pd.Series(word_pos_list)
free_themes_tagged['word_start_end'] = pd.Series(words_pattern)
free_themes_tagged['pos_start_end'] = pd.Series(pos_patterns)

# COMMAND ----------

if free_themes_tagged.shape[0]>0:
  free_themes_tagged['Pattern_first'] = free_themes_tagged.apply(extract_words_pos, axis=1) 
  free_themes_tagged['Pattern_second'] = free_themes_tagged.apply(extract_words_pos, args=[True], axis=1)
else:
  free_themes_tagged['Pattern_first'] = None
  free_themes_tagged['Pattern_second'] = None

# COMMAND ----------

# DBTITLE 1,Ancient Grain theme
df_ancient_grain = free_themes_tagged[free_themes_tagged['Theme']=='Ancient Grain']
free_themes_tagged_barley = df_ancient_grain[df_ancient_grain['Matched_Strings']=='barley']
def find_pattern_ancient_grain(text):
  words = text.split(' ')
  if ('be' in words) and ('barley' in words) and not (text.find('barley have')!= -1) :
    return 1
  if text.find('have barley')!= -1:
    return 1
  else:
    return 0
free_themes_tagged_barley['flag']= free_themes_tagged_barley.ReviewSents.apply(lambda x :find_pattern_ancient_grain(x))
free_themes_tagged_barley_filter = free_themes_tagged_barley[free_themes_tagged_barley['flag']==0]
free_themes_tagged_barley_filter = free_themes_tagged_barley_filter[~free_themes_tagged_barley_filter['Pattern_second'].isin(['Verb_Verb','Adverb_Adverb'])]
free_themes_tagged_barley_withexlcusion = free_themes_tagged_barley[free_themes_tagged_barley['flag']==1]
free_themes_tagged_barley_final = pd.concat([free_themes_tagged_barley_withexlcusion,free_themes_tagged_barley_filter],axis=0)

df_ancient_grain_v1 = df_ancient_grain[~df_ancient_grain['Matched_Strings'].isin(['barley'])]
df_ancient_grain_final = pd.concat([df_ancient_grain_v1,free_themes_tagged_barley_final],axis=0)

# COMMAND ----------

# DBTITLE 1,Sprouted (Grain) Theme
df_sprouted_grain = free_themes_tagged[free_themes_tagged['Theme']=='Sprouted (Grain)']
df_sprouted_grain_final = df_sprouted_grain[~df_sprouted_grain['Pattern_second'].isin(['Adj_Adj', 'Noun_Noun', 'Adverb_Adverb', 'Verb_Verb'])]

# COMMAND ----------

# DBTITLE 1,MIND Diet
def find_pos_pattern(tagging):
  tagging_convert = []
  for pos_pattern in tagging:
    tagging_convert.append(str(pos_pattern))
  return max([1 if pos_pattern == "('mind', 'VB')" else 0 for pos_pattern in tagging_convert])

df_mind = free_themes_tagged[free_themes_tagged['Theme']=='MIND Diet']
df_mind['mind_pos']= df_mind.pos_taggings.apply(lambda x :find_pos_pattern(x))
df_mind_final = df_mind[~df_mind['mind_pos']==1]
df_mind_final = df_mind_final.drop(['mind_pos'],axis=1)

# COMMAND ----------

free_themes_tagged_final = pd.concat([df_ancient_grain_final,df_sprouted_grain_final,df_mind_final],axis=0,ignore_index=True)
free_themes_tagged_final = free_themes_tagged_final.drop(['Taggings_ordered','word_pos_list','word_start_end','pos_start_end','Pattern_first','Pattern_second','flag','pos_taggings'],axis=1)
if free_themes_tagged_final.shape[0]>0:
  free_themes_tagged_final = spark.createDataFrame(free_themes_tagged_final)
  all_petfood_tagging_combined_final= all_petfood_tagging_combined_final[~all_petfood_tagging_combined_final['Theme'].isin(['Ancient Grain','Sprouted (Grain)','MIND Diet'])]
  all_petfood_tagging_combined_final= all_petfood_tagging_combined_final.unionByName(free_themes_tagged_final)
else:
  all_petfood_tagging_combined_final = all_petfood_tagging_combined_final

# COMMAND ----------

# DBTITLE 1,Saving the petfood tagging after pos
all_petfood_tagging_combined_final.repartition(5).write.mode('overwrite').format("com.databricks.spark.csv").option("header", "true").save(final_tagging_result+'/petfood_taggings_final_after_pos_incr')

# COMMAND ----------

# DBTITLE 1,Reading the direct mapped result for all category
allcategory_direct_matching_result = spark.read.format("csv").option("delimiter",",").option("multiline",True).option("header",True).load(direct_matching_result+'/complete_allcategory_taggings_incr')

# COMMAND ----------

# DBTITLE 1,Reading the ngram logic with defined proximity result for all category
allcategory_ngram_proximity_result = spark.read.format("csv").option("delimiter",",").option("multiline",True).option("header",True).load(ngram_result+"/all_category_taggings_ngram_proximity_incr")

# COMMAND ----------

ngram_proximity_theme_list = []
for key in all_ngram_dict.keys():
  ngram_proximity_theme_list.append(key)
for key in all_category_multiple_ngram_dict.keys():
  theme_dict = all_category_multiple_ngram_dict[key]
  for key in theme_dict.keys():
    ngram_proximity_theme_list.append(key)
ngram_proximity_theme_list = list(set(ngram_proximity_theme_list)) 
print('length of the ngram proximity theme list',len(ngram_proximity_theme_list))

# COMMAND ----------

# DBTITLE 1,all category tagging combined
exclusion_list = list(set((ngram_proximity_theme_list)))
allcategory_direct_matching_result_v1 = allcategory_direct_matching_result.filter(~F.col('Theme').isin(exclusion_list))
allcategory_direct_matching_result_v1 = allcategory_direct_matching_result_v1.withColumn("FinalMappedStrings", F.col("Matched_Strings"))
allcategory_tagging_combined = allcategory_direct_matching_result_v1.unionByName(allcategory_ngram_proximity_result)
len(allcategory_tagging_combined.select('Theme').distinct().collect())

# COMMAND ----------

exclusion_text_allcategory_list = ['Infestation','Sourcing','Odor/Smell','Weight/Not filled properly']
df_with_exclusion_text_list_all = []
for theme in exclusion_text_allcategory_list:
      df_theme = exclusion_text(allcategory_tagging_combined,theme,'ReviewSents')
      df_with_exclusion_text_list_all.append(df_theme) 
df_final_with_exclusion_text_all = reduce(DataFrame.unionAll, df_with_exclusion_text_list_all)
allcategory_tagging_combined = allcategory_tagging_combined[~allcategory_tagging_combined['Theme'].isin(exclusion_text_allcategory_list)]
allcategory_tagging_combined_final = allcategory_tagging_combined.unionByName(df_final_with_exclusion_text_all)
print(len(allcategory_tagging_combined_final.select('Theme').distinct().collect()))

# COMMAND ----------

# DBTITLE 1,Saving the all category tagging result before pos
allcategory_tagging_combined_final.repartition(5).write.mode('overwrite').format("com.databricks.spark.csv").option("header", "true").save(final_tagging_result+'/allcategory_taggings_final_before_pos_incr')

# COMMAND ----------

# DBTITLE 1,POS tagging for all category themes
free_themes = ['Damaged Package/Product','Expired Product','Resizing of Package','Customer Service']
free_themes_tagged = allcategory_tagging_combined_final[allcategory_tagging_combined_final['Theme'].isin(free_themes)]
free_themes_tagged= free_themes_tagged.select("*").toPandas()
if free_themes_tagged.shape[0]>0:
  free_themes_tagged['Taggings_ordered'] = free_themes_tagged.apply(tagggins_rearrange, axis=1) 
else:
  free_themes_tagged['Taggings_ordered'] = None
free_themes_tagged.Theme.unique()

# COMMAND ----------

## Pos Tagging
from nltk import pos_tag
from nltk import word_tokenize
import pandas as pd
free_themes_patterns = []
word_pos_list = []
pos_patterns = []
words_pattern = []
for each_claim in range(free_themes_tagged.shape[0]):
    pos_taggings = pos_tag(word_tokenize(free_themes_tagged['ReviewSents'].iloc[each_claim]))
    free_themes_patterns.append(pos_taggings)
    add_list = []
    word_list = free_themes_tagged['Taggings_ordered'].iloc[each_claim].split(",")
    word_list = [word.strip() for word in word_list]
    append_blind = False
    words_temp = []
    matched_counter = 0
    pattern_temp = []
    for tagging in pos_taggings:
        if "-".join(word_list)==tagging[0].strip() or "-".join(word_list[::-1])==tagging[0].strip():
            add_list.append(tagging)
            pattern_temp.append(tagging[1])
            words_temp.append(tagging[0])
        if tagging[0].strip() in word_list:
            matched_counter+=1
           
            add_list.append(tagging)
            pattern_temp.append(tagging[1])
            words_temp.append(tagging[0])
           
            if append_blind and matched_counter>=len(word_list):
                append_blind=False
            else:
                append_blind=True
            continue
        if append_blind:
            
            add_list.append(tagging)
            pattern_temp.append(tagging[1])
            words_temp.append(tagging[0]) 
    word_pos_list.append(add_list)
    pos_patterns.append(pattern_temp)
    words_pattern.append(words_temp)
free_themes_tagged['pos_taggings'] = pd.Series(free_themes_patterns)
free_themes_tagged['word_pos_list'] = pd.Series(word_pos_list)
free_themes_tagged['word_start_end'] = pd.Series(words_pattern)
free_themes_tagged['pos_start_end'] = pd.Series(pos_patterns)

# COMMAND ----------

# DBTITLE 1,Damaged product/package
df_damaged_product = free_themes_tagged[free_themes_tagged['Theme']=='Damaged Package/Product']
def find_pattern(text):
  text= str(text)
  word_list = text.split(',')
  word_list = [x.strip(' ') for x in word_list]
  if 'rip' in word_list:
    return 1
  if 'ripped' in word_list:
    return 1
  if 'rips' in word_list:
    return 1
  else:
    return 0
  
def find_pattern_review(text):
  text= str(text)
  if text.find('rip into')!=-1:
    return 1
  if (text.find('cat')!=-1 and text.find('rip')!=-1) and not (text.find('cat food')!=-1 or text.find('cat litter')!=-1 or text.find('delivery')!=-1 or text.find('kitten food')!=-1  or text.find('kibble')!=-1  or text.find('rip bag')!=-1):
    return 1
  if (text.find('dog')!=-1 and text.find('rip')!=-1) and not (text.find('dog food')!=-1 or text.find('dog litter')!=-1 or text.find('delivery')!=-1 or text.find('puppy food')!=-1  or text.find('kibble')!=-1  or text.find('rip bag')!=-1):
    return 1
  else:
    return 0
  
if df_damaged_product.shape[0]>0:
  df_damaged_product['flag']= df_damaged_product.Matched_Strings.apply(lambda x :find_pattern(x))
  df_damaged_product_rip = df_damaged_product[df_damaged_product['flag']==1]
  df_damaged_product_not_rip = df_damaged_product[df_damaged_product['flag']==0]
  df_damaged_product_rip = df_damaged_product_rip.drop(['flag'],axis=1)
  df_damaged_product_not_rip = df_damaged_product_not_rip.drop(['flag'],axis=1)
  df_damaged_product_rip.reset_index(inplace=True)
  df_damaged_product_not_rip.reset_index(inplace=True)
  df_damaged_product_rip = df_damaged_product_rip.drop(['index'],axis=1)
  df_damaged_product_not_rip = df_damaged_product_not_rip.drop(['index'],axis=1)

  if df_damaged_product_rip.shape[0]>0:
    df_damaged_product_rip['Pattern_first'] = df_damaged_product_rip.apply(extract_words_pos, axis=1) 
    df_damaged_product_rip['Pattern_second'] = df_damaged_product_rip.apply(extract_words_pos, args=[True], axis=1)
    df_damaged_product_rip = df_damaged_product_rip[~df_damaged_product_rip['Pattern_second'].str.contains('Verb')]
    df_damaged_product_rip['flag']= df_damaged_product_rip.ReviewSents.apply(lambda x :find_pattern_review(x))
    df_damaged_product_rip = df_damaged_product_rip[df_damaged_product_rip['flag']==0]
    df_damaged_product_rip = df_damaged_product_rip.drop(['Taggings_ordered','word_pos_list','word_start_end','pos_start_end','Pattern_first','Pattern_second','pos_taggings','flag'],axis=1)
  else:
    df_damaged_product_rip = df_damaged_product_rip.drop(['Taggings_ordered','word_pos_list','word_start_end','pos_start_end','pos_taggings'],axis=1)

  df_damaged_product_not_rip = df_damaged_product_not_rip.drop(['Taggings_ordered','word_pos_list','word_start_end','pos_start_end','pos_taggings'],axis=1)
  df_damaged_product_final = pd.concat([df_damaged_product_not_rip,df_damaged_product_rip],axis=0,ignore_index=True)
else:
  df_damaged_product_final = df_damaged_product.drop(['Taggings_ordered','pos_taggings','word_pos_list','word_start_end','pos_start_end'],axis=1)

# COMMAND ----------

# DBTITLE 1,Expired Product
df_expired_product = free_themes_tagged[free_themes_tagged['Theme']=='Expired Product']
def find_pattern(text):
  text= str(text)
  word_list = text.split(',')
  word_list = [x.strip(' ') for x in word_list]
  if 'spoiled' in word_list:
    return 1
  else:
    return 0
def find_pattern_review(text):
  text= str(text)
  if text.find('spoiled catfood')!=-1 or text.find('spoiled food')!=-1 or text.find('spoiled can')!=-1 or text.find('spoiled product')!=-1 or text.find('spoiled cereal')!=-1 or text.find('spoiled meat')!=-1 or text.find('spoiled bag')!=-1 or text.find('spoiled seafood')!=-1 or text.find('tampered product')!=-1:
    return 1
  else:
    return 0
  
if df_expired_product.shape[0]>0:
  df_expired_product['flag']= df_expired_product.Matched_Strings.apply(lambda x :find_pattern(x))
  df_expired_product_spoil = df_expired_product[df_expired_product['flag']==1]
  df_expired_product_not_spoil = df_expired_product[df_expired_product['flag']==0]
  df_expired_product_spoil = df_expired_product_spoil.drop(['flag'],axis=1)
  df_expired_product_not_spoil = df_expired_product_not_spoil.drop(['flag'],axis=1)
  df_expired_product_spoil.reset_index(inplace=True)
  df_expired_product_not_spoil.reset_index(inplace=True)
  df_expired_product_spoil = df_expired_product_spoil.drop(['index'],axis=1)
  df_expired_product_not_spoil = df_expired_product_not_spoil.drop(['index'],axis=1)

  df_expired_product_spoil['flag']= df_expired_product_spoil.ReviewSents.apply(lambda x :find_pattern_review(x))
  df_expired_product_spoil_pos = df_expired_product_spoil[df_expired_product_spoil['flag']==0]
  df_expired_product_spoil_not_pos = df_expired_product_spoil[df_expired_product_spoil['flag']==1]

  if df_expired_product_spoil_pos.shape[0]>0:
    df_expired_product_spoil_pos['Pattern_first'] = df_expired_product_spoil_pos.apply(extract_words_pos, axis=1) 
    df_expired_product_spoil_pos['Pattern_second'] = df_expired_product_spoil_pos.apply(extract_words_pos, args=[True], axis=1)
    df_expired_product_spoil_pos = df_expired_product_spoil_pos[~df_expired_product_spoil_pos['Pattern_second'].str.contains('Verb')]
    df_expired_product_spoil_pos = df_expired_product_spoil_pos[~df_expired_product_spoil_pos['Pattern_second'].str.contains('Adj')]
    df_expired_product_spoil = pd.concat([df_expired_product_spoil_pos,df_expired_product_spoil_not_pos],axis=0,ignore_index=True)

    df_expired_product_spoil = df_expired_product_spoil.drop(['Taggings_ordered','word_pos_list','word_start_end','pos_start_end','Pattern_first','Pattern_second','pos_taggings','flag'],axis=1)
  else:
    df_expired_product_spoil = df_expired_product_spoil.drop(['Taggings_ordered','word_pos_list','word_start_end','pos_start_end','pos_taggings','flag'],axis=1)

  df_expired_product_not_spoil = df_expired_product_not_spoil.drop(['Taggings_ordered','word_pos_list','word_start_end','pos_start_end','pos_taggings'],axis=1)
  df_expired_product_final = pd.concat([df_expired_product_not_spoil,df_expired_product_spoil],axis=0,ignore_index=True)
else:
  df_expired_product_final = df_expired_product.drop(['Taggings_ordered','pos_taggings','word_pos_list','word_start_end','pos_start_end'],axis=1)

# COMMAND ----------

# DBTITLE 1,Resizing of Package
df_resize_package = free_themes_tagged[free_themes_tagged['Theme']=='Resizing of Package']
def find_pattern(text):
  text= str(text)
  word_list = text.split(',')
  word_list = [x.strip(' ') for x in word_list]
  if 'can' in word_list:
    return 1
  else:
    return 0
if df_resize_package.shape[0]>0:
  df_resize_package['flag']= df_resize_package.Matched_Strings.apply(lambda x :find_pattern(x))
  df_resize_package_can = df_resize_package[df_resize_package['flag']==1]
  df_resize_package_not_can = df_resize_package[df_resize_package['flag']==0]
  df_resize_package_can = df_resize_package_can.drop(['flag'],axis=1)
  df_resize_package_not_can = df_resize_package_not_can.drop(['flag'],axis=1)
  df_resize_package_can.reset_index(inplace=True)
  df_resize_package_not_can.reset_index(inplace=True)
  df_resize_package_can = df_resize_package_can.drop(['index'],axis=1)
  df_resize_package_not_can = df_resize_package_not_can.drop(['index'],axis=1)
  if df_resize_package_can.shape[0]>0:
    df_resize_package_can['Pattern_first'] = df_resize_package_can.apply(extract_words_pos, axis=1) 
    df_resize_package_can['Pattern_second'] = df_resize_package_can.apply(extract_words_pos, args=[True], axis=1)
    list_pos=['Model_Number_Noun_Number_Noun','Verb_Number_Noun_Number_Model','Model_Number_Verb_Adj','Verb_Number_Noun_Model','Verb_Number_Model_Number_Noun','Verb_Number_Noun_Number_Model_Number_Noun','Model_Number_Adj','Model_Number_Verb_Number_Noun','Noun_Number_Model_Verb','Model_Number_Noun','Model_Verb_Noun_Number_Noun','Noun_Number_Noun_Number_Verb_Number_Model']
    df_resize_package_can = df_resize_package_can[~df_resize_package_can['Pattern_second'].isin(list_pos)]
    df_resize_package_can = df_resize_package_can.drop(['Taggings_ordered','word_pos_list','word_start_end','pos_start_end','pos_taggings','Pattern_first','Pattern_second'],axis=1)
  else:
    df_resize_package_can = df_resize_package_can.drop(['Taggings_ordered','word_pos_list','word_start_end','pos_start_end','pos_taggings'],axis=1)
  df_resize_package_not_can = df_resize_package_not_can.drop(['Taggings_ordered','word_pos_list','word_start_end','pos_start_end','pos_taggings'],axis=1)
  df_resizing_of_package_final = pd.concat([df_resize_package_not_can,df_resize_package_can],axis=0,ignore_index=True)
else:
  df_resizing_of_package_final = df_resize_package.drop(['Taggings_ordered','pos_taggings','word_pos_list','word_start_end','pos_start_end'],axis=1)

# COMMAND ----------

# DBTITLE 1,Customer Service
df_customer_service = free_themes_tagged[free_themes_tagged['Theme']=='Customer Service']
def find_pattern(text):
  text= str(text)
  word_list = text.split(',')
  word_list = [x.strip(' ') for x in word_list]
  if 'call' in word_list and 'purina' in word_list and not ('rep' in word_list):
    return 1
  else:
    return 0
def find_pattern_review(text):
  text= str(text)
  if text.find('fancy feast')!=-1 or text.find('iam orange')!=-1 or text.find('blue buffalo')!=-1:
    return 1
  else:
    return 0
if df_customer_service.shape[0]>0:
  df_customer_service['flag']= df_customer_service.Matched_Strings.apply(lambda x :find_pattern(x))
  df_customer_service_call = df_customer_service[df_customer_service['flag']==1]
  df_customer_service_not_call = df_customer_service[df_customer_service['flag']==0]
  df_customer_service_call = df_customer_service_call.drop(['flag'],axis=1)
  df_customer_service_not_call = df_customer_service_not_call.drop(['flag'],axis=1)
  df_customer_service_call.reset_index(inplace=True)
  df_customer_service_not_call.reset_index(inplace=True)
  df_customer_service_call = df_customer_service_call.drop(['index'],axis=1)
  df_customer_service_not_call = df_customer_service_not_call.drop(['index'],axis=1)

  if df_customer_service_call.shape[0]>0:

    df_customer_service_call['Pattern_first'] = df_customer_service_call.apply(extract_words_pos, axis=1) 
    df_customer_service_call['Pattern_second'] = df_customer_service_call.apply(extract_words_pos, args=[True], axis=1)
    df_customer_service_call = df_customer_service_call[(df_customer_service_call['Pattern_second'].str.contains('Verb_Noun')) | (df_customer_service_call['Pattern_second'].str.contains('Verb_Verb')) | (df_customer_service_call['Pattern_second'].str.contains('Verb_Adverb')) | (df_customer_service_call['Pattern_second'].str.contains('Verb_Preposition')) | (df_customer_service_call['Pattern_second'].str.contains('Verb_Number_Noun'))| (df_customer_service_call['Pattern_second'].str.contains('Verb_List')) | (df_customer_service_call['Pattern_second'].str.contains('Adj_Noun')) ]


    df_customer_service_call['flag']= df_customer_service_call.ReviewSents.apply(lambda x :find_pattern_review(x))
    df_customer_service_call = df_customer_service_call[df_customer_service_call['flag']==0]
    df_customer_service_call = df_customer_service_call.drop(['Taggings_ordered','pos_taggings','word_pos_list','word_start_end','pos_start_end','Pattern_first','Pattern_second','flag'],axis=1)
  else:
    df_customer_service_call.drop(['Taggings_ordered','pos_taggings','word_pos_list','word_start_end','pos_start_end'],axis=1)
  df_customer_service_not_call = df_customer_service_not_call.drop(['Taggings_ordered','pos_taggings','word_pos_list','word_start_end','pos_start_end'],axis=1)
  df_customer_service_final = pd.concat([df_customer_service_not_call,df_customer_service_call],axis=0)
else:
  df_customer_service_final = df_customer_service.drop(['Taggings_ordered','pos_taggings','word_pos_list','word_start_end','pos_start_end'],axis=1)

# COMMAND ----------

allcategory_free_themes = pd.concat([df_resizing_of_package_final,df_expired_product_final,df_damaged_product_final,df_customer_service_final],axis=0,ignore_index=True)
if allcategory_free_themes.shape[0]>0:
  allcategory_free_themes = spark.createDataFrame(allcategory_free_themes)
  allcategory_tagging_combined_final= allcategory_tagging_combined_final[~allcategory_tagging_combined_final['Theme'].isin(['Resizing of Package','Expired Product','Damaged Package/Product','Customer Service'])]
  allcategory_tagging_combined_final= allcategory_tagging_combined_final.unionByName(allcategory_free_themes)
else:
  allcategory_tagging_combined_final = allcategory_tagging_combined_final
len(allcategory_tagging_combined_final.select('Theme').distinct().collect())

# COMMAND ----------

# DBTITLE 1,Saving the all category tagging result after pos
allcategory_tagging_combined_final.repartition(5).write.mode('overwrite').format("com.databricks.spark.csv").option("header", "true").save(final_tagging_result+'/allcategory_taggings_final_after_pos_incr')

# COMMAND ----------

# MAGIC %r
# MAGIC update_status_of_notebook(sc,notebook_current,notebook_status="completed")

# COMMAND ----------


