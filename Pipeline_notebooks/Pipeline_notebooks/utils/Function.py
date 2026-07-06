# Databricks notebook source
# MAGIC %run ./Constants

# COMMAND ----------

import os
import re
import ast
import glob
import logging
import spacy
import numpy as np
from inflect import engine
from num2words import num2words
from spacy.lang.en import English
from difflib import get_close_matches
from spacy.lang.en.stop_words import STOP_WORDS
from spacy.lang.en.lemmatizer import Lemmatizer

import databricks.koalas as ks
from typing import Iterable
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import *
import pyspark.sql.functions as F
from pyspark.sql import types as t

inflect = engine()

# COMMAND ----------

def read_files(file_client):
  with io.BytesIO() as f:
    downloader = file_client.download_file()
    b=downloader.readall()
    bytes_test = b.decode('utf8').replace("'", '"')
    Result = yaml.safe_load(bytes_test)
    return Result


# COMMAND ----------

# Create a custom logger with custom name
def create_logger(name: str, log_file: str, console=False, level=logging.INFO):
    """
    Function to create a custom logger with custom name

    Parameters:
    ------------
    name: str
        Name of the logger
    log_file: str
        Path of the log file
    console: bool
        If True, Print log to console
    level: logging.INFO
        Logging level
    """

    # Create a custom logger
    logger = logging.getLogger(name)

    # Set the log level
    logger.setLevel(level)

    # Create a file handler
    fh = logging.FileHandler(log_file)

    # Create a formatter
    formatter = logging.Formatter(
        "%(asctime)s - %(name)s - %(levelname)s - %(message)s"
    )

    # Add formatter to handler
    fh.setFormatter(formatter)

    # Add handler to logger
    logger.addHandler(fh)

    # Create a stream handler
    if console:
        sh = logging.StreamHandler()
        sh.setFormatter(formatter)
        logger.addHandler(sh)

    return logger

# COMMAND ----------

def Adlsg2_authentication(account_name,kv_name,client_secret_key,client_id_key,directory_id_key):
    """
    Function to give the proper authentication to the ADLS location

    Parameters:
    ------------
    account_name: datalake name
    kv_name: keyvault name
    client_secret_key: encrypted key
    client_id_key: encrypted key
    directory_id_key: encrypted key
    """
    client_secret=dbutils.secrets.get(scope = kv_name, key = client_secret_key)
    client_id=dbutils.secrets.get(scope = kv_name, key = client_id_key)
    directory_id=dbutils.secrets.get(scope = kv_name, key = directory_id_key)
    spark.conf.set("fs.azure.account.auth.type.{}.dfs.core.windows.net".format(account_name), "OAuth")
    spark.conf.set("fs.azure.account.oauth.provider.type.{}.dfs.core.windows.net".format(account_name), "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider")
    spark.conf.set("fs.azure.account.oauth2.client.id.{}.dfs.core.windows.net".format(account_name), client_id)
    spark.conf.set("fs.azure.account.oauth2.client.secret.{}.dfs.core.windows.net".format(account_name), client_secret)
    spark.conf.set("fs.azure.account.oauth2.client.endpoint.{}.dfs.core.windows.net".format(account_name), "https://login.microsoftonline.com/{}/oauth2/token".format(directory_id))

# COMMAND ----------

def data_reading(data_source_dir,fetched_data_location,product_location,product_groups_location,product_links_location, product_reviews_location):
    """
    Function to get 4sight data from the fetched data location

    Parameters:
    ------------
    data_source_dir: ADLS location of 4sight data
    fetched_data_location: ADLS location of saving the data after fetching
    product_location: 4sight product data location in ADLS
    product_groups_location: 4sight product groups location in ADLS
    product_links_location: 4sight product links location in ADLS
    product_reviews_location: 4sight product review location in ADLS

    Returns:
    ------------
    A list containing the product_groups, product_links, product_reviews and product data
    """
  
    product_groups = spark.read.format("delta").load(data_source_dir+"product_groups/")
    product_links = spark.read.format("delta").load(data_source_dir+"product_links/")
    product_reviews = spark.read.format("delta").load(data_source_dir+"product_reviews/")
    products = spark.read.format("delta").load(data_source_dir+"products/")
    os.makedirs(fetched_data_location,exist_ok=True)
    product_groups.write.mode('overwrite').parquet(fetched_data_location+'/'+product_groups_location)
    product_links.write.mode('overwrite').parquet(fetched_data_location+'/'+product_links_location)
    product_reviews.write.mode('overwrite').parquet(fetched_data_location+'/'+product_reviews_location)
    products.write.mode('overwrite').parquet(fetched_data_location+'/'+product_location)
    return [product_groups,product_links,product_reviews,products]
  
  

# COMMAND ----------

def get_upc(text):
  text = str(text)
  text = text.split(',')[0]
  return text
def flag_1st_3rdparty(text):
  text = str(text)
  text = text.split(',')[-1]
  text = text.lower()
  text = text.replace(' ', '')
  if text == '3p':
    return '3rd_party'
  else:
    return '1st_party'

# COMMAND ----------

def data_issue_handler(x,column):
  """
    Function for cleaning and preprocessing the data

    Parameters:
    ------------
    x: dataframe
    column: The specific column of the dataframe on which preprocessing has to be done

    Returns:
    ------------
    The modified dataframe with preprocessed column
  """
  
  text = x[column]
  text = str(text)

  #removing the brackets
  text = re.sub(r"[\([{})\]]", "", text)
  
  #removing non-utf8 characters
  text = "".join(i for i in text if ord(i)<128)
  
  #converting number into words
  sent_words = text.split()
  for i, word in enumerate(sent_words):
      if word.isdigit():
        sent_words[i] = num2words(int(word))
  processedtext = " ".join(sent_words)
  
  #lemmatization
  doc = load_model(processedtext)
  processedtext = " ".join([token.lemma_ for token in doc])
  
  return (x.upc,x.id,x.link_id,x.product_id,x.reviewContent,x.reviewTitle,x.reviewRating,x.c_category,x.c_segment,processedtext)

def preprocessing_function(review_df_filter,column):
  """
    Function for cleaning and preprocessing the data of specific column of the review dataset

    Parameters:
    ------------
    review_df_filter: the review dataframe
    column: The specific column of the dataframe on which preprocessing has to be done

    Returns:
    ------------
    The modified dataframe with preprocessed column
  """
  #copy of the raw values
  review_df_filter = review_df_filter.withColumn("Raw"+column, F.col(column))
  
  #lowering the column
  review_df_filter = review_df_filter.withColumn(column, F.lower(F.col(column)))
  
  #removing double inverted commas within text
  review_df_filter = review_df_filter.withColumn(column, F.regexp_replace(column, '"', ''))
  
  #repartitoning the dataframe
  review_df_filter_part = review_df_filter.repartition(100)
  
  #data issues handling
  processedtext = review_df_filter_part.rdd.map(lambda x: data_issue_handler(x,column))
  columns = columns_needed_processing+[column]
  review_df = processedtext.toDF(columns)
  return review_df 

# COMMAND ----------

def split_text_to_sentence(df, column):
    """
      Function for spliting the review into review sentences
      Parameters:
      ------------
      df: the review dataframe
      column: The specific column of the dataframe on which spliting text into sentences will be done

      Returns:
      ------------
      The modified dataframe with new column for split review to senteneces
    """
    df = df.withColumn("ReviewSents", F.split(F.col(column), r"\n|\.@|\?@|\!@|\@|\!!!@|\.|\n|\?|\!"))
    df = df.withColumn("ReviewSents", F.explode(F.col("ReviewSents")))
    df = df.withColumn("ReviewSents", F.trim(F.col("ReviewSents")))
    df = df.filter((F.col("ReviewSents").isNotNull()) & (F.col("ReviewSents") != ""))
    return df

# COMMAND ----------

def taxonomy_processing(taxonomy):
    """
      Function for preprocessing the taxonomy file
      Parameters:
      ------------
      taxonomy: The taxonomy column of taxonomy file on which preprocessing will be done

      Returns:
      ------------
      The preprocessed taxonomy column
    """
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

    # Convert
    condition = re.sub(" or ", "|", condition)
    condition = re.sub(" and not ", "&~", condition)
    condition = re.sub(" and ", "&", condition)

    condition = re.sub("â|â", "", condition)
    condition = condition.translate(
        str.maketrans("", "", """$"%\*,./:;<=>?@\\^`{}""")
    )
    condition = re.sub(" or ", "|", condition)

    return taxonomy_split, condition

# COMMAND ----------

# Rearrange the words in list as per the position in a sentence
def rearrange_words(words, sentence):
    """
    Rearrange the words in list as per the position in a sentence

    Parameters
    ----------
    words : list
        List of words
    sentence : string
        Sentence

    Returns
    -------
    list
        Rearranged list of words
    """
    # Initialize the list
    rearranged_words = []
    # For each word in the list
    for word in words:
        # Find the index of the word in the sentence
        index = sentence.find(word)
        # Append the word to the rearranged words list
        rearranged_words.append([word, index])
    # Sort the rearranged words list based on the index
    rearranged_words.sort(key=lambda x: x[1])
    # Rearrange the rearranged words list
    rearranged_words = [x[0] for x in rearranged_words]
    # Return the rearranged words list
    return rearranged_words
  
def direct_match(claim_row): # -> np.character
  claim = claim_row[0] #claim_sents
  tax_words_list = claim_row[1] #Keyword_list
  taxonomy = claim_row[2] #Preprocessed taxonomy
  tax_words_list = tax_words_list.split("; ")
  
  def findWholeWord(w):
    return re.compile(r'\b({0})\b'.format(w), flags=re.IGNORECASE).search
  
  # Retain the list of words present in sentences
  mapped_words = [word for word in tax_words_list if findWholeWord(word)(claim)]
  # Rearrange the mapped words as per the claim
  mapped_words = rearrange_words(mapped_words, claim)
  
  if not mapped_words:
    return None
  
  for word in tax_words_list:
    substitute_with = "1" if word in mapped_words else "0"
    taxonomy = re.sub(r'{}'.format(word.replace("+", "\+")), substitute_with, taxonomy)
  
  
  if eval(taxonomy) ==1:
    return ", ".join(mapped_words)
  else:
    return None

#direct_match_optimized
def direct_match_optimized(df,sents_col,taxwords_list_col,taxonomy_col,matched_string_col): 
  claim = df[sents_col] #claim_sents
  tax_words_list = df[taxwords_list_col] #Keyword_list
  taxonomy = df[taxonomy_col] #Preprocessed taxonomy
  tax_words_list = tax_words_list.split("; ")
  matched_string = df[matched_string_col]
  
  def findWholeWord(w):
    return re.compile(r'\b({0})\b'.format(w), flags=re.IGNORECASE).search
  
  
  # Retain the list of words present in sentences
  mapped_words = [word for word in tax_words_list if findWholeWord(word)(claim)]
  # Rearrange the mapped words as per the claim
  mapped_words = rearrange_words(mapped_words, claim)
  
  if not mapped_words:
    final_matched_string = matched_string
  
  for word in tax_words_list:
    substitute_with = "1" if word in mapped_words else "0"
    taxonomy = re.sub(r'{}'.format(word.replace("+", "\+")), substitute_with, taxonomy)
  
  
  if eval(taxonomy) ==1:
     final_matched_string = ", ".join(mapped_words)
  else:
    final_matched_string = matched_string
  return (df.row_id,df.ReviewSents,df.Theme,df.Keywords_list,df.Processed_taxonomy,df.taxonomy_file,final_matched_string)
  

# COMMAND ----------

def findWholeWord(w):
    return re.compile(r'\b({0})\b'.format(w), flags=re.IGNORECASE).search
# Get all the substrings of a given string netween the words where List1 contains prefix words and List2 contains suffix words
def prefix_Suffix_val(prefix_words, suffix_words, claim, tax_words_list, suffix=False):
 
    """
    Function to get all the substrings of a given string between the words where List1 contains prefix words and List2 contains suffix words

    Parameters:
    ------------
    prefix_words: list[str]
        List of prefix words
    suffix_words: list[str]
        List of suffix words
    claim: str
        claim that need to be checked for substrings
    suffix: bool
        If True, Apply suffix threshold

    Returns:
    ------------
    substrings: list[str]
        List of substrings
    """

    # Get all the substrings of a given string between the words where List1 contains prefix words and List2 contains suffix words
    try:
      substrings = [
          re.findall(f'({pre}((?!{pre}).)*?{suf})', claim, re.S)
          for pre in prefix_words
          for suf in suffix_words
          if re.findall(f'({pre}((?!{pre}).)*?{suf})', claim, re.S)
      ]
    except Exception as e:
      return None
    
    substrings = [sublist[0] for sublist in substrings]
    substrings = [item for sublist in substrings for item in sublist]
    
    regex = re.compile('[^a-zA-Z0-9]')
    substrings = [ regex.sub(' ', x) for x in substrings]
    
    if not substrings:
      return None
    
    # If suffix is True, apply suffix threshold
    if suffix:
        threshold = 1
    else:
        # If length of claim is less than 10 words, apply suffix threshold = 3
        if len(claim.split()) < 10:
            threshold = 3
        else:
            threshold = 6

    # In the substrings split by \n and created combined list
    substrings = [
        x.split("\n")
        for x in substrings
        if x.split("\n") != "" and x.split("\n") != " "
    ]
    substrings = [item for sublist in substrings for item in sublist]
    substrings = list(set(substrings))
    substrings = [x.strip() for x in substrings]

    # Check if words "antibotic" and ("hormone" or "hormones") both present in any one of the prefix or suffix words
    if ("antibotic" in prefix_words + suffix_words) and (
        ("hormone" in prefix_words + suffix_words)
        or ("hormones" in prefix_words + suffix_words)
    ):
        # keep the substrings which have both words "antibotic" and "hormone"
        substrings = [x for x in substrings if ("antibotic" in x) and ("hormone" in x)]

    # If substrings list is empty return None
    if len(substrings) == 0:
        return None
    else:
        for substring in substrings:
        
            mapped_words = [word for word in tax_words_list if findWholeWord(word)(substring)]
            
            if len(mapped_words)== len(tax_words_list):
                for word in prefix_words + suffix_words:
                        substring = re.sub(word, word.replace(" ", ""), substring)
                for pw in prefix_words:
                    for sw in suffix_words:
                        pw_m = re.sub(" ", "", pw)
                        sw_m = re.sub(" ", "", sw)
                        
                        splitSubstring = substring.split(" ")
                        splitSubstring = [x for x in splitSubstring if x != ""]
                        
                        vad1 = [ index
                        for (index, word) in enumerate(splitSubstring)
                        if pw_m in word]
                        vad2 = [ index
                        for (index, word) in enumerate(splitSubstring)
                        if sw_m in word]
                        
                        indexs = [v2 - v1 for v1 in vad1 for v2 in vad2 if v2 - v1 > 0]
                        if len(indexs) > 0:
                            if min(indexs) <= threshold:
                                return substring
                return None
        return None

# COMMAND ----------

def free_theme_additional_chk(claim_row):
  # FIXME: For theme like Antibotic and Hormonic Free
  claim = claim_row[0]
  tax_words_list = claim_row[1]
  taxonomy = claim_row[2]
  tax_words_list = tax_words_list.split(", ")
  
  Main_words = [tax_word for tax_word in tax_words_list if tax_word not in All_negative]
  Prefix_itx = [tax_word for tax_word in tax_words_list if tax_word in prefix]
  Suffix_itx = [tax_word for tax_word in tax_words_list if tax_word in suffix]
  Both_itx = [tax_word for tax_word in tax_words_list if tax_word in both_ps]
  
  tax_words_prefix_list = [ x for x in Main_words]
  tax_words_suffix_list = [x for x in Main_words ]
  for word in tax_words_list:
    if word in Prefix_itx:
        tax_words_prefix_list.append(word)
    elif word in Suffix_itx:
        tax_words_suffix_list.append(word)
  
  # FIXME: How to handle exception list items
  exception_list = [main_word + "free" for main_word in Main_words] + ["no" + main_word for main_word in Main_words]
  exception_list = [main_word for main_word in Main_words if main_word not in exception_list]
  
  if Main_words:
    if Prefix_itx:
      if prefix_Suffix_val(Prefix_itx, Main_words,claim,tax_words_prefix_list):
        return prefix_Suffix_val(Prefix_itx, Main_words,claim,tax_words_prefix_list)
    if Suffix_itx:
      if prefix_Suffix_val(Main_words, Suffix_itx,claim,tax_words_suffix_list,suffix = True):
        return prefix_Suffix_val(Main_words, Suffix_itx,claim,tax_words_suffix_list,suffix = True)
    if Both_itx:
      if prefix_Suffix_val(Both_itx, Main_words,claim,tax_words_list):
        return prefix_Suffix_val(Both_itx, Main_words,claim,tax_words_list)
      if prefix_Suffix_val(Main_words, Both_itx,claim,tax_words_list,suffix = True):
        return prefix_Suffix_val(Main_words, Both_itx,claim,tax_words_list,suffix = True)
  else:
    return None

# COMMAND ----------

# Get all the substrings of a given string netween the words where List1 contains prefix words and List2 contains suffix words
def prefix_Suffix_val_litter(prefix_words, suffix_words, claim, suffix=False):
 
    """
    Function to get all the substrings of a given string between the words where List1 contains prefix words and List2 contains suffix words

    Parameters:
    ------------
    prefix_words: list[str]
        List of prefix words
    suffix_words: list[str]
        List of suffix words
    claim: str
        claim that need to be checked for substrings
    suffix: bool
        If True, Apply suffix threshold

    Returns:
    ------------
    substrings: list[str]
        List of substrings
    """

    # Get all the substrings of a given string between the words where List1 contains prefix words and List2 contains suffix words
    try:
      substrings = [
          re.findall(f'({pre}((?!{pre}).)*?{suf})', claim, re.S)
          for pre in prefix_words
          for suf in suffix_words
          if re.findall(f'({pre}((?!{pre}).)*?{suf})', claim, re.S)
      ]
    except Exception as e:
      return None
    
    substrings = [sublist[0] for sublist in substrings]
    substrings = [item for sublist in substrings for item in sublist]
    
    regex = re.compile('[^a-zA-Z0-9]')
    substrings = [ regex.sub(' ', x) for x in substrings]
    
    if not substrings:
      return None
    
    # If suffix is True, apply suffix threshold
    if suffix:
        threshold = 1
    else:
        # If length of claim is less than 10 words, apply suffix threshold = 3
        if len(claim.split()) < 10:
            threshold = 3
        else:
            threshold = 6

    # In the substrings split by \n and created combined list
    substrings = [
        x.split("\n")
        for x in substrings
        if x.split("\n") != "" and x.split("\n") != " "
    ]
    substrings = [item for sublist in substrings for item in sublist]
    substrings = list(set(substrings))
    substrings = [x.strip() for x in substrings]

    # Check if words "antibotic" and ("hormone" or "hormones") both present in any one of the prefix or suffix words
    if ("antibotic" in prefix_words + suffix_words) and (
        ("hormone" in prefix_words + suffix_words)
        or ("hormones" in prefix_words + suffix_words)
    ):
        # keep the substrings which have both words "antibotic" and "hormone"
        substrings = [x for x in substrings if ("antibotic" in x) and ("hormone" in x)]

    # If substrings list is empty return None
    if len(substrings) == 0:
        return None
    else:
        for substring in substrings:
            actual_substring = substring

            # Remove the spaces b/w the words in substring if word is present in prefix or suffix list
            for word in prefix_words + suffix_words:
                substring = re.sub(word, word.replace(" ", ""), substring)

            for pw in prefix_words:
                for sw in suffix_words:
                    # remove the spaces b/w the words
                    pw_m = re.sub(" ", "", pw)
                    sw_m = re.sub(" ", "", sw)

                    splitSubstring = substring.split(" ")
                    splitSubstring = [x for x in splitSubstring if x != ""]

                    vad1 = [
                        index
                        for (index, word) in enumerate(splitSubstring)
                        if pw_m in word
                    ]
                    vad2 = [
                        index
                        for (index, word) in enumerate(splitSubstring)
                        if sw_m in word
                    ]

                    indexs = [v2 - v1 for v1 in vad1 for v2 in vad2 if v2 - v1 > 0]

                    if len(indexs) > 0:
                        if min(indexs) <= threshold:
                            return actual_substring
        return None
      
def free_theme_additional_chk_litter(claim_row):
  # FIXME: For theme like Antibotic and Hormonic Free
  claim = claim_row[0]
  tax_words_list = claim_row[1]
  taxonomy = claim_row[2]
  #tax_words_list = re.sub(' +', '', tax_words_list)
  tax_words_list = tax_words_list.split(", ")
  tax_words_list = [x for x in tax_words_list if x!='litter' ]
  
  Main_words = [tax_word for tax_word in tax_words_list if tax_word not in All_negative]
  Prefix_itx = [tax_word for tax_word in tax_words_list if tax_word in prefix]
  Suffix_itx = [tax_word for tax_word in tax_words_list if tax_word in suffix]
  Both_itx = [tax_word for tax_word in tax_words_list if tax_word in both_ps]
  
  # FIXME: How to handle exception list items
  exception_list = [main_word + "free" for main_word in Main_words] + ["no" + main_word for main_word in Main_words]
  exception_list = [main_word for main_word in Main_words if main_word not in exception_list]
  
  if Main_words:
    if Prefix_itx:
      if prefix_Suffix_val_litter(Prefix_itx, Main_words,claim):
        return prefix_Suffix_val_litter(Prefix_itx, Main_words,claim)
    if Suffix_itx:
      if prefix_Suffix_val_litter(Main_words, Suffix_itx,claim,suffix = True):
        return prefix_Suffix_val_litter(Main_words, Suffix_itx,claim,suffix = True)
    if Both_itx:
      if prefix_Suffix_val_litter(Both_itx, Main_words,claim):
        return prefix_Suffix_val_litter(Both_itx, Main_words,claim)
      if prefix_Suffix_val_litter(Main_words, Both_itx,claim,suffix = True):
        return prefix_Suffix_val_litter(Main_words, Both_itx,claim,suffix = True)
  else:
    return None

# COMMAND ----------

def find_pattern(row):
  theme_name = row[0]
  text = row[1]
  pattern_dict = text_exclusion_dict
  pattern_list = pattern_dict[theme_name]
  text = str(text)
  return max([1 if text.find(pattern)!=-1 else 0 for pattern in pattern_list])
    
def exclusion_text(df,theme_name,col_name):
  theme_data = df[df['Theme']== theme_name]
  dataUDF = F.udf(lambda arr: find_pattern(arr), StringType())
  theme_data = theme_data.withColumn('Flag',dataUDF(F.array("Theme",col_name)))
  theme_data = theme_data[theme_data['Flag']==0]
  theme_data = theme_data.drop(*['Flag'])
  return theme_data

# COMMAND ----------

#pos functions
# Function for formatted print
def printmd(string):
    display(Markdown(string))

# Function for searching a word in a string
def find_word(text,search):
    
    result = re.findall("\\b"+search+"\\b",text, flags=re.IGNORECASE)
    if len(result)>0:
        return True
    else:
        return False
    
def pos_direct_match(claim,theme,keywords):
    claim = claim.lower()
    claim = claim.strip()
    claims = claim.splitlines()
    sentences = []
    for claim in claims:
        sentences += claim.split(".")
   
    res = list(map(lambda x: any(map(lambda y:y in x.lower(), keywords)), sentences))
    sentences = [sentences[i] for i in range(0, len(res)) if res[i]]
    
    if theme in free_check_themes:
        for fr_wd in free_words:
            for sent in sentences:
                if re.compile(r'\b%s\b' %fr_wd,re.I).search(sent.lower()):
                    return "FP"
      
    if sentences:
        return "TP"
    else:
        return "FP"

# Function for extracting the noun phrases using spacy/textblob
def noun_chunks(claim, theme, keywords1, keywords2):
    claim = claim.replace("_x000D_|_x000d_","")
    doc = nlp(claim)
    noun_chunks = list(doc.noun_chunks)
    
    for np in noun_chunks:
        np = str(np)
        np = np.lower()
        if any(word in np for word in keywords1):
            if any(word in np for word in keywords2):
                if pos_direct_match(claim,theme,[str(np)]) == "TP":
                    return "TP"
        
    return "FP"

# https://stackoverflow.com/questions/33815401/nltk-how-do-i-traverse-a-noun-phrase-to-return-list-of-strings
def extract_np(psent):
    for subtree in psent.subtrees():
        if subtree.label() == 'RP':
            yield ' '.join(word for word, tag in subtree.leaves())

# Function for addtional check on the taggings marked as FP in Previous stage
def second_level_validation(claim, theme, keywords1, keywords2):
    
    # Grammer rules based on the theme
    bh_grammar = grammer_rules[theme]
    
    cp = nltk.RegexpParser(bh_grammar)
    
    # Preprocessing - removed new line characters in the string
    claim = claim.replace("_x000D_|_x000d_","")
    
    # Creating all combinations of the keywords & extract all substrings between those combinations
    pattern_strings = []
    for c in itertools.chain(itertools.product(keywords1,keywords2),itertools.product(keywords2,keywords1)):
        re_str = f"\\b{c[0]}\\b\s*[^\.\?\n]*?\s*\\b{c[1]}\\b"
        pat = re.compile(re_str)
        pattern_strings += pat.findall(claim.lower())
        
    pattern_strings = list(dict.fromkeys(pattern_strings))
    
    # Find the required string satisfying defined POS pattern substrings and validate the condition
    for pattern_string in pattern_strings:
        doc = nlp(pattern_string)
        claim_tokens = []
        for token in doc:
            claim_tokens.append((token.text, token.pos_))
        parsed_sent = cp.parse(claim_tokens)
        
        for np in extract_np(parsed_sent):
            np = np.lower()
            if any(word in np for word in keywords1):
                if any(word in np for word in keywords2):
                    if pos_direct_match(claim,theme,[str(np)]) == "TP":
                        return "TP"
        
    return "FP"

# COMMAND ----------

# Chicken Free
def prefix_suffix_word(claim_string, capture = "prefix", ref_word="chicken"):
    # print(claim_string)
    claim_string = claim_string.lower()
    # translator = str.maketrans(string.punctuation,' '*len(string.punctuation))
    # claim_string = claim_string.translate(translator)
    claim_string = re.sub(' +',' ',claim_string)
    list_of_words = re.split("\W+",claim_string)
    # print(list_of_words)
    exclude_prefix_list = ["real", "raised", "dried", "natural","whole"]
    exclude_sufix_list = ["or","by","soup","recipe","heads","proteins","protein","meal"]
    indices = [index for index, element in enumerate(list_of_words) if element == ref_word]
    actual_len = len(list_of_words)
    try:
        previous_i = [i-1 for i in indices if not i-1 < 0]
        previous_word = [list_of_words[i] for i in previous_i]
        # previous_word = list_of_words[list_of_words.index(ref_word) - 1]
    except IndexError:
        previous_word = "NA"
    try:
        next_i = [i+1 for i in indices if not i+1 > actual_len]
        next_word = [list_of_words[i] for i in next_i]
        # next_word = list_of_words[list_of_words.index(ref_word) + 1]
    except IndexError:
        next_word = "NA"
    try:
        next_next_i = [i+2 for i in indices if not i+2 > actual_len]
        next_next_word = [list_of_words[i] for i in next_next_i]
        # next_next_word = list_of_words[list_of_words.index(ref_word) + 2]
    except IndexError:
        next_next_word = "NA"
    
    if (any(word in exclude_prefix_list for word in previous_word) or any(word in exclude_sufix_list for word in next_word)) and not ("chicken" in next_next_word or "chicken" in next_word):
        return "FP"
    else:
        return "TP"

# COMMAND ----------

def posValidation(row):
    theme = row[0]
    claim = str(row[1]).replace("_x000D_|_x000d_", "").lower()

    if theme in themes_list:
        keywords1 = keywords_lists[theme][0]
        keywords2 = keywords_lists[theme][1]
        keywords3 = keywords_lists[theme][2]

        if keywords3:
            if noun_chunks(claim, theme, keywords1, keywords2) == "FP":
                if pos_direct_match(claim, theme, keywords3) == "FP":
                    return "FP"
                else:
                    if (
                        second_level_validation(claim, theme, keywords1, keywords2)
                        == "TP"
                    ):
                        if theme == "Plant Based Protein":
                            if (
                                ("hydrolyzed soy protein" in claim)
                                or ("plant-based, " in claim)
                                or (
                                    not difflib.get_close_matches(
                                        ref_sts, claim, 1, 0.6
                                    )
                                )
                                or (
                                    not difflib.get_close_matches(
                                        other_sts, claim, 1, 0.6
                                    )
                                )
                            ):
                                return "TP"
                        else:
                            return "FP"
                        return "TP"
                    else:
                        return "FP"
            else:
                if theme == "Plant Based Protein":
                    if (
                        ("hydrolyzed soy protein" in claim)
                        or ("plant-based, " in claim)
                        or (not difflib.get_close_matches(ref_sts, claim, 1, 0.6))
                        or (not difflib.get_close_matches(other_sts, claim, 1, 0.6))
                    ):
                        return "TP"
                    else:
                        return "FP"
                return "TP"
        else:
            # Run the function for spacy to validate the noun chuncks for theme
            if noun_chunks(claim, theme, keywords1, keywords2) == "FP":
                if second_level_validation(claim, theme, keywords1, keywords2) == "TP":
                    return "TP"
                else:
                    return "FP"
            else:
                return "TP"
    elif theme == "Chicken Free":
        return prefix_suffix_word(claim)
    else:
        return np.nan

# COMMAND ----------

def tagggins_rearrange(row):
    onespace_taggings = row['Matched_Strings'].split(",")
    onespace_taggings = [word.strip() for word in onespace_taggings]
    claim_text_tags = row['ReviewSents'].split(" ")
    claim_text_tags = [word.strip() for word in claim_text_tags]
    order_tags = []
    for tag in claim_text_tags:
        if tag in onespace_taggings:
            order_tags.append(tag)
    if len(order_tags)==0:
        return "-".join(onespace_taggings)
    return ",".join(order_tags)

# COMMAND ----------

def extract_words_pos(row, number=False):
    word_pos_list = row['word_pos_list']
    tax_words = row['Matched_Strings'].split(",")
    tax_words = [word.strip() for word in tax_words]
    result_text = ""
    counter = 0
    for word, pos in word_pos_list:
        if pos not in pos_mappings.keys():
            continue
        pos = pos_mappings[pos]
        if word in tax_words:
            if counter==0:
                if result_text=="":
                    pos_add = pos
                else:
                    pos_add = "_"+pos
            else:
                if number:
                    pos_add = "_"+"Number"+"_"+pos
                else:
                    pos_add = "_"+str(counter)+"_"+pos
            result_text +=pos_add
            counter = 0
        else:
            counter+=1
    if result_text=="" and len(word_pos_list)==1:
        return pos_mappings[word_pos_list[0][1]]
    return result_text 

# COMMAND ----------

def find_pattern_wood_litter(text):
  text = str(text)
  if (text.find('dump') != -1) and (text.find('litter') != -1):
    return 1
  if (text.find('toss') != -1) and (text.find('litter') != -1):
    return 1
  else:
    return 0
def text_removal_wood_litter(df):
    dataUDF = F.udf(find_pattern_wood_litter,StringType())
    df = df.withColumn('Flag', dataUDF('ReviewSents'))
    df = df[df['Flag']==0]
    df = df.drop(*['Flag'])
    return df

# COMMAND ----------


#theme calming
def find_pattern_calming(text):
  text = str(text)
  if (text.find('calm')!=-1 and text.find('hairball')!=-1):
    return 1
  if (text.find('calm')!=-1 and text.find('stomach')!=-1):
    return 1
  if (text.find('calm')!=-1) and (text.find('allergy')!=-1 or text.find('digestion')!=-1 or text.find('belly')!=-1 or text.find('tummy')!=-1 or text.find('itchiness')!=-1 or text.find('gut')!=-1 or text.find('itching')!=-1 or text.find('allergen')!=-1) :
    return 1
  else:
    return 0
def text_removal_calming(df):
    dataUDF = F.udf(find_pattern_calming,StringType())
    df = df.withColumn('Flag', dataUDF('ReviewSents'))
    df = df[df['Flag']==0]
    df = df.drop(*['Flag'])
    return df

#theme alternative protein
def find_pattern_alternative_protein(text):
  text= str(text)
  if ((text.find('no') != -1) or (text.find('not') != -1) or (text.find('without') != -1) or (text.find('never') != -1) or (text.find('free from')!=-1)) and (text.find('corn') != -1):
    return 1
  else:
    return 0
  
def text_removal_alternative_protein(df):
    dataUDF = F.udf(find_pattern_alternative_protein,StringType())
    df = df.withColumn('Flag', dataUDF('ReviewSents'))
    df = df[df['Flag']==0]
    df = df.drop(*['Flag'])
    return df
  
# theme food trace
def find_pattern_food_trace(text):
  text= str(text)
  if text.find('meat source')!=-1 or text.find('source of the meat')!=-1 or text.find('protein source')!=-1 or text.find('source of protein')!=-1 or text.find('source of vitamin')!=-1 or text.find('meat/protein source')!=-1 or text.find('source of the protein')!=-1 or text.find(' meat , source')!=-1 or text.find('source meat')!=-1 or text.find('source protein')!=-1 or text.find('animal source')!=-1 or text.find('source of nutrient')!=-1 or text.find('source of glucosamine')!=-1 or text.find('source of nutrition')!=-1 or text.find('life source')!=-1 or text.find('source of carbohydrate')!=-1 or text.find('source of energy')!=-1 or text.find('glucosamine source')!=-1 or text.find('source protein')!=-1 or text.find('source salmon')!=-1:
    return 1
  if (text.find('trace')!=-1) and (text.find('no')!=-1 or text.find('not')!=-1 or text.find('never')!=-1):
    return 1
  else:
    return 0
  
def text_removal_food_trace(df):
    dataUDF = F.udf(find_pattern_food_trace,StringType())
    df = df.withColumn('Flag', dataUDF('ReviewSents'))
    df = df[df['Flag']==0]
    df = df.drop(*['Flag'])
    return df
  
# final senior pet text removal
def find_pattern_senior_pets(text):
  text = str(text)
  if (text.find('one year old') != -1 or text.find('two year old') != -1 or text.find('three year old') != -1 or text.find('four year old') != -1 or text.find('five year old') != -1 or text.find('six year old') != -1) and not (text.find(' - one year old') != -1 or text.find(' - two year old') != -1 or text.find(' - three year old') != -1 or text.find(' - four year old') != -1 or text.find(' - five year old') != -1 or text.find(' - six year old') != -1):
    return 1
  if text.find('1yr old') != -1 or text.find('2yr old') != -1 or text.find('3yr old') != -1 or text.find('4yr old') != -1 or text.find('5yr old') != -1 or text.find('6yr old') != -1:
    return 1
  if text.find('a year old') != -1:
    return 1
  else:
      return 0
  
def text_removal_senior_pets(df):
    dataUDF = F.udf(find_pattern_senior_pets,StringType())
    df = df.withColumn('Flag', dataUDF('ReviewSents'))
    df = df[df['Flag']==0]
    df = df.drop(*['Flag'])
    return df
  
# weight/Not filled properly
def find_pattern_weight(text):
  text = str(text)
  if text.find('give') != -1  or text.find('scoop out')!=-1 or text.find('wellness')!=-1 or text.find('break')!=-1 or text.find('full judgement')!=-1 or text.find('finish')!=-1 or text.find('full month')!=-1 or text.find('feed')!=-1 or text.find('serving')!=-1: 
    return 1
  else:
    return 0
def text_removal_weight(df):
    dataUDF = F.udf(find_pattern_weight,StringType())
    df = df.withColumn('Flag', dataUDF('ReviewSents'))
    df = df[df['Flag']==0]
    df = df.drop(*['Flag'])
    return df
  

# COMMAND ----------

def read_icube_data(source_location):
  ls = dbutils.fs.ls(source_location)
  var = str(ls[-1])
  var = var.split(',')
  file = var[0]
  file = file.split('=')
  path = file[-1]
  path = path.replace("'", "")
  df = spark.read.parquet(path,header=True,inferSchema=True)
  return df

# COMMAND ----------

def findWholeWord(w):
    return re.compile(r'\b({0})\b'.format(w), flags=re.IGNORECASE).search
# Get all the substrings of a given string netween the words where List1 contains prefix words and List2 contains suffix words
def prefix_Suffix_val_defined(prefix_words, suffix_words, claim, tax_words_list, threshold,suffix=False):

    # Get all the substrings of a given string between the words where List1 contains prefix words and List2 contains suffix words
    try:
      substrings = [
          re.findall(f'({pre}((?!{pre}).)*?{suf})', claim, re.S)
          for pre in prefix_words
          for suf in suffix_words
          if re.findall(f'({pre}((?!{pre}).)*?{suf})', claim, re.S)
      ]
    except Exception as e:
      return None
    
    substrings = [sublist[0] for sublist in substrings]
    substrings = [item for sublist in substrings for item in sublist]
    
    regex = re.compile('[^a-zA-Z0-9]')
    substrings = [ regex.sub(' ', x) for x in substrings]
    
    threshold = threshold
    
    if not substrings:
      return None
    substrings = [
        x.split("\n")
        for x in substrings
        if x.split("\n") != "" and x.split("\n") != " "
    ]
    substrings = [item for sublist in substrings for item in sublist]
    substrings = list(set(substrings))
    substrings = [x.strip() for x in substrings]

    if len(substrings) == 0:
        return None
    else:
        for substring in substrings:
        
            mapped_words = [word for word in tax_words_list if findWholeWord(word)(substring)]
            
            if len(mapped_words)== len(tax_words_list):
                for word in prefix_words + suffix_words:
                        substring = re.sub(word, word.replace(" ", ""), substring)
                for pw in prefix_words:
                    for sw in suffix_words:
                        pw_m = re.sub(" ", "", pw)
                        sw_m = re.sub(" ", "", sw)
                        
                        splitSubstring = substring.split(" ")
                        splitSubstring = [x for x in splitSubstring if x != ""]
                        
                        vad1 = [ index
                        for (index, word) in enumerate(splitSubstring)
                        if pw_m in word]
                        vad2 = [ index
                        for (index, word) in enumerate(splitSubstring)
                        if sw_m in word]
                        
                        indexs = [v2 - v1 for v1 in vad1 for v2 in vad2 if v2 - v1 > 0]
                        if len(indexs) > 0:
                            if min(indexs) <= threshold:
                                return substring
                return None
        return None
      
def free_theme_additional_chk_defined(claim_row):
  
  claim = claim_row[0]
  tax_words_list = claim_row[1]
  taxonomy = claim_row[2]
  tax_words_list = tax_words_list.split(", ")
  theme = claim_row[3]
 

  Main_words = [tax_word for tax_word in tax_words_list if tax_word not in All_negative_defined]
  Prefix_itx = [tax_word for tax_word in tax_words_list if tax_word in prefix_defined]
  Suffix_itx = [tax_word for tax_word in tax_words_list if tax_word in suffix_defined]
  Both_itx = [tax_word for tax_word in tax_words_list if tax_word in both_ps_defined]
  
  if theme == 'Antibiotic Free':
    prefix_threshold = 5
    suffix_threshold = 5
    both_ps_threshold = 5
    
  elif theme == 'Gum Free':
    for prefix in Prefix_itx:
        if prefix in ['without','zero','no']:
          prefix_threshold = 5
        else:
          prefix_threshold = 6
    for suffix in Suffix_itx:
        if suffix == 'free':
            suffix_threshold = 5
        else:
            suffix_threshold = 6
    both_ps_threshold = 6
    
  elif theme == 'Lamb Free':
    prefix_threshold = 5
    both_ps_threshold = 5
    for suffix in Suffix_itx:
        if suffix in ['allergy','allergies']:
            suffix_threshold = 1
        else:
            suffix_threshold = 5
    
  elif theme == 'Beef Free':
    both_ps_threshold = 5
    for suffix in Suffix_itx:
        if suffix in ['allergy','allergies']:
            suffix_threshold = 1
        else:
            suffix_threshold = 5
    for prefix in Prefix_itx:
      if prefix == 'allergic':
        prefix_threshold = 4
      else:
         prefix_threshold = 5
    
          
  elif theme == 'Steroid Free':
    prefix_threshold = 7
    for suffix in Suffix_itx:
        if suffix in ['allergy','allergies']:
            suffix_threshold = 1
        else:
            suffix_threshold = 7
    both_ps_threshold = 7
        
    
  tax_words_prefix_list = [ x for x in Main_words]
  tax_words_suffix_list = [x for x in Main_words ]
  for word in tax_words_list:
    if word in Prefix_itx:
        tax_words_prefix_list.append(word)
    elif word in Suffix_itx:
        tax_words_suffix_list.append(word)
  
  if Main_words:
    if Prefix_itx:
      if prefix_Suffix_val_defined(Prefix_itx, Main_words,claim,tax_words_prefix_list,prefix_threshold):
        return prefix_Suffix_val_defined(Prefix_itx, Main_words,claim,tax_words_prefix_list,prefix_threshold)
    if Suffix_itx:
      if prefix_Suffix_val_defined(Main_words, Suffix_itx,claim,tax_words_suffix_list,suffix_threshold,suffix = True):
        return prefix_Suffix_val_defined(Main_words, Suffix_itx,claim,tax_words_suffix_list,suffix_threshold,suffix = True)
    if Both_itx:
      if prefix_Suffix_val_defined(Both_itx, Main_words,claim,tax_words_prefix_list,both_ps_threshold):
        return prefix_Suffix_val_defined(Both_itx, Main_words,claim,tax_words_list,both_ps_threshold)
      if prefix_Suffix_val_defined(Main_words, Both_itx,claim,tax_words_list,both_ps_threshold,suffix = True):
        return prefix_Suffix_val_defined(Main_words, Both_itx,claim,tax_words_list,both_ps_threshold,suffix = True)
  else:
    return None

# COMMAND ----------

def ngram_approach_same_proximity(df,ngram):
  stopwordList = list(np.setdiff1d(StopWordsRemover().getStopWords(),TaxoNomy_words)) + ["and", "or", "the"]
  stopwordList = [word for word in stopwordList if word != "of"]
  # Tokenize 
  df = RegexTokenizer(inputCol="ReviewSents", outputCol="words", pattern="\\W").transform(df)
  # Transform existing dataframe with the StopWordsRemover
  df = StopWordsRemover(inputCol="words", outputCol="filtered" ,stopWords=stopwordList).transform(df)
  # Ngram 
  df = NGram(inputCol="filtered", outputCol="n-gram").setN(ngram).transform(df)
  df = df.drop("words", "filtered","Matched_Strings")
  df = df.withColumn("n-gram", F.explode(F.col("n-gram")))
  direct_mapping = F.udf(lambda arr: direct_match(arr), StringType())
  df = df.withColumn('Matched_Strings', direct_mapping(F.array("n-gram", "Keywords_list", "Processed_taxonomy")))
  df = df.filter(F.col("Matched_Strings").isNotNull())
  df = df.withColumnRenamed("n-gram", "FinalMappedStrings")
  return df

def main_ngram_function_same_proximity(direct_match_df,ngram_dict,ngram_themes):
  final_ngram_theme = []
  for theme in ngram_themes:
      ngram = ngram_dict[theme]
      df_theme = direct_match_df[direct_match_df['Theme']==theme]
      df_ngram_theme = ngram_approach_same_proximity(df_theme,ngram)
      df_ngram_theme = df_ngram_theme.drop_duplicates(['id','ReviewSents','Theme','reviewSignature'])
      final_ngram_theme.append(df_ngram_theme)
  return final_ngram_theme

# COMMAND ----------

def filter_df_function(row):
    text = row[0]
    word_list = row[1]
    theme = row[2]
    if theme =='Resizing of Package' and word_list == 'make,making,makes,made,bag,bags,package,package,packages,can,cans,container,containers,pail,pails,smaller,bigger,new size,new sizes,new sizing':
      threshold = 3
    elif theme == 'Resizing of Package' and word_list == 'package,packages,packaging,bag,can,cans,container,containers,pail,pails,change,changed,changing,changes,size,sizes,sizing,shrinkflation,new size,new sizes,new sizing':
      threshold = 3
    elif theme == 'Weight/Not filled properly':
      threshold = 3
    elif theme == 'Shipping Delays/issues' and word_list == 'order,arrived,arrives,arriving,came,late':
      threshold = 3
    else:
      threshold = 2
    text_list = text.split(" ")
    word_list = word_list.split(",")
    intersection_list = list(set(text_list).intersection(set(word_list)))
    if len(intersection_list) == threshold:
      return 1
    else:
      return 0
       
def ngram_approach_multiple_proximity(df,ngram):
  stopwordList = list(np.setdiff1d(StopWordsRemover().getStopWords(),TaxoNomy_words)) + ["and", "or", "the"]
  stopwordList = [word for word in stopwordList if word != "of"]
  # Tokenize 
  df = RegexTokenizer(inputCol="ReviewSents", outputCol="words", pattern="\\W").transform(df)
  # Transform existing dataframe with the StopWordsRemover
  df = StopWordsRemover(inputCol="words", outputCol="filtered" ,stopWords=stopwordList).transform(df)
  # Ngram 
  df = NGram(inputCol="filtered", outputCol="n-gram").setN(ngram).transform(df)
  df = df.drop("words", "filtered","Matched_Strings")
  df = df.withColumn("n-gram", F.explode(F.col("n-gram")))
  
  #Have to filter the ngram based on the strings present in string_list 
  filter_df = F.udf(lambda arr: filter_df_function(arr),StringType())
  df = df.withColumn('Flag',filter_df(F.array('n-gram','string_list','Theme')))
  df = df[df['Flag']==1]
  
  #apply direct matching function
  direct_mapping = F.udf(lambda arr: direct_match(arr), StringType())
  df = df.withColumn('Matched_Strings', direct_mapping(F.array("n-gram", "Keywords_list", "Processed_taxonomy")))
  df = df.filter(F.col("Matched_Strings").isNotNull())
  df = df.withColumnRenamed("n-gram", "FinalMappedStrings")
  return df

def main_ngram_function_multiple_proximity(df,multiple_ngram_dict):
  final_df_list = []
  for n_gram in multiple_ngram_dict.keys():
    theme_dict = multiple_ngram_dict[n_gram]
    theme_df_list = []
    for theme in theme_dict.keys():
      string_list = theme_dict[theme]
      df_theme = df[df['Theme']== theme]
      df_theme = df_theme.withColumn('string_list',F.lit(string_list))
      df_result = ngram_approach_multiple_proximity(df_theme,n_gram)
      theme_df_list.append(df_result)
    theme_df_concat = reduce(DataFrame.unionAll, theme_df_list)
    final_df_list.append(theme_df_concat)
  final_df = reduce(DataFrame.unionAll, final_df_list)
  final_df = final_df.drop_duplicates(['id','ReviewSents','Theme','reviewSignature'])
  return final_df
