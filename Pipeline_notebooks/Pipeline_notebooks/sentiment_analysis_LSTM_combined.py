# Databricks notebook source
# MAGIC %pip install keras

# COMMAND ----------

# MAGIC %pip install tensorflow

# COMMAND ----------

# MAGIC %run ./utils/InitialScripts

# COMMAND ----------

# MAGIC %r
# MAGIC notebook_current <- "sentiment_analysis_LSTM_combined"
# MAGIC notebook_status <- status_getter_and_start_of_notebook(sc=sc,meta_data=meta_data,delta_table_name=delta_table_name,notebook_current=notebook_current)
# MAGIC 
# MAGIC if(notebook_status=="completed"){
# MAGIC   dbutils.notebook.exit(value="Notebook_Ran")
# MAGIC }
# MAGIC 
# MAGIC notebook_status

# COMMAND ----------

sentiment_analysis_final_result_incr = os.path.join(staging_file_location,'sentiment_analysis_api_result_final_incr/final_combined_result')
file_recent = dbutils.fs.ls(sentiment_analysis_final_result_incr)[-1]
api_prediction_combined = spark.read.format("csv").option("delimiter",",").option("multiline",True).option("header",True).load(file_recent.path)
api_prediction_combined.count()

# COMMAND ----------

import pickle
import keras
import tensorflow
import re
import joblib
import nltk
nltk.download('punkt')
nltk.download('stopwords')
nltk.download('wordnet')
nltk.download('omw-1.4')
from nltk.corpus import stopwords
from nltk.corpus import wordnet

# COMMAND ----------

test_data = api_prediction_combined.select(['reviewSignature','reviewsents','sentiment']).toPandas()
test_data.head()

# COMMAND ----------

import string
def data_cleaning(text):
    text = str(text)
    text = text.lower()
    #removing the brackets
    text = re.sub(r"[\([{})\]]", "", text)
    #removing non-utf8 characters
    text = "".join(i for i in text if ord(i)<128)
    #removing punctuation
    punctuation = r"""!"#$%&'()*+,-./:;<=>?@[\]^_`{|}~"""
    text= text.rstrip(string.punctuation)
    #converting number into words
    sent_words = text.split()
    for i, word in enumerate(sent_words):
      if word.isdigit():
        sent_words[i] = num2words(int(word))
    processedtext = " ".join(sent_words)
    return processedtext

# COMMAND ----------

train_data = spark.read.option("multiline", "true").option("quote", '"').option("header", "true").option("escape", "\\").option("escape",'"').csv(taxonomy_file_location+'/'+'training_data_combined.csv')
train_data = train_data.toPandas()
train_data.shape

# COMMAND ----------

train_data = train_data.sample(frac = 1,random_state=1)
train_data.head()

# COMMAND ----------

train_data.sentiment.value_counts()

# COMMAND ----------

train_data['preprocessed_reviewsents'] = train_data.reviewsents.apply(lambda x:data_cleaning(x))
train_data.head()

# COMMAND ----------

test_data['preprocessed_reviewsents'] = test_data.reviewsents.apply(lambda x:data_cleaning(x))
test_data.head()

# COMMAND ----------

X_train = train_data.preprocessed_reviewsents
Y_train = train_data.sentiment
print(X_train.shape,Y_train.shape)
X_test = test_data.preprocessed_reviewsents
print(X_test.shape)

from sklearn.preprocessing import LabelEncoder
encoder = LabelEncoder()
Y_train = encoder.fit_transform(Y_train)
Y_train = pd.DataFrame(Y_train,columns=['sentiment'])

from sklearn.preprocessing import OneHotEncoder
y_train = OneHotEncoder().fit_transform(Y_train)
type(y_train)

# COMMAND ----------

from keras.preprocessing.text import Tokenizer
from tensorflow.keras.preprocessing.sequence import pad_sequences
from keras.layers import Dense, Input, LSTM, Embedding, Dropout, Activation
from keras.models import Model
from keras.callbacks import EarlyStopping, ModelCheckpoint
from tqdm import tqdm

# COMMAND ----------

!pip install gensim

# COMMAND ----------

total_reviewsents = train_data['preprocessed_reviewsents'].tolist()+test_data['preprocessed_reviewsents'].tolist()
data =[]
for sent in tqdm(total_reviewsents):
  new_sent = sent.split(' ')
  if len(new_sent) > 0:
    data.append(new_sent)
from gensim.models import Word2Vec
model = Word2Vec(sentences = data,vector_size=128,window = 3,min_count=1, workers=4,sg=1)

# COMMAND ----------

tokenizer = Tokenizer(num_words=10500000, lower=True,
                      split=' ',
                      char_level=False,
                      oov_token='<UNK>',
                      document_count=0)
tokenizer.fit_on_texts(X_train)
tokenizer.fit_on_texts(Y_train)
tokenizer.fit_on_texts(X_test)

import tensorflow.keras.preprocessing.sequence as ps
max_length = 25
train_sequence = tokenizer.texts_to_sequences(X_train)
train_padding = ps.pad_sequences(train_sequence,maxlen=max_length,padding='post')

test_sequence = tokenizer.texts_to_sequences(X_test)
test_padding = ps.pad_sequences(test_sequence,maxlen=max_length,padding='post')

unique_word_count = len(tokenizer.word_index) + 1
print(unique_word_count)

# COMMAND ----------

# # Load the whole embedding into memory. This is needed only for the LSTM with pre-trained embeddings
word_index = tokenizer.word_index   #!!! the length of word_index can be larger than MAX_VOCAB_SIZE 
print("Number of words in the word_index %d"%len(word_index))
print('Preparing embedding matrix')
nb_words = len(word_index)+1
embedding_matrix = np.zeros((nb_words, 128))
for word, i in tqdm(word_index.items()):
    if word in model.wv.index_to_key: # the word2vec model
        embedding_matrix[i] = model.wv.get_vector(word)
print('Null word embeddings: %d' % np.sum(np.sum(embedding_matrix, axis=1) == 0))

# COMMAND ----------

from keras.constraints import max_norm
from keras.models import Sequential
from keras.layers import LSTM, Dense, Embedding,Dropout, Bidirectional
from keras.callbacks import EarlyStopping
#Building the model
regularise = tensorflow.keras.regularizers.l2(0.001)
y_train=np.array(y_train.toarray())
train_padding=np.array(train_padding)
MAX_SEQUENCE_LENGTH = 25
model = Sequential([
    Embedding(embedding_matrix.shape[0],128,weights=[embedding_matrix],input_length=MAX_SEQUENCE_LENGTH,trainable=True),
    Dropout(0.5,seed=1234),
    LSTM(64,dropout=0.5,recurrent_dropout=0.5,return_sequences=True),
    LSTM(32,kernel_constraint=max_norm(3),recurrent_dropout=0.5),
    Dense(32,activation='relu',kernel_regularizer=regularise),
    Dropout(0.5,seed=1234),
    Dense(3,activation='softmax')
])
#Compiling the model
model.compile(loss='categorical_crossentropy',optimizer='adam',metrics=['accuracy'])
#model1.summary()
#Fitting the model
history1 =  model.fit(train_padding,y_train ,epochs=100, validation_split=0.2,callbacks=[EarlyStopping(monitor='val_loss',patience=3)])

# COMMAND ----------

y_pred = model.predict(test_padding)
y_predicted_labels = np.array([ np.argmax(i) for i in y_pred])

# COMMAND ----------

def actual_encode(text):
  text = str(text)
  if text == 'positive':
    return 2
  elif text == 'negative':
    return 0
  else:
    return 1
test_data['actual_encode'] = test_data.sentiment.apply(lambda x : actual_encode(x))
test_data.head()

# COMMAND ----------

y_test_labels = np.array(test_data.actual_encode)
from sklearn.preprocessing import OneHotEncoder
y_test = OneHotEncoder().fit_transform(y_test_labels.reshape(-1,1))
y_test.shape

# COMMAND ----------

from sklearn.metrics import confusion_matrix
import matplotlib.pyplot as plt
import seaborn as sn
cm = confusion_matrix(y_test_labels, y_predicted_labels)
labels=['Negative', 'Neutral','Positive']
plt.figure(figsize=(5,5))
sn.heatmap(cm,  xticklabels=labels, yticklabels=labels, fmt='d', annot=True, cmap=plt.cm.Blues)
plt.xlabel('Predicted')
plt.ylabel('Actual')
plt.show()

# COMMAND ----------

test_data['sentiment_score'] = y_predicted_labels
test_data['prediction_score'] = list(y_pred)
test_data.head()

# COMMAND ----------

test_data_sp = spark.createDataFrame(test_data)
from pyspark.sql.functions import col, concat_ws
test_data_sp = test_data_sp.withColumn("prediction_score",concat_ws(",",col("prediction_score")))

sentiment_prediction_custom_model = os.path.join(staging_file_location,'sentiment_prediction_custom_model')
os.makedirs(sentiment_prediction_custom_model,exist_ok=True)
test_data_sp.repartition(5).write.mode('overwrite').format("csv").option("header","true").save(sentiment_prediction_custom_model+'/sentiment_prediction_custom_model_all_class_incr')

# COMMAND ----------

# MAGIC %r
# MAGIC update_status_of_notebook(sc,notebook_current,notebook_status="completed")

# COMMAND ----------


