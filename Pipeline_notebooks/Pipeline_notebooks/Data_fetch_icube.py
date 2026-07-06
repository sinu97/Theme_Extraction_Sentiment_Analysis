# Databricks notebook source
# MAGIC %run ./utils/InitialScripts

# COMMAND ----------

# MAGIC %r
# MAGIC notebook_current <- "Data_fetch_icube"
# MAGIC notebook_status <- status_getter_and_start_of_notebook(sc=sc,meta_data=meta_data,delta_table_name=delta_table_name,notebook_current=notebook_current)
# MAGIC 
# MAGIC if(notebook_status=="completed"){
# MAGIC   dbutils.notebook.exit(value="Notebook_Ran")
# MAGIC }
# MAGIC 
# MAGIC notebook_status

# COMMAND ----------

from datetime import date, datetime
import time
run_date = str(date.today())
run_date = run_date.replace('-','')
run_date

# COMMAND ----------

# Common global values across all modules.
loc_config = None
log_file_dir = None
inbound_layer = None
apps_layer = None
data_sources_dir = None

# Function definition to set all common global values from config.
def set_common_loc_config(config):
  """
  Sets common configs at global level for location specific configs.
  :param config: Config Object.
  :return: None.
  """
  
  # Scoping global variables.
  global loc_config
  global run_date
  global log_file_dir
  global inbound_layer
  global staging_layer
  global solutions_layer
  global apps_layer
  global data_sources_dir
  global intermediate_checkpoint_dir
  
  # Setting values from config.
  loc_config = config['loc']
  inbound_layer = loc_config['inbound_layer_basedir']
  apps_layer = loc_config['apps_layer_basedir']
  log_file_dir = f"{apps_layer}/{loc_config['log_dir']}/{run_date}"
  data_sources_dir = f"{inbound_layer}/{loc_config['data_sources_dir']}"
  

# COMMAND ----------

def create_logger_for_icube(logger_name, log_level=logging.DEBUG):
    """
    Create a logger.
    :param logger_name: Name for logger.
    :param log_level: Sets the logging level. Default DEBUG.
    :return: Logger object.
    """
    
    # Current timestamp to add to file name.
    current_ts = datetime.now(pytz.timezone('Asia/Kolkata')).strftime('%Y%m%d-%H%M%S')
    
    # Log file path.
    log_file_name = f"{logger_name}-{current_ts}.log"
    tmp_log_file_path = f"/tmp/{log_file_name}"
    
    # File Handler
    logger = logging.getLogger(logger_name)
    logger.setLevel(log_level)
    FileHandler = logging.FileHandler(tmp_log_file_path, mode="a")

    # Create formatter and add it to the handlers.
    formatter = logging.Formatter(
       "[%(asctime)s] - %(name)s - %(levelname)8s --- %(message)s " + "(%(filename)s:%(lineno)s)",
       datefmt="%Y-%m-%d %H:%M:%S",
    )
    
    FileHandler.setFormatter(formatter)
    logger.addHandler(FileHandler)
    
    # Stream Handler
    shlogger = logging.getLogger(logger_name)
    shlogger.setLevel(log_level)
    ConsoleHandler = logging.StreamHandler(sys.stdout)

    # create formatter and add it to the handlers
    formatter = logging.Formatter(
           "[%(asctime)s] - %(name)s - %(levelname)s --- %(message)s " + "(%(filename)s:%(lineno)s)",
           datefmt="%Y-%m-%d %H:%M:%S",
    )
    
    ConsoleHandler.setFormatter(formatter)
    shlogger.addHandler(ConsoleHandler)

    return logger, tmp_log_file_path


# COMMAND ----------

# Function to format column name.
def format_col_name(col_name: str):
  """
  Format column name.
  Changes case.
  Replaces spaces with underscore.
  Replaces starting non mumeric character with its alpha value (if present).
  :param col_name: Column to format.
  :return: Formatted column name.
  """
  
  # Numeric mapping for col names starting with numeric values.
  numeric_alpha_map = {
    '0': 'zero',
    '1': 'one',
    '2': 'two',
    '3': 'three',
    '4': 'four',
    '5': 'five',
    '6': 'six',
    '7': 'seven',
    '8': 'eight',
    '9': 'nine'
  }
  
  # Changing case to lower and replacing spaces with _.
  updated_col_name = col_name.lower().replace(' ', '_')
  
  # Changing first char to alpha if numeric.
  first_char = updated_col_name[0:1]
  if first_char.isdigit():
    digit_alpha = numeric_alpha_map.get(first_char)
    updated_col_name = f"{digit_alpha}{updated_col_name[1:len(updated_col_name)]}"
    
  # Returning final column with aliases for select.
  return f"{col_name} as {updated_col_name}" if ' ' not in col_name else f"[{col_name}] as {updated_col_name}"

# COMMAND ----------

def write_spark_df_to_parquet(data: DataFrame, location: str):
  """
  Writes data to parquet in overwrite mode using Spark.
  :param data: Data to write.
  :param location: Directory for data.
  :return: None.
  """
  
  # Writing data to Parquet in overwrite mode.
  #data.show()
  data.write.mode("overwrite").parquet(location)

# COMMAND ----------

Adlsg2_authentication(datalake_name,kv_name,client_secret_key,client_id_key,tenant_id_key)

# COMMAND ----------

# DBTITLE 1,Configurations
# Setting common location variables:
# loc_config, inbound_layer, apps_layer, log_file_dir, data_sources_dir
set_common_loc_config(config)
df_config = config['data_fetch']

# Data for col rename metadata.
source_table_col_metastore_data = []
  
# Formatting col names.
for data_source, ds_config in df_config['data_sources'].items():
  col_list_updated = []
  for col in ds_config['columns']:
    formatted_col = format_col_name(col)
    col_list_updated.append(formatted_col)
    source_table_col_metastore_data.append((ds_config['table'], col, formatted_col.split()[::-1][0]))
    
  df_config['data_sources'][data_source]['columns'] = col_list_updated

# Logger configs.
logger_name = 'Data-Fetch'

# Connection parameters.
sqlDriver = df_config['jdbc_conn']['driver']
jdbcUsername = dbutils.secrets.get(scope=df_config['secrets']['scope'], key=df_config['secrets']['user_key'])
jdbcPassword = dbutils.secrets.get(scope=df_config['secrets']['scope'], key=df_config['secrets']['password_key'])

# Connection URL.
jdbcUrl = f"jdbc:sqlserver://{df_config['jdbc_conn']['server']}:1433;database={df_config['jdbc_conn']['database']}"

connectionProperties = {
  "user": jdbcUsername,
  "password": jdbcPassword,
  "driver": sqlDriver
}

# COMMAND ----------

# DBTITLE 1,Logger
# Creating logger.
logger, tmp_log_file_path = create_logger_for_icube(logger_name)
logger.info('Configurations read and set.')
logger.info(f'Log File set to: {log_file_dir}/{tmp_log_file_path.split("/")[::-1][0]}')

# COMMAND ----------

# DBTITLE 1,Column Rename  Metadata Mapping
# Schema for rename mapping.
rename_metadata_schema = StructType([ \
    StructField("table_name", StringType(),True), \
    StructField("column_name", StringType(),True), \
    StructField("renamed_column_name", StringType(),True)
  ])

# Creating DataFrame over the same.
rename_col_metadata = spark.createDataFrame(data=source_table_col_metastore_data, schema=rename_metadata_schema)

# Writing to parquet.
source_table_col_metastore_dir = f"{staging_file_location}/{df_config['rename_mapping_dir']}/{run_date}"
write_spark_df_to_parquet(rename_col_metadata, source_table_col_metastore_dir)

# COMMAND ----------

# DBTITLE 1,Functions to Ingest Data from SQLServer
def ingest_table_data_to_dbfs(query: str, output_loc: str):
  """
  Ingest table data from SQL Server and write to DBFS location.
  :param query: Query to execute on JDBC connection.
  :param output_loc: DBFS Location to write output.
  :return: None.
  """
  
  # Executing query on JDBC connection and getting Spark DataFrame.
  start = time.perf_counter()
  df = execute_jdbc_query(query)
  
  # Write DataFrame to output location on DBFS.
  write_spark_df_to_parquet(df, output_loc)
  end = time.perf_counter()
  
  # Logging duration.
  duration = round((end-start), 2)
  print(f'Time taken to ingest: {duration}s. ({round(duration/60, 2)}m.)')
  
# Function to return dataframe reading table from JDBC.
def execute_jdbc_query(query: str):
  """
  Execute query over JDBC connection.
  :param query: Query to execute on JDBC connection.
  :return: Spark DataFrame for query results.
  """
  
  return spark.read.jdbc(url=jdbcUrl, table=query, properties=connectionProperties)

# COMMAND ----------

# DBTITLE 1,Reading data from Data Sources
# Reading all data sources from config.
# Fetching col lists, generating SELECT query and ingesting to DBFS.
for data_source, ds_config in df_config['data_sources'].items():
  output_path = ds_config['output_path']
  table_name = ds_config['table']
  col_list = ds_config['columns']
  query = f"""(
      SELECT
        {', '.join(col_list)}
      FROM
        {table_name}
    ) AS tbl
  """
  
  output_loc = f"{data_sources_dir}/{output_path}/{run_date}"
  
  logger.info(f'Ingesting table: {table_name} to {output_loc}')
  ingest_table_data_to_dbfs(query, output_loc)
  
  

# COMMAND ----------

# MAGIC %r
# MAGIC update_status_of_notebook(sc,notebook_current,notebook_status="completed")

# COMMAND ----------


