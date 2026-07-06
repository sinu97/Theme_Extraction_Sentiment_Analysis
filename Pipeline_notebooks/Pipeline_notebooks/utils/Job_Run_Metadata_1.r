# Databricks notebook source
# MAGIC %md
# MAGIC # ET Refresh DB and Ref Table

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE DATABASE IF NOT EXISTS ratings_reviews COMMENT 'This is ratings and reviews related database'

# COMMAND ----------

# MAGIC %md
# MAGIC # Create Delta table to write run status

# COMMAND ----------

# MAGIC %python
# MAGIC spark.sql("CREATE TABLE IF not exists ratings_reviews.ratings_reviews_reference_metadata(task string,year int,month int,run_status varchar(255),level_of_notebook int,timestamp_of_run timestamp) USING delta Location "+db_location)  

# COMMAND ----------

# MAGIC %md 
# MAGIC # Spark Connection Setup

# COMMAND ----------

library(sparklyr)
sc=spark_connect(method="databricks")

# COMMAND ----------

# MAGIC %md
# MAGIC # Functions for Updating Metadata

# COMMAND ----------

delta_table_name <- "ratings_reviews.ratings_reviews_reference_metadata"
meta_data <- dplyr::tbl(sc, delta_table_name)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Update Job Status function

# COMMAND ----------

update_job_status <-
  function(sc,
           delta_table_name,
           task_name,
           job_status) {
    time_now <- Sys.time()
    notebook_row <-
      data.frame(
        "task" = task_name,
        "year" = lubridate::year(time_now),
        "month" = lubridate::month(time_now),
        "run_status" = job_status,
        "level_of_notebook" = 0,
        "timestamp_of_run" = time_now
      )
    DBI::dbWriteTable(
      conn = sc,
      name = delta_table_name,
      value = notebook_row,
      append = TRUE
    )
    return("updated_job_status")
  }

# COMMAND ----------

status_getter_and_start_of_notebook <-
  function(sc, meta_data, delta_table_name,notebook_current) {
    notebook_row <- meta_data %>% dplyr::filter(task == notebook_current)
    time_now <- Sys.time()
    if (sdf_nrow(notebook_row) == 0) {
      notebook_row <-
        data.frame(
          "task" = notebook_current,
          "year" = lubridate::year(time_now),
          "month" = lubridate::month(time_now),
          "run_status" = "in_progress",
          "level_of_notebook" = 0,
          "timestamp_of_run" = time_now
        )
      DBI::dbWriteTable(
        conn = sc,
        name = delta_table_name,
        value = notebook_row,
        append = TRUE
      )
      return("notebook_just_started")
    } else{
      present_status <-
        notebook_row %>% dplyr::filter(task == notebook_current) %>% dplyr::arrange(desc(timestamp_of_run)) %>% dplyr::select(run_status) %>% head(1) %>% collect() %>% dplyr::pull(run_status)
      return(present_status)
    }
  }


# COMMAND ----------

update_status_of_notebook <-
  function(sc,
           notebook_current,
           notebook_status) {
    time_now <- Sys.time()
    notebook_row <-
      data.frame(
        "task" = notebook_current,
        "year" = lubridate::year(time_now),
        "month" = lubridate::month(time_now),
        "run_status" = notebook_status,
        "level_of_notebook" = 0,
        "timestamp_of_run" = time_now
      )
    DBI::dbWriteTable(
      conn = sc,
      name = delta_table_name,
      value = notebook_row,
      append = TRUE
    )
    return("updated_notebook_status")
  }
