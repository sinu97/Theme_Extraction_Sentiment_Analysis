# Databricks notebook source
# This file sets up basic configuration of the logging module.
# Change settings here to adjust logging output as needed.

import os
import sys
import pytz
import logging
from datetime import datetime

current_dt = datetime.now(pytz.timezone('Asia/Kolkata')).strftime('%Y%m%d_%H%M%S')

# COMMAND ----------

# File Creation
directory = "/tmp"
logfilename = "Review2Themes_"+notebookName+".log"
finalpath = os.path.join(directory, logfilename)

# COMMAND ----------

# File Handler
logger = logging.getLogger(notebookName)
logger.setLevel(logging.DEBUG)
FileHandler = logging.FileHandler(finalpath, mode="a")

# create formatter and add it to the handlers
formatter = logging.Formatter(
       "[%(asctime)s] - %(name)s - %(levelname)8s --- %(message)s " + "(%(filename)s:%(lineno)s)",
       datefmt="%Y-%m-%d %H:%M:%S",
)
FileHandler.setFormatter(formatter)

logger.addHandler(FileHandler)

# COMMAND ----------

# Stream Handler
shlogger = logging.getLogger(notebookName)
shlogger.setLevel(logging.DEBUG)
ConsoleHandler = logging.StreamHandler(sys.stdout)

# create formatter and add it to the handlers
formatter = logging.Formatter(
       "[%(asctime)s] - %(name)s - %(levelname)s --- %(message)s " + "(%(filename)s:%(lineno)s)",
       datefmt="%Y-%m-%d %H:%M:%S",
)
ConsoleHandler.setFormatter(formatter)

shlogger.addHandler(ConsoleHandler)
