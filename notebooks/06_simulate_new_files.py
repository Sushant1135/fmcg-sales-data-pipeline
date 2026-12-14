# Databricks notebook source
# MAGIC %md
# MAGIC # 06 Simulate December's files arriving
# MAGIC Run this, then run `04_fact_orders` again to see the incremental load.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

import shutil

source = os.path.abspath("../data/child/orders/incremental")
done = set(os.listdir(PROCESSED))
for name in os.listdir(source):
    if name not in done:
        shutil.copyfile(f"{source}/{name}", f"{LANDING}/{name}")
