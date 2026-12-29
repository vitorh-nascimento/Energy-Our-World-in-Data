# Databricks notebook source
from quality_rules import build_query

# Problems é a quantidade de registros que quebram a regra. O esperado é 0.
quality_df = spark.sql(build_query())
quality_df.display()

# COMMAND ----------

# Se alguma regra falhar, o notebook para com erro e o job aparece como falho.
failed_rules = quality_df.filter("Problems > 0").collect()

if failed_rules:
    raise Exception("Regras com problema: " + "; ".join(f"{r.Rule} ({r.Problems})" for r in failed_rules))
