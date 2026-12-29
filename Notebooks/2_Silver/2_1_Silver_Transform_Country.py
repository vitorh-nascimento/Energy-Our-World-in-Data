# Databricks notebook source
import csv
from pathlib import Path

# COMMAND ----------

# Nomes em português, para o dashboard e o Genie. A fonte só tem os nomes em inglês.
with Path("../../data/paises_pt.csv").open(encoding="utf-8") as file:
    names_pt = [(row["iso_code"], row["name_pt"]) for row in csv.DictReader(file)]

spark.createDataFrame(names_pt, "iso_code STRING, name_pt STRING").createOrReplaceTempView("country_names_pt")

# COMMAND ----------

# Só entram países com código ISO. Agregados (World, Europe, OECD) não têm código na fonte.
spark.sql("""
    CREATE OR REPLACE TABLE our_world_in_data.silver_layer.country
    COMMENT 'Países com código ISO e nome em português'
    AS
    SELECT
        CountryName,
        CountryNamePT,
        CountryIsoCode,
        sha2(to_json(struct(CountryName, CountryNamePT, CountryIsoCode)), 256) AS CountryRowHash
    FROM (
        SELECT DISTINCT
            energy.country    AS CountryName,
            names.name_pt     AS CountryNamePT,
            energy.iso_code   AS CountryIsoCode
        FROM our_world_in_data.bronze_layer.energy AS energy
        LEFT JOIN country_names_pt AS names
            ON names.iso_code = energy.iso_code
        WHERE energy.iso_code IS NOT NULL
    )
""")
