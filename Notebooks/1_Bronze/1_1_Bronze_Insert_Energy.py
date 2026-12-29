# Databricks notebook source
import csv
import hashlib
import uuid

import requests
from pyspark.sql import functions as sf

# COMMAND ----------

spark.sql("CREATE VOLUME IF NOT EXISTS our_world_in_data.bronze_layer.landing_zone")

url = "https://catalog.ourworldindata.org/energy/owid_energy/owid_energy.csv"
path_volume = "/Volumes/our_world_in_data/bronze_layer/landing_zone/owid_energy.csv"

# COMMAND ----------

# Se o download falhar, o job para aqui. Sem isso, a carga seguiria com o arquivo antigo sem avisar.
response = requests.get(url, timeout=120)
response.raise_for_status()
content = response.content

# COMMAND ----------

# Contrato com a fonte: em 2026 o Our World in Data trocou os nomes das colunas.
# Se isso acontecer de novo, o erro diz quais colunas sumiram.
required_columns = {
    "country", "year", "iso_code", "population", "total_energy_twh",
    "electricity_demand_twh", "electricity_net_imports_twh", "electricity_generation_twh",
    "coal_electricity_twh", "gas_electricity_twh", "oil_electricity_twh", "nuclear_electricity_twh",
    "hydro_electricity_twh", "solar_electricity_twh", "wind_electricity_twh",
    "other_renewables_including_bioenergy_electricity_twh", "fossil_fuels_electricity_twh",
    "renewables_electricity_twh", "electricity_emissions_mtco2eq",
    "bioenergy_electricity_twh", "other_renewables_excluding_bioenergy_electricity_twh",
    "coal_energy_twh", "oil_energy_twh", "gas_energy_twh", "nuclear_energy_twh", "biofuels_energy_twh",
    "fossil_fuels_energy_twh", "renewables_energy_twh",
}
header = next(csv.reader([content.split(b"\n", 1)[0].decode("utf-8")]))
missing_columns = sorted(required_columns - set(header))

if missing_columns:
    raise ValueError(f"A fonte não tem mais as colunas: {', '.join(missing_columns)}")

with open(path_volume, "wb") as file:
    file.write(content)

# COMMAND ----------

# Tudo entra como texto. Os tipos são definidos na silver.
energy_bronze_df = (
    spark.read.csv(path_volume, header=True, inferSchema=False)
    .withColumn("_ingestion_date", sf.current_timestamp())
    .withColumn("_ingestion_batch_id", sf.lit(str(uuid.uuid4())))
    .withColumn("_ingestion_source", sf.lit(url))
    .withColumn("_source_sha256", sf.lit(hashlib.sha256(content).hexdigest()))
)

# overwriteSchema troca as colunas junto com os dados. Com mergeSchema, as colunas antigas ficariam vazias na tabela.
(energy_bronze_df.write
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("our_world_in_data.bronze_layer.energy"))

# COMMAND ----------

spark.sql("""
    COMMENT ON TABLE our_world_in_data.bronze_layer.energy IS
    'CSV original do Our World in Data, tudo como texto. Mistura países e agregados (World, Europe, OECD): não some esta tabela.'
""")

print(f"{spark.table('our_world_in_data.bronze_layer.energy').count()} linhas, {len(header)} colunas")
