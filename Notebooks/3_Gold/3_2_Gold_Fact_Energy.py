# Databricks notebook source

# Tabela de fatos: uma linha por país e ano.
# Guarda só valores que podem ser somados. Percentuais são calculados na metric view.
table = "our_world_in_data.gold_layer.fact_energy"

columns = {
    "CountrySK": ("BIGINT", "Chave do país em dim_country"),
    "Year": ("INT", "Ano da medição"),
    "Population": ("BIGINT", "População. De 2024 em diante é projeção da ONU"),
    "TotalEnergySupplyTWh": ("DOUBLE", "Oferta total de energia, em TWh. Não é só eletricidade"),
    "ElectricityDemandTWh": ("DOUBLE", "Demanda de eletricidade, em TWh"),
    "NetElectricityImportsTWh": ("DOUBLE", "Importação menos exportação de eletricidade, em TWh. Negativo quando o país exporta mais"),
    "ElectricityGenerationTWh": ("DOUBLE", "Eletricidade gerada, em TWh"),
    "CoalElectricityTWh": ("DOUBLE", "Eletricidade gerada com carvão, em TWh"),
    "GasElectricityTWh": ("DOUBLE", "Eletricidade gerada com gás, em TWh"),
    "OilElectricityTWh": ("DOUBLE", "Eletricidade gerada com óleo, em TWh"),
    "NuclearElectricityTWh": ("DOUBLE", "Eletricidade gerada com energia nuclear, em TWh"),
    "HydroElectricityTWh": ("DOUBLE", "Eletricidade gerada em hidrelétricas, em TWh"),
    "SolarElectricityTWh": ("DOUBLE", "Eletricidade gerada com energia solar, em TWh"),
    "WindElectricityTWh": ("DOUBLE", "Eletricidade gerada com vento, em TWh"),
    "OtherRenewableElectricityTWh": ("DOUBLE", "Eletricidade de outras renováveis, incluindo bioenergia, em TWh"),
    "FossilElectricityTWh": ("DOUBLE", "Eletricidade de carvão, gás e óleo, em TWh"),
    "RenewablesElectricityTWh": ("DOUBLE", "Eletricidade renovável: hidro, solar, eólica e outras, em TWh"),
    "ElectricityEmissionsMtCO2e": ("DOUBLE", "Emissões de ciclo de vida da eletricidade gerada, em milhões de toneladas de CO2 equivalente"),
    "BioenergyElectricityTWh": ("DOUBLE", "Eletricidade de bioenergia (biomassa, biogás e resíduos), em TWh. Já está dentro de outras renováveis"),
    "GeothermalAndOtherElectricityTWh": ("DOUBLE", "Eletricidade geotérmica e de outras renováveis sem bioenergia, em TWh. Já está dentro de outras renováveis"),
    "CoalEnergyTWh": ("DOUBLE", "Carvão na oferta total de energia, em TWh. Inclui o que vira eletricidade"),
    "OilEnergyTWh": ("DOUBLE", "Petróleo na oferta total de energia, em TWh. Inclui transporte"),
    "GasEnergyTWh": ("DOUBLE", "Gás na oferta total de energia, em TWh. Inclui o que vira eletricidade"),
    "NuclearEnergyTWh": ("DOUBLE", "Nuclear na oferta total de energia, em TWh"),
    "BiofuelsEnergyTWh": ("DOUBLE", "Biocombustíveis na oferta total de energia, em TWh. Já estão dentro das renováveis"),
    "FossilEnergyTWh": ("DOUBLE", "Carvão, petróleo e gás na oferta total de energia, em TWh"),
    "RenewablesEnergyTWh": ("DOUBLE", "Renováveis na oferta total de energia, em TWh. Inclui biocombustíveis"),
    "RowHash": ("STRING", "Resumo da linha, usado para gravar só o que mudou"),
}

# COMMAND ----------

# Se a estrutura mudou, a tabela é recriada: todos os dados vêm da silver. O histórico do Delta é mantido.
if not spark.catalog.tableExists(table) or spark.table(table).columns != list(columns):
    definition = ",\n".join(f"{name} {type_} COMMENT '{comment}'" for name, (type_, comment) in columns.items())
    spark.sql(f"""
        CREATE OR REPLACE TABLE {table} ({definition})
        COMMENT 'Fatos de energia: uma linha por país e ano. 2025 ainda não tem todos os países.'
    """)

# COMMAND ----------

# Só grava comentário diferente, para não criar uma versão nova da tabela a cada execução.
for column in spark.catalog.listColumns(table):
    comment = columns[column.name][1]
    if column.description != comment:
        spark.sql(f"ALTER TABLE {table} ALTER COLUMN {column.name} COMMENT '{comment}'")

# COMMAND ----------

# A fonte é sempre a base completa. Por isso o MERGE também apaga linhas que deixaram de existir na origem.
spark.sql(f"""
    MERGE INTO {table} AS trg
    USING (
        SELECT dim.CountrySK, energy.* EXCEPT (CountryIsoCode)
        FROM our_world_in_data.silver_layer.energy AS energy
        INNER JOIN our_world_in_data.gold_layer.dim_country AS dim
            ON dim.CountryIsoCode = energy.CountryIsoCode
    ) AS src
    ON trg.CountrySK = src.CountrySK AND trg.Year = src.Year
    WHEN MATCHED AND trg.RowHash <> src.RowHash
        THEN UPDATE SET *
    WHEN NOT MATCHED
        THEN INSERT *
    WHEN NOT MATCHED BY SOURCE
        THEN DELETE
""").display()
