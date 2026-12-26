# Databricks notebook source

# Na bronze todas as colunas são texto. Aqui ficam só as colunas usadas na gold, já com o tipo certo.
# Entram apenas países com código ISO, o mesmo filtro da tabela silver_layer.country.
# Agregados (Europe, World, OECD...) ficam de fora para não somar o mesmo dado duas vezes.
spark.sql("""
    CREATE OR REPLACE TABLE our_world_in_data.silver_layer.energy AS
    SELECT
        country                                      AS CountryName,
        iso_code                                     AS CountryIsoCode,
        CAST(year AS INT)                            AS Year,
        CAST(population AS BIGINT)                   AS Population,
        CAST(primary_energy_consumption AS DOUBLE)   AS PrimaryEnergyConsumptionTWh,
        CAST(electricity_demand AS DOUBLE)           AS ElectricityDemandTWh,
        CAST(net_elec_imports AS DOUBLE)             AS NetElectricityImportsTWh,
        CAST(electricity_generation AS DOUBLE)       AS ElectricityGenerationTWh,
        CAST(coal_electricity AS DOUBLE)             AS CoalElectricityTWh,
        CAST(gas_electricity AS DOUBLE)              AS GasElectricityTWh,
        CAST(oil_electricity AS DOUBLE)              AS OilElectricityTWh,
        CAST(nuclear_electricity AS DOUBLE)          AS NuclearElectricityTWh,
        CAST(hydro_electricity AS DOUBLE)            AS HydroElectricityTWh,
        CAST(solar_electricity AS DOUBLE)            AS SolarElectricityTWh,
        CAST(wind_electricity AS DOUBLE)             AS WindElectricityTWh,
        CAST(other_renewable_electricity AS DOUBLE)  AS OtherRenewableElectricityTWh,
        CAST(fossil_electricity AS DOUBLE)           AS FossilElectricityTWh,
        CAST(renewables_electricity AS DOUBLE)       AS RenewablesElectricityTWh,
        CAST(greenhouse_gas_emissions AS DOUBLE)     AS ElectricityEmissionsMtCO2e
    FROM our_world_in_data.bronze_layer.energy
    WHERE iso_code IS NOT NULL;
""")

# COMMAND ----------

spark.sql("SELECT * FROM our_world_in_data.silver_layer.energy").display()
