# Databricks notebook source

# Na bronze todas as colunas são texto. Aqui ficam só as colunas usadas na gold, já com o tipo certo.
# Entram apenas países com código ISO, o mesmo filtro da tabela silver_layer.country.
# Agregados (Europe, World, OECD...) ficam de fora para não somar o mesmo dado duas vezes.
#
# total_energy_twh substitui a antiga primary_energy_consumption. Os valores não são comparáveis:
# a fonte passou a medir oferta total de energia e deixou o método de substituição.
spark.sql("""
    CREATE OR REPLACE TABLE our_world_in_data.silver_layer.energy
    COMMENT 'Energia por país e ano, com tipos definidos. Só países com código ISO.'
    AS
    WITH typed AS (
        SELECT
            iso_code                                                             AS CountryIsoCode,
            CAST(year AS INT)                                                    AS Year,
            CAST(CAST(population AS DOUBLE) AS BIGINT)                           AS Population,
            CAST(total_energy_twh AS DOUBLE)                                     AS TotalEnergySupplyTWh,
            CAST(electricity_demand_twh AS DOUBLE)                               AS ElectricityDemandTWh,
            CAST(electricity_net_imports_twh AS DOUBLE)                          AS NetElectricityImportsTWh,
            CAST(electricity_generation_twh AS DOUBLE)                           AS ElectricityGenerationTWh,
            CAST(coal_electricity_twh AS DOUBLE)                                 AS CoalElectricityTWh,
            CAST(gas_electricity_twh AS DOUBLE)                                  AS GasElectricityTWh,
            CAST(oil_electricity_twh AS DOUBLE)                                  AS OilElectricityTWh,
            CAST(nuclear_electricity_twh AS DOUBLE)                              AS NuclearElectricityTWh,
            CAST(hydro_electricity_twh AS DOUBLE)                                AS HydroElectricityTWh,
            CAST(solar_electricity_twh AS DOUBLE)                                AS SolarElectricityTWh,
            CAST(wind_electricity_twh AS DOUBLE)                                 AS WindElectricityTWh,
            CAST(other_renewables_including_bioenergy_electricity_twh AS DOUBLE) AS OtherRenewableElectricityTWh,
            CAST(fossil_fuels_electricity_twh AS DOUBLE)                         AS FossilElectricityTWh,
            CAST(renewables_electricity_twh AS DOUBLE)                           AS RenewablesElectricityTWh,
            CAST(electricity_emissions_mtco2eq AS DOUBLE)                        AS ElectricityEmissionsMtCO2e,
            -- Nas próximas colunas, "_energy_" é oferta total de energia. A fonte detalha por fonte cerca de 80 países.
            CAST(bioenergy_electricity_twh AS DOUBLE)                            AS BioenergyElectricityTWh,
            CAST(other_renewables_excluding_bioenergy_electricity_twh AS DOUBLE) AS GeothermalAndOtherElectricityTWh,
            CAST(coal_energy_twh AS DOUBLE)                                      AS CoalEnergyTWh,
            CAST(oil_energy_twh AS DOUBLE)                                       AS OilEnergyTWh,
            CAST(gas_energy_twh AS DOUBLE)                                       AS GasEnergyTWh,
            CAST(nuclear_energy_twh AS DOUBLE)                                   AS NuclearEnergyTWh,
            CAST(biofuels_energy_twh AS DOUBLE)                                  AS BiofuelsEnergyTWh,
            CAST(fossil_fuels_energy_twh AS DOUBLE)                              AS FossilEnergyTWh,
            CAST(renewables_energy_twh AS DOUBLE)                                AS RenewablesEnergyTWh
        FROM our_world_in_data.bronze_layer.energy
        WHERE iso_code IS NOT NULL
    )
    -- O hash resume a linha inteira. A gold só regrava a linha em que ele mudou.
    SELECT *, sha2(to_json(struct(*)), 256) AS RowHash
    FROM typed
""")
