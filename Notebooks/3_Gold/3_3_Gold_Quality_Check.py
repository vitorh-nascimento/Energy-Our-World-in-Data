# Databricks notebook source

# Cada linha é uma regra. Problems é a quantidade de registros que quebram a regra; o esperado é 0.
quality_df = spark.sql("""
    SELECT 'Tabela de fatos vazia' AS Rule, IF(COUNT(*) = 0, 1, 0) AS Problems
    FROM our_world_in_data.gold_layer.fact_energy

    UNION ALL
    SELECT 'Quantidade de linhas diferente da silver',
        ABS((SELECT COUNT(*) FROM our_world_in_data.silver_layer.energy)
          - (SELECT COUNT(*) FROM our_world_in_data.gold_layer.fact_energy))

    UNION ALL
    SELECT 'País e ano repetidos', COUNT(*)
    FROM (
        SELECT CountrySK, Year
        FROM our_world_in_data.gold_layer.fact_energy
        GROUP BY CountrySK, Year
        HAVING COUNT(*) > 1
    )

    UNION ALL
    SELECT 'País ou ano vazio', COUNT(*)
    FROM our_world_in_data.gold_layer.fact_energy
    WHERE CountrySK IS NULL OR Year IS NULL

    UNION ALL
    SELECT 'País que não existe na dimensão', COUNT(*)
    FROM our_world_in_data.gold_layer.fact_energy AS fact
    LEFT ANTI JOIN our_world_in_data.gold_layer.dim_country AS dim
        ON dim.CountrySK = fact.CountrySK

    UNION ALL
    -- A importação líquida fica de fora: ela é negativa quando o país exporta mais do que importa.
    SELECT 'Valor negativo', COUNT(*)
    FROM our_world_in_data.gold_layer.fact_energy
    WHERE LEAST(
        Population, PrimaryEnergyConsumptionTWh, ElectricityDemandTWh, ElectricityGenerationTWh,
        CoalElectricityTWh, GasElectricityTWh, OilElectricityTWh, NuclearElectricityTWh,
        HydroElectricityTWh, SolarElectricityTWh, WindElectricityTWh, OtherRenewableElectricityTWh,
        FossilElectricityTWh, RenewablesElectricityTWh, ElectricityEmissionsMtCO2e
    ) < 0

    UNION ALL
    -- 0.01 TWh de folga por causa do arredondamento da fonte.
    SELECT 'Fóssil diferente de carvão + gás + óleo', COUNT(*)
    FROM our_world_in_data.gold_layer.fact_energy
    WHERE ABS(FossilElectricityTWh - (CoalElectricityTWh + GasElectricityTWh + OilElectricityTWh)) > 0.01

    UNION ALL
    SELECT 'Renovável diferente de hidro + solar + eólica + outras', COUNT(*)
    FROM our_world_in_data.gold_layer.fact_energy
    WHERE ABS(RenewablesElectricityTWh
        - (HydroElectricityTWh + SolarElectricityTWh + WindElectricityTWh + OtherRenewableElectricityTWh)) > 0.01
""")

quality_df.display()

# COMMAND ----------

# Se alguma regra falhar, o notebook para com erro e o job aparece como falho.
failed_rules = quality_df.filter("Problems > 0").collect()

if failed_rules:
    raise Exception("Regras com problema: " + "; ".join(f"{r.Rule} ({r.Problems})" for r in failed_rules))
