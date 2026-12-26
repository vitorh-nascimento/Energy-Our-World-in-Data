# Databricks notebook source

# Tabela de fatos: uma linha por país e ano.
# Guarda só valores que podem ser somados. Percentuais são calculados na consulta.
spark.sql("""
            CREATE TABLE IF NOT EXISTS our_world_in_data.gold_layer.fact_energy(
                CountrySK BIGINT,
                Year INT,
                Population BIGINT,
                PrimaryEnergyConsumptionTWh DOUBLE,
                ElectricityDemandTWh DOUBLE,
                NetElectricityImportsTWh DOUBLE,
                ElectricityGenerationTWh DOUBLE,
                CoalElectricityTWh DOUBLE,
                GasElectricityTWh DOUBLE,
                OilElectricityTWh DOUBLE,
                NuclearElectricityTWh DOUBLE,
                HydroElectricityTWh DOUBLE,
                SolarElectricityTWh DOUBLE,
                WindElectricityTWh DOUBLE,
                OtherRenewableElectricityTWh DOUBLE,
                FossilElectricityTWh DOUBLE,
                RenewablesElectricityTWh DOUBLE,
                ElectricityEmissionsMtCO2e DOUBLE
            );
          """)

# COMMAND ----------

# A fonte é sempre a base completa. Por isso o MERGE também atualiza valores revisados
# e apaga linhas que deixaram de existir na origem.
spark.sql("""
            MERGE INTO our_world_in_data.gold_layer.fact_energy as trg
            USING (
                SELECT dim.CountrySK, energy.*
                FROM our_world_in_data.silver_layer.energy as energy
                INNER JOIN our_world_in_data.gold_layer.dim_country as dim
                    ON dim.CountryName = energy.CountryName
            ) as src
            ON trg.CountrySK = src.CountrySK AND trg.Year = src.Year
            WHEN MATCHED
                THEN UPDATE SET
                    trg.Population = src.Population,
                    trg.PrimaryEnergyConsumptionTWh = src.PrimaryEnergyConsumptionTWh,
                    trg.ElectricityDemandTWh = src.ElectricityDemandTWh,
                    trg.NetElectricityImportsTWh = src.NetElectricityImportsTWh,
                    trg.ElectricityGenerationTWh = src.ElectricityGenerationTWh,
                    trg.CoalElectricityTWh = src.CoalElectricityTWh,
                    trg.GasElectricityTWh = src.GasElectricityTWh,
                    trg.OilElectricityTWh = src.OilElectricityTWh,
                    trg.NuclearElectricityTWh = src.NuclearElectricityTWh,
                    trg.HydroElectricityTWh = src.HydroElectricityTWh,
                    trg.SolarElectricityTWh = src.SolarElectricityTWh,
                    trg.WindElectricityTWh = src.WindElectricityTWh,
                    trg.OtherRenewableElectricityTWh = src.OtherRenewableElectricityTWh,
                    trg.FossilElectricityTWh = src.FossilElectricityTWh,
                    trg.RenewablesElectricityTWh = src.RenewablesElectricityTWh,
                    trg.ElectricityEmissionsMtCO2e = src.ElectricityEmissionsMtCO2e
            WHEN NOT MATCHED
                THEN INSERT (
                    CountrySK,
                    Year,
                    Population,
                    PrimaryEnergyConsumptionTWh,
                    ElectricityDemandTWh,
                    NetElectricityImportsTWh,
                    ElectricityGenerationTWh,
                    CoalElectricityTWh,
                    GasElectricityTWh,
                    OilElectricityTWh,
                    NuclearElectricityTWh,
                    HydroElectricityTWh,
                    SolarElectricityTWh,
                    WindElectricityTWh,
                    OtherRenewableElectricityTWh,
                    FossilElectricityTWh,
                    RenewablesElectricityTWh,
                    ElectricityEmissionsMtCO2e
                )
                VALUES (
                    src.CountrySK,
                    src.Year,
                    src.Population,
                    src.PrimaryEnergyConsumptionTWh,
                    src.ElectricityDemandTWh,
                    src.NetElectricityImportsTWh,
                    src.ElectricityGenerationTWh,
                    src.CoalElectricityTWh,
                    src.GasElectricityTWh,
                    src.OilElectricityTWh,
                    src.NuclearElectricityTWh,
                    src.HydroElectricityTWh,
                    src.SolarElectricityTWh,
                    src.WindElectricityTWh,
                    src.OtherRenewableElectricityTWh,
                    src.FossilElectricityTWh,
                    src.RenewablesElectricityTWh,
                    src.ElectricityEmissionsMtCO2e
                )
            WHEN NOT MATCHED BY SOURCE
                THEN DELETE;
          """)

# COMMAND ----------

spark.sql("SELECT * from our_world_in_data.gold_layer.fact_energy").display()
