"""Regras de qualidade da gold. Ficam fora do notebook para o teste automático rodar as mesmas consultas."""

CATALOG = "our_world_in_data"

TABLES = {
    "bronze": f"{CATALOG}.bronze_layer.energy",
    "silver": f"{CATALOG}.silver_layer.energy",
    "dim": f"{CATALOG}.gold_layer.dim_country",
    "fact": f"{CATALOG}.gold_layer.fact_energy",
}

# Cada consulta devolve a quantidade de problemas. O esperado é 0.
RULES = {
    "Tabela de fatos vazia": """
        SELECT CASE WHEN COUNT(*) = 0 THEN 1 ELSE 0 END FROM {fact}
    """,
    "Quantidade de linhas diferente da silver": """
        SELECT ABS((SELECT COUNT(*) FROM {silver}) - (SELECT COUNT(*) FROM {fact}))
    """,
    "País e ano repetidos": """
        SELECT COUNT(*) FROM (
            SELECT CountrySK, Year FROM {fact} GROUP BY CountrySK, Year HAVING COUNT(*) > 1
        ) AS repeated
    """,
    "País ou ano vazio": """
        SELECT COUNT(*) FROM {fact} WHERE CountrySK IS NULL OR Year IS NULL
    """,
    "País que não existe na dimensão": """
        SELECT COUNT(*) FROM {fact} AS fact
        WHERE NOT EXISTS (SELECT 1 FROM {dim} AS dim WHERE dim.CountrySK = fact.CountrySK)
    """,
    "Código ISO repetido na dimensão": """
        SELECT COUNT(*) FROM (
            SELECT CountryIsoCode FROM {dim} GROUP BY CountryIsoCode HAVING COUNT(*) > 1
        ) AS repeated
    """,
    "País sem nome em português": """
        SELECT COUNT(*) FROM {dim} WHERE CountryNamePT IS NULL
    """,
    # A importação líquida fica de fora: ela é negativa quando o país exporta mais do que importa.
    "Valor negativo": """
        SELECT COUNT(*) FROM {fact}
        WHERE LEAST(
            Population, TotalEnergySupplyTWh, ElectricityDemandTWh, ElectricityGenerationTWh,
            CoalElectricityTWh, GasElectricityTWh, OilElectricityTWh, NuclearElectricityTWh,
            HydroElectricityTWh, SolarElectricityTWh, WindElectricityTWh, OtherRenewableElectricityTWh,
            FossilElectricityTWh, RenewablesElectricityTWh, ElectricityEmissionsMtCO2e,
            BioenergyElectricityTWh, GeothermalAndOtherElectricityTWh, CoalEnergyTWh, OilEnergyTWh, GasEnergyTWh,
            NuclearEnergyTWh, BiofuelsEnergyTWh, FossilEnergyTWh, RenewablesEnergyTWh
        ) < 0
    """,
    # Folga de 0,011 TWh por causa do arredondamento da fonte.
    "Fóssil diferente de carvão + gás + óleo": """
        SELECT COUNT(*) FROM {fact}
        WHERE ABS(FossilElectricityTWh - (CoalElectricityTWh + GasElectricityTWh + OilElectricityTWh)) > 0.011
    """,
    "Renovável diferente de hidro + solar + eólica + outras": """
        SELECT COUNT(*) FROM {fact}
        WHERE ABS(RenewablesElectricityTWh - (
            HydroElectricityTWh + SolarElectricityTWh + WindElectricityTWh + OtherRenewableElectricityTWh
        )) > 0.011
    """,
    "Outras renováveis diferente de bioenergia + geotérmica e outras": """
        SELECT COUNT(*) FROM {fact}
        WHERE ABS(OtherRenewableElectricityTWh - (BioenergyElectricityTWh + GeothermalAndOtherElectricityTWh)) > 0.011
    """,
    "Energia fóssil diferente de carvão + petróleo + gás": """
        SELECT COUNT(*) FROM {fact}
        WHERE ABS(FossilEnergyTWh - (CoalEnergyTWh + OilEnergyTWh + GasEnergyTWh)) > 0.011
    """,
    # Folga de 1%: na China de 2019 a 2023 a fonte tem até 126 TWh (0,3%) de diferença.
    "Energia total diferente de renovável + fóssil + nuclear": """
        SELECT COUNT(*) FROM {fact}
        WHERE ABS(TotalEnergySupplyTWh - (RenewablesEnergyTWh + FossilEnergyTWh + NuclearEnergyTWh))
              > 0.05 + 0.01 * TotalEnergySupplyTWh
    """,
    # Antes de 2000 a fonte junta séries diferentes, e o total não bate com as partes em cerca de 200 linhas.
    "Geração diferente de renovável + fóssil + nuclear, de 2000 em diante": """
        SELECT COUNT(*) FROM {fact}
        WHERE Year >= 2000
          AND ABS(ElectricityGenerationTWh - (
              RenewablesElectricityTWh + FossilElectricityTWh + NuclearElectricityTWh
          )) > 0.05
    """,
    # Pega contagem dupla (um agregado que passe pelo filtro) e país que suma da carga.
    # 2025 fica de fora porque a fonte ainda não publicou todos os países.
    "Soma dos países longe da linha World, de 2000 a 2024": """
        SELECT COUNT(*) FROM (
            SELECT Year, SUM(ElectricityGenerationTWh) AS Total
            FROM {fact} WHERE Year BETWEEN 2000 AND 2024 GROUP BY Year
        ) AS countries
        JOIN (
            SELECT CAST(year AS INT) AS Year, CAST(electricity_generation_twh AS DOUBLE) AS Total
            FROM {bronze} WHERE country = 'World'
        ) AS world ON world.Year = countries.Year
        WHERE ABS(countries.Total / world.Total - 1) > 0.01
    """,
    "Energia total dos países longe da linha World, de 2000 a 2024": """
        SELECT COUNT(*) FROM (
            SELECT Year, SUM(TotalEnergySupplyTWh) AS Total
            FROM {fact} WHERE Year BETWEEN 2000 AND 2024 GROUP BY Year
        ) AS countries
        JOIN (
            SELECT CAST(year AS INT) AS Year, CAST(total_energy_twh AS DOUBLE) AS Total
            FROM {bronze} WHERE country = 'World'
        ) AS world ON world.Year = countries.Year
        WHERE ABS(countries.Total / world.Total - 1) > 0.01
    """,
    # Só cerca de 80 países têm energia por fonte, então a soma em TWh fica abaixo de World.
    # O percentual tem que ficar a até 1 ponto: é ele que o dashboard mostra como mundo.
    "Parte fóssil da energia longe da linha World, de 2000 a 2024": """
        SELECT COUNT(*) FROM (
            SELECT Year, 100 * SUM(FossilEnergyTWh) / SUM(TotalEnergySupplyTWh) AS Share
            FROM {fact}
            WHERE Year BETWEEN 2000 AND 2024 AND FossilEnergyTWh IS NOT NULL AND TotalEnergySupplyTWh IS NOT NULL
            GROUP BY Year
        ) AS countries
        JOIN (
            SELECT CAST(year AS INT) AS Year,
                   100 * CAST(fossil_fuels_energy_twh AS DOUBLE) / CAST(total_energy_twh AS DOUBLE) AS Share
            FROM {bronze} WHERE country = 'World'
        ) AS world ON world.Year = countries.Year
        WHERE ABS(countries.Share - world.Share) > 1
    """,
}


def build_query(tables=TABLES):
    """Junta todas as regras em uma consulta com as colunas Rule e Problems."""
    return "\nUNION ALL\n".join(
        f"SELECT '{name}' AS Rule, ({sql.format(**tables).strip()}) AS Problems" for name, sql in RULES.items()
    )
