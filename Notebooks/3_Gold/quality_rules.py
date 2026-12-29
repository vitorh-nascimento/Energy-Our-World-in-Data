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
            FossilElectricityTWh, RenewablesElectricityTWh, ElectricityEmissionsMtCO2e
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
}


def build_query(tables=TABLES):
    """Junta todas as regras em uma consulta com as colunas Rule e Problems."""
    return "\nUNION ALL\n".join(
        f"SELECT '{name}' AS Rule, ({sql.format(**tables).strip()}) AS Problems" for name, sql in RULES.items()
    )
