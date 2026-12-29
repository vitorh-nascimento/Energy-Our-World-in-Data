"""Roda as regras de qualidade no DuckDB, com dados pequenos, para provar que cada uma acusa o erro certo."""

import sys
from pathlib import Path

import duckdb
import pytest
import sqlglot

sys.path.insert(0, str(Path(__file__).parents[1] / "Notebooks" / "3_Gold"))
from quality_rules import RULES, build_query  # noqa: E402

TABLES = {"bronze": "bronze", "silver": "silver", "dim": "dim", "fact": "fact"}

# Brasil gera 100 TWh e Alemanha 50. A linha World da bronze tem a soma: 150 de eletricidade e 1600 de energia total.
BRAZIL = (1, 2024, 200, 900, 100, 5, 100, 3, 6, 1, 2, 60, 10, 15, 3, 10, 88, 80, 3, 0, 50, 400, 100, 20, 90, 550, 330)
GERMANY = (2, 2024, 80, 700, 55, 5, 50, 10, 8, 2, 0, 5, 10, 13, 2, 20, 30, 40, 1, 1, 150, 250, 180, 0, 10, 580, 120)
FACT_COLUMNS = [
    "CountrySK", "Year", "Population", "TotalEnergySupplyTWh", "ElectricityDemandTWh",
    "NetElectricityImportsTWh", "ElectricityGenerationTWh", "CoalElectricityTWh", "GasElectricityTWh",
    "OilElectricityTWh", "NuclearElectricityTWh", "HydroElectricityTWh", "SolarElectricityTWh",
    "WindElectricityTWh", "OtherRenewableElectricityTWh", "FossilElectricityTWh",
    "RenewablesElectricityTWh", "ElectricityEmissionsMtCO2e", "BioenergyElectricityTWh",
    "GeothermalAndOtherElectricityTWh", "CoalEnergyTWh", "OilEnergyTWh", "GasEnergyTWh", "NuclearEnergyTWh",
    "BiofuelsEnergyTWh", "FossilEnergyTWh", "RenewablesEnergyTWh",
]


@pytest.fixture
def db():
    con = duckdb.connect()
    for table in ("fact", "silver"):
        con.execute(f"CREATE TABLE {table} ({', '.join(f'{c} DOUBLE' for c in FACT_COLUMNS)})")
        con.executemany(f"INSERT INTO {table} VALUES ({', '.join('?' * len(BRAZIL))})", [BRAZIL, GERMANY])
    con.execute("CREATE TABLE dim (CountrySK INT, CountryIsoCode VARCHAR, CountryNamePT VARCHAR)")
    con.execute("INSERT INTO dim VALUES (1, 'BRA', 'Brasil'), (2, 'DEU', 'Alemanha')")
    con.execute("CREATE TABLE bronze (country VARCHAR, year VARCHAR, electricity_generation_twh VARCHAR, total_energy_twh VARCHAR, fossil_fuels_energy_twh VARCHAR)")
    con.execute("INSERT INTO bronze VALUES ('World', '2024', '150', '1600', '1130'), ('Brazil', '2024', '100', '900', '550')")
    return con


def failed(con):
    query = sqlglot.transpile(build_query(TABLES), read="databricks", write="duckdb")[0]
    return {rule for rule, problems in con.execute(query).fetchall() if problems > 0}


def test_clean_data_passes(db):
    assert failed(db) == set()


@pytest.mark.parametrize(
    ("change", "rule"),
    [
        ("DELETE FROM fact", "Tabela de fatos vazia"),
        ("INSERT INTO silver SELECT * REPLACE (2023 AS Year) FROM silver LIMIT 1", "Quantidade de linhas diferente da silver"),
        ("INSERT INTO fact SELECT * FROM fact WHERE CountrySK = 1", "País e ano repetidos"),
        ("UPDATE fact SET Year = NULL WHERE CountrySK = 1", "País ou ano vazio"),
        ("DELETE FROM dim WHERE CountrySK = 2", "País que não existe na dimensão"),
        ("INSERT INTO dim VALUES (3, 'BRA', 'Brasil')", "Código ISO repetido na dimensão"),
        ("UPDATE dim SET CountryNamePT = NULL WHERE CountrySK = 1", "País sem nome em português"),
        ("UPDATE fact SET Population = -1 WHERE CountrySK = 1", "Valor negativo"),
        ("UPDATE fact SET CoalElectricityTWh = 4 WHERE CountrySK = 1", "Fóssil diferente de carvão + gás + óleo"),
        ("UPDATE fact SET SolarElectricityTWh = 11 WHERE CountrySK = 1", "Renovável diferente de hidro + solar + eólica + outras"),
        ("UPDATE fact SET NuclearElectricityTWh = 3 WHERE CountrySK = 1", "Geração diferente de renovável + fóssil + nuclear, de 2000 em diante"),
        ("UPDATE fact SET BioenergyElectricityTWh = 4 WHERE CountrySK = 1", "Outras renováveis diferente de bioenergia + geotérmica e outras"),
        ("UPDATE fact SET CoalEnergyTWh = 51 WHERE CountrySK = 1", "Energia fóssil diferente de carvão + petróleo + gás"),
        ("UPDATE fact SET NuclearEnergyTWh = 60 WHERE CountrySK = 1", "Energia total diferente de renovável + fóssil + nuclear"),
        ("INSERT INTO fact SELECT * REPLACE (3 AS CountrySK, 1600 AS TotalEnergySupplyTWh) FROM fact LIMIT 1", "Energia total dos países longe da linha World, de 2000 a 2024"),
        ("UPDATE fact SET FossilEnergyTWh = 500 WHERE CountrySK = 1", "Parte fóssil da energia longe da linha World, de 2000 a 2024"),
        # O caso que motivou o projeto: um agregado entra na conta e o total dobra.
        ("INSERT INTO fact SELECT * REPLACE (3 AS CountrySK, 150 AS ElectricityGenerationTWh) FROM fact LIMIT 1", "Soma dos países longe da linha World, de 2000 a 2024"),
    ],
)
def test_each_rule_catches_its_error(db, change, rule):
    db.execute(change)
    assert rule in failed(db)


def test_every_rule_has_a_test():
    cases = next(m for m in test_each_rule_catches_its_error.pytestmark if m.name == "parametrize").args[1]
    assert {rule for _, rule in cases} == set(RULES)
