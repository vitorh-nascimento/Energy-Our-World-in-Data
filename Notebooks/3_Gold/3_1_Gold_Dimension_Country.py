# Databricks notebook source
table = "our_world_in_data.gold_layer.dim_country"

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {table} (
        CountrySK BIGINT GENERATED ALWAYS AS IDENTITY,
        CountryName VARCHAR(300),
        CountryIsoCode VARCHAR(3),
        CountryRowHash VARCHAR(100)
    )
""")

# COMMAND ----------

# Coluna criada depois da primeira versão da tabela.
if "CountryNamePT" not in spark.table(table).columns:
    spark.sql(f"ALTER TABLE {table} ADD COLUMNS (CountryNamePT STRING)")

# COMMAND ----------

# A chave é o código ISO: se a fonte mudar o nome de um país, a linha é atualizada e a CountrySK continua a mesma.
spark.sql(f"""
    MERGE INTO {table} AS trg
    USING our_world_in_data.silver_layer.country AS src
    ON trg.CountryIsoCode = src.CountryIsoCode
    WHEN MATCHED AND trg.CountryRowHash <> src.CountryRowHash
        THEN UPDATE SET
            trg.CountryName = src.CountryName,
            trg.CountryNamePT = src.CountryNamePT,
            trg.CountryRowHash = src.CountryRowHash
    WHEN NOT MATCHED
        THEN INSERT (CountryName, CountryNamePT, CountryIsoCode, CountryRowHash)
            VALUES (src.CountryName, src.CountryNamePT, src.CountryIsoCode, src.CountryRowHash)
""").display()

# COMMAND ----------

# Só grava o que está diferente. Repetir o mesmo comentário criaria uma versão nova da tabela a cada execução.
table_comment = "Dimensão de países: uma linha por código ISO. Ficam fora o Kosovo e países que deixaram de existir, como URSS e Iugoslávia, porque a fonte não informa código ISO para eles."
column_comments = {
    "CountrySK": "Chave do país, usada na tabela de fatos",
    "CountryName": "Nome do país em inglês, como na fonte",
    "CountryNamePT": "Nome do país em português do Brasil",
    "CountryIsoCode": "Código ISO 3166-1 de três letras, por exemplo BRA",
    "CountryRowHash": "Resumo da linha, usado para gravar só o que mudou",
}

if spark.catalog.getTable(table).description != table_comment:
    spark.sql(f"COMMENT ON TABLE {table} IS '{table_comment}'")

for column in spark.catalog.listColumns(table):
    if column.description != column_comments[column.name]:
        spark.sql(f"ALTER TABLE {table} ALTER COLUMN {column.name} COMMENT '{column_comments[column.name]}'")
