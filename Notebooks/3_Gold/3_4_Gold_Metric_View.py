# Databricks notebook source

# Definição única das medidas. O dashboard e o Genie leem daqui, então um percentual tem sempre a mesma conta.
# Percentual é soma dividida por soma, nunca média de percentuais, e só entra linha que tem os dois valores.
spark.sql("""
CREATE OR REPLACE VIEW our_world_in_data.gold_layer.energy_metrics
WITH METRICS LANGUAGE YAML AS $$
version: 1.1
source: our_world_in_data.gold_layer.fact_energy
comment: "Medidas oficiais de energia por país e ano. Só países com código ISO, sem agregados. 2025 está incompleto: para ranking e total mundial use 2024."
joins:
  - name: dim
    source: our_world_in_data.gold_layer.dim_country
    on: source.CountrySK = dim.CountrySK
dimensions:
  - name: CountryPT
    expr: "dim.CountryNamePT"
    display_name: "País"
    comment: "País, com nome em português do Brasil"
    synonyms: ["país", "nome do país", "nação"]
  - name: CountryEN
    expr: "dim.CountryName"
    display_name: "País (inglês)"
    comment: "Nome do país em inglês, como na fonte"
    synonyms: ["country"]
  - name: CountryIsoCode
    expr: "dim.CountryIsoCode"
    display_name: "Código ISO"
    comment: "Código ISO de três letras, por exemplo BRA"
    synonyms: ["sigla do país"]
  - name: Year
    expr: "source.Year"
    display_name: "Ano"
    comment: "Ano da medição. 2024 é o último ano com quase todos os países; 2025 ainda está incompleto"
    synonyms: ["ano"]
measures:
  - name: GenerationTWh
    expr: "SUM(source.ElectricityGenerationTWh)"
    display_name: "Eletricidade gerada (TWh)"
    comment: "Eletricidade gerada (TWh), soma dos países e anos filtrados"
    synonyms: ["geração", "produção de eletricidade", "energia elétrica gerada"]
  - name: RenewablesTWh
    expr: "SUM(source.RenewablesElectricityTWh)"
    display_name: "Eletricidade renovável (TWh)"
    comment: "Eletricidade renovável (TWh), soma dos países e anos filtrados"
    synonyms: ["geração renovável", "energia limpa renovável"]
  - name: FossilTWh
    expr: "SUM(source.FossilElectricityTWh)"
    display_name: "Eletricidade fóssil (TWh)"
    comment: "Eletricidade fóssil (TWh), soma dos países e anos filtrados"
    synonyms: ["geração fóssil", "combustíveis fósseis"]
  - name: NuclearTWh
    expr: "SUM(source.NuclearElectricityTWh)"
    display_name: "Nuclear (TWh)"
    comment: "Nuclear (TWh), soma dos países e anos filtrados"
    synonyms: ["geração nuclear"]
  - name: HydroTWh
    expr: "SUM(source.HydroElectricityTWh)"
    display_name: "Hidrelétrica (TWh)"
    comment: "Hidrelétrica (TWh), soma dos países e anos filtrados"
    synonyms: ["hidro", "hidrelétricas", "água"]
  - name: SolarTWh
    expr: "SUM(source.SolarElectricityTWh)"
    display_name: "Solar (TWh)"
    comment: "Solar (TWh), soma dos países e anos filtrados"
    synonyms: ["geração solar", "fotovoltaica"]
  - name: WindTWh
    expr: "SUM(source.WindElectricityTWh)"
    display_name: "Eólica (TWh)"
    comment: "Eólica (TWh), soma dos países e anos filtrados"
    synonyms: ["vento", "geração eólica"]
  - name: OtherRenewablesTWh
    expr: "SUM(source.OtherRenewableElectricityTWh)"
    display_name: "Outras renováveis (TWh)"
    comment: "Outras renováveis (TWh), soma dos países e anos filtrados"
    synonyms: ["bioenergia", "biomassa"]
  - name: CoalTWh
    expr: "SUM(source.CoalElectricityTWh)"
    display_name: "Carvão (TWh)"
    comment: "Carvão (TWh), soma dos países e anos filtrados"
    synonyms: ["geração a carvão"]
  - name: GasTWh
    expr: "SUM(source.GasElectricityTWh)"
    display_name: "Gás (TWh)"
    comment: "Gás (TWh), soma dos países e anos filtrados"
    synonyms: ["gás natural"]
  - name: OilTWh
    expr: "SUM(source.OilElectricityTWh)"
    display_name: "Óleo (TWh)"
    comment: "Óleo (TWh), soma dos países e anos filtrados"
    synonyms: ["petróleo"]
  - name: DemandTWh
    expr: "SUM(source.ElectricityDemandTWh)"
    display_name: "Demanda de eletricidade (TWh)"
    comment: "Demanda de eletricidade (TWh), soma dos países e anos filtrados"
    synonyms: ["consumo de eletricidade"]
  - name: NetImportsTWh
    expr: "SUM(source.NetElectricityImportsTWh)"
    display_name: "Importação líquida (TWh)"
    comment: "Importação líquida (TWh). Negativo quando o país exporta mais"
    synonyms: ["importação menos exportação", "saldo de importação"]
  - name: EmissionsMtCO2e
    expr: "SUM(source.ElectricityEmissionsMtCO2e)"
    display_name: "Emissões da eletricidade (Mt CO2e)"
    comment: "Emissões da eletricidade (Mt CO2e), soma dos países e anos filtrados"
    synonyms: ["emissões", "CO2 da eletricidade"]
  - name: TotalEnergySupplyTWh
    expr: "SUM(source.TotalEnergySupplyTWh)"
    display_name: "Oferta total de energia (TWh)"
    comment: "Oferta total de energia em TWh, incluindo transporte e calor. Não é só eletricidade"
    synonyms: ["energia primária", "consumo total de energia"]
  - name: RenewablesSharePct
    expr: "100 * SUM(source.RenewablesElectricityTWh) FILTER (WHERE source.ElectricityGenerationTWh IS NOT NULL) / NULLIF(SUM(source.ElectricityGenerationTWh) FILTER (WHERE source.RenewablesElectricityTWh IS NOT NULL), 0)"
    display_name: "Parte renovável da eletricidade (%)"
    comment: "Eletricidade renovável dividida pela eletricidade gerada. Para um grupo de países, soma antes de dividir"
    synonyms: ["participação renovável", "percentual renovável", "matriz renovável"]
  - name: FossilSharePct
    expr: "100 * SUM(source.FossilElectricityTWh) FILTER (WHERE source.ElectricityGenerationTWh IS NOT NULL) / NULLIF(SUM(source.ElectricityGenerationTWh) FILTER (WHERE source.FossilElectricityTWh IS NOT NULL), 0)"
    display_name: "Parte fóssil da eletricidade (%)"
    comment: "Eletricidade de carvão, gás e óleo dividida pela eletricidade gerada"
    synonyms: ["participação fóssil", "percentual fóssil"]
  - name: CarbonIntensityGCO2PerKWh
    expr: "1000 * SUM(source.ElectricityEmissionsMtCO2e) FILTER (WHERE source.ElectricityGenerationTWh IS NOT NULL) / NULLIF(SUM(source.ElectricityGenerationTWh) FILTER (WHERE source.ElectricityEmissionsMtCO2e IS NOT NULL), 0)"
    display_name: "Intensidade de carbono (g CO2e/kWh)"
    comment: "Gramas de CO2 equivalente por kWh gerado"
    synonyms: ["intensidade de carbono", "eletricidade mais suja", "eletricidade mais limpa"]
  - name: GenerationPerCapitaKWh
    expr: "1000000000 * SUM(source.ElectricityGenerationTWh) FILTER (WHERE source.Population IS NOT NULL) / NULLIF(SUM(source.Population) FILTER (WHERE source.ElectricityGenerationTWh IS NOT NULL), 0)"
    display_name: "Geração por pessoa (kWh)"
    comment: "Eletricidade gerada por habitante no ano, em kWh"
    synonyms: ["geração per capita", "eletricidade por habitante"]
  - name: CountriesWithData
    expr: "COUNT(DISTINCT source.CountrySK) FILTER (WHERE source.ElectricityGenerationTWh IS NOT NULL)"
    display_name: "Países com dado de geração"
    comment: "Quantidade de países com eletricidade gerada informada. Use para ver se o ano está completo"
    synonyms: ["cobertura", "quantos países têm dado"]
$$
""")

# COMMAND ----------

spark.sql("""
    SELECT CountryPT, Year, MEASURE(GenerationTWh) AS GenerationTWh, MEASURE(RenewablesSharePct) AS RenewablesSharePct
    FROM our_world_in_data.gold_layer.energy_metrics
    WHERE CountryIsoCode = 'BRA' AND Year >= 2015
    GROUP BY ALL
    ORDER BY Year
""").display()
