# Databricks notebook source
import matplotlib.pyplot as plt

# COMMAND ----------

# Pergunta: quanto da eletricidade gerada em cada país vem de fontes renováveis?
renewables_df = spark.sql("""
    SELECT
        dim.CountryName,
        fact.Year,
        ROUND(100 * fact.RenewablesElectricityTWh / fact.ElectricityGenerationTWh, 1) AS RenewablesSharePct
    FROM our_world_in_data.gold_layer.fact_energy AS fact
    INNER JOIN our_world_in_data.gold_layer.dim_country AS dim
        ON dim.CountrySK = fact.CountrySK
    WHERE dim.CountryIsoCode IN ('BRA', 'DEU', 'CHN', 'USA')
        AND fact.Year >= 2000
        AND fact.ElectricityGenerationTWh > 0
        AND fact.RenewablesElectricityTWh IS NOT NULL
    ORDER BY dim.CountryName, fact.Year
""")

renewables_df.display()

# COMMAND ----------

colors = {"Brazil": "#257de0", "Germany": "#f47230", "China": "#00b894", "United States": "#f2a600"}

fig, ax = plt.subplots(figsize=(9, 5))

for country, data in renewables_df.toPandas().groupby("CountryName"):
    ax.plot(data["Year"], data["RenewablesSharePct"], color=colors[country], linewidth=2, label=country)
    last = data.iloc[-1]
    ax.annotate(f"{country} {last['RenewablesSharePct']:.0f}%", (last["Year"], last["RenewablesSharePct"]),
                xytext=(6, 0), textcoords="offset points", va="center", color="#191919")

ax.set_title("Parte da eletricidade gerada por fontes renováveis (%)", loc="left", color="#191919")
ax.set_ylim(0, 100)
ax.grid(axis="y", color="#e5e5e5", linewidth=0.8)
ax.set_axisbelow(True)
ax.spines[["top", "right", "left"]].set_visible(False)
ax.tick_params(length=0, colors="#666666")
ax.legend(frameon=False, loc="upper center", bbox_to_anchor=(0.5, -0.08), ncols=4)
fig.text(0.01, 0.01, "Fonte: Our World in Data (CC BY 4.0), com dados de Ember e Energy Institute.", fontsize=8, color="#666666")
fig.tight_layout(rect=(0, 0.04, 1, 1))
plt.show()
