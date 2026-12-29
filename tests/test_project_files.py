"""Confere os arquivos que os notebooks, o dashboard e o Genie usam."""

import csv
import json
import re
from pathlib import Path

ROOT = Path(__file__).parents[1]
METRIC_VIEW = (ROOT / "Notebooks/3_Gold/3_4_Gold_Metric_View.py").read_text(encoding="utf-8")
MEASURES = set(re.findall(r"^  - name: (\w+)", METRIC_VIEW.split("measures:")[1], re.M))


def test_portuguese_names():
    with (ROOT / "data/paises_pt.csv").open(encoding="utf-8") as file:
        rows = list(csv.DictReader(file))
    codes = [row["iso_code"] for row in rows]
    names = [row["name_pt"] for row in rows]
    assert len(set(codes)) == len(codes)
    assert len(set(names)) == len(names)
    assert all(re.fullmatch("[A-Z]{3}", code) for code in codes)
    assert all(names)


def test_silver_uses_only_columns_from_the_contract():
    bronze = (ROOT / "Notebooks/1_Bronze/1_1_Bronze_Insert_Energy.py").read_text(encoding="utf-8")
    silver = (ROOT / "Notebooks/2_Silver/2_2_Silver_Transform_Energy.py").read_text(encoding="utf-8")
    contract = set(re.findall(r'"(\w+)"', bronze.split("required_columns = {")[1].split("}")[0]))
    used = set(re.findall(r"CAST\((\w+) AS", silver))
    assert used and used <= contract


def test_dashboard_and_genie_use_existing_measures():
    files = [*ROOT.glob("dashboards/*.json"), *ROOT.glob("spaces/*/*.yaml")]
    assert files
    for path in files:
        used = set(re.findall(r"MEASURE\((?:\w+\.)?`?(\w+)`?\)", path.read_text(encoding="utf-8")))
        assert used <= MEASURES, f"{path.name}: {used - MEASURES}"


def test_every_measure_has_a_genie_question():
    benchmarks = (ROOT / "spaces/energia_no_mundo/benchmarks.yaml").read_text(encoding="utf-8")
    assert MEASURES - set(re.findall(r"MEASURE\((\w+)\)", benchmarks)) == set()


def test_no_private_data_in_the_repository():
    for path in [ROOT / "databricks.yml", *ROOT.glob("resources/*"), *ROOT.glob("dashboards/*"), *ROOT.glob("spaces/*/*")]:
        if path.is_file():
            text = path.read_text(encoding="utf-8")
            assert not re.search(r"cloud\.databricks\.com|@gmail\.com|warehouse_id: [0-9a-f]{16}|dapi[0-9a-f]{8}", text), path.name


def test_dashboard_widgets_point_to_datasets():
    for path in ROOT.glob("dashboards/*.json"):
        dashboard = json.loads(path.read_text(encoding="utf-8"))
        datasets = {d["name"] for d in dashboard["datasets"]}
        for page in dashboard["pages"]:
            for item in page["layout"]:
                for query in item["widget"].get("queries", []):
                    assert query["query"]["datasetName"] in datasets
