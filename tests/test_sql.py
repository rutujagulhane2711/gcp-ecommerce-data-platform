import json
from pathlib import Path

import pytest
import sqlglot
from openapi_spec_validator import validate
import yaml

CATALOG = json.loads(Path("sql/catalog.json").read_text())


@pytest.mark.parametrize("key", sorted(key for key in CATALOG if "sql" in CATALOG[key]))
def test_all_view_definitions_parse_and_are_catalogued(key):
    metadata = CATALOG[key]
    query = (Path("sql") / metadata["sql"]).read_text().replace("${project}", "fixture-project")
    parsed = sqlglot.parse_one(query, read="bigquery")
    assert parsed.named_selects
    assert all("Owner" in column["description"] and "Classification" in column["description"]
               for column in metadata["schema"])


def test_openapi_is_valid():
    validate(yaml.safe_load(Path("services/orders.openapi.yaml").read_text()))
