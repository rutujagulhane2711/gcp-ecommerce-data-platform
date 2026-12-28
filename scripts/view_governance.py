"""Render BigQuery view DDL with column descriptions from the shared catalogue."""
import argparse
import json
from pathlib import Path

parser = argparse.ArgumentParser()
parser.add_argument("project")
args = parser.parse_args()
root = Path(__file__).resolve().parents[1]
catalog = json.loads((root / "sql/catalog.json").read_text())
views = sorted((view for view in catalog.values() if "sql" in view), key=lambda view: view["dataset"])
for view in views:
    name = f"{args.project}.{view['dataset']}.{view['table']}"
    columns = ",\n  ".join(f"{column['name']} OPTIONS(description={json.dumps(column['description'])})"
                           for column in view["schema"])
    query = (root / "sql" / view["sql"]).read_text().strip().replace("${project}", args.project)
    description = json.dumps(f"Grain {view['grain']}. Column governance is versioned in sql/catalog.json.")
    labels = f'labels=[("owner",{json.dumps(view["owner"])}),("classification",{json.dumps(view["classification"])})]'
    print(f"CREATE OR REPLACE VIEW `{name}` (\n  {columns}\n)\n"
          f"OPTIONS(description={description},{labels}) AS\n{query};\n")
