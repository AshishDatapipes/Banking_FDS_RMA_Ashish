import os
import sys
from pathlib import Path
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
load_dotenv(ROOT / ".env")

required = [
    "POLARIS_ROOT_CLIENT_ID",
    "POLARIS_ROOT_CLIENT_SECRET",
    "RUSTFS_ACCESS_KEY",
    "RUSTFS_SECRET_KEY",
]

missing = [key for key in required if not os.getenv(key)]
if missing:
    raise RuntimeError("Missing required environment variables: " + ", ".join(missing))

def sql_literal(value):
    return value.replace("'", "''")

replacements = {
    "{{POLARIS_CREDENTIAL}}": sql_literal(
        os.environ["POLARIS_ROOT_CLIENT_ID"] + ":" +
        os.environ["POLARIS_ROOT_CLIENT_SECRET"]
    ),
    "{{RUSTFS_ACCESS_KEY}}": sql_literal(os.environ["RUSTFS_ACCESS_KEY"]),
    "{{RUSTFS_SECRET_KEY}}": sql_literal(os.environ["RUSTFS_SECRET_KEY"]),
}

template = ROOT / "flink/sql/catalog_init.sql.template"
output = Path(sys.argv[1]) if len(sys.argv) > 1 else None

if output is None:
    raise SystemExit("Usage: render_flink_catalog.py <output-file>")

sql = template.read_text()

required_sql = [
    "CREATE CATALOG rma_polaris",
    "{{POLARIS_CREDENTIAL}}",
    "{{RUSTFS_ACCESS_KEY}}",
    "{{RUSTFS_SECRET_KEY}}",
]
missing_sql = [item for item in required_sql if item not in sql]
if missing_sql:
    raise RuntimeError("Invalid catalog template; missing required elements")

for placeholder, value in replacements.items():
    sql = sql.replace(placeholder, value)

if "{{" in sql or "}}" in sql:
    raise RuntimeError("Unresolved template placeholders")

output.parent.mkdir(parents=True, exist_ok=True)
output.write_text(sql)
output.chmod(0o600)

print("Catalog SQL rendered successfully.")
print("Output permissions: 600")
print("Credential values were not displayed.")
