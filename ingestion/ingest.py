"""
Reads a CSV file and ingests it into an Apache Iceberg table via Apache Polaris,
authenticating with OAuth2 client credentials, using MinIO as storage.

Usage:
    python ingest.py --csv data/customers.csv --namespace sales --table customers
"""
import argparse
import os
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv
from pyiceberg.catalog import load_catalog

ROOT = Path(__file__).resolve().parent.parent
load_dotenv(ROOT / ".env")
load_dotenv(ROOT / "scripts" / ".principal-credentials.env")


def get_catalog():
    client_id = os.environ["POLARIS_CLIENT_ID"]
    client_secret = os.environ["POLARIS_CLIENT_SECRET"]
    warehouse = os.environ.get("POLARIS_CATALOG_NAME", "local_catalog")

    return load_catalog(
        "polaris",
        **{
            "uri": "http://localhost:8181/api/catalog",
            "warehouse": warehouse,
            "credential": f"{client_id}:{client_secret}",
            "scope": "PRINCIPAL_ROLE:ALL",
            "s3.endpoint": "http://localhost:9000",
            "s3.access-key-id": os.environ.get("MINIO_ROOT_USER", "admin"),
            "s3.secret-access-key": os.environ.get("MINIO_ROOT_PASSWORD", "password"),
            "s3.path-style-access": "true",
            # pyiceberg asks for vended credentials by default. The catalog is
            # configured with stsUnavailable=true (MinIO has no usable STS here),
            # so Polaris has nothing to vend and would reject the request with
            # "Credential vending was requested ... but no credentials are
            # available". We talk to MinIO with the static keys above instead.
            "header.X-Iceberg-Access-Delegation": "",
        },
    )


def ingest_csv(csv_path: str, namespace: str, table_name: str):
    catalog = get_catalog()

    if (namespace,) not in [ns for ns in catalog.list_namespaces()]:
        print(f"Creating namespace \'{namespace}\'...")
        catalog.create_namespace(namespace)

    df = pd.read_csv(csv_path)
    print(f"Read {len(df)} rows, {len(df.columns)} columns from {csv_path}")

    import pyarrow as pa
    arrow_table = pa.Table.from_pandas(df, preserve_index=False)

    table_id = f"{namespace}.{table_name}"
    if catalog.table_exists(table_id):
        print(f"Table {table_id} exists. Appending...")
        table = catalog.load_table(table_id)
        table.append(arrow_table)
    else:
        print(f"Creating table {table_id} from CSV schema...")
        table = catalog.create_table(table_id, schema=arrow_table.schema)
        table.append(arrow_table)

    print(f"Ingest complete. {table_id} now has {table.scan().to_arrow().num_rows} rows.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--csv", default=str(ROOT / "ingestion" / "data" / "customers.csv"))
    parser.add_argument("--namespace", default="sales")
    parser.add_argument("--table", default="customers")
    args = parser.parse_args()
    ingest_csv(args.csv, args.namespace, args.table)
