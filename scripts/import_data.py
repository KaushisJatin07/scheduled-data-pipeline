import os
import argparse
import logging
from pathlib import Path
from datetime import date

import psycopg2
from psycopg2 import sql
from dotenv import load_dotenv
import pyarrow as pa
import pyarrow.parquet as pq

BASE_DIR = Path(__file__).resolve().parent.parent
load_dotenv(BASE_DIR / ".env")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

TABLES = {
    "customers": "customer_id",
    "products": "product_id",
    "orders": "order_id"
}


def get_connection():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "127.0.0.1"),
        port=os.getenv("POSTGRES_PORT", "5433"),
        database=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        connect_timeout=10
    )


def import_table(table_name, batch_date):

    output_dir = (
        BASE_DIR / "data" / "raw"
        / f"batch_date={batch_date}"
    )

    output_dir.mkdir(parents=True, exist_ok=True)

    output_file = output_dir / f"{table_name}.parquet"
    temp_file = output_dir / f"{table_name}.parquet.tmp"

    conn = None

    try:
        conn = get_connection()

        with conn.cursor() as cur:

            query = sql.SQL(
                "SELECT * FROM {} ORDER BY {}"
            ).format(
                sql.Identifier(table_name),
                sql.Identifier(TABLES[table_name])
            )

            cur.execute(query)

            columns = [
                desc[0] for desc in cur.description
            ]

            rows = cur.fetchall()

            records = [
                dict(zip(columns, row))
                for row in rows
            ]

            arrow_table = pa.Table.from_pylist(records)

            pq.write_table(
                arrow_table,
                str(temp_file),
                compression="snappy"
            )

        temp_file.replace(output_file)

        logging.info(
            "Imported %s: %d rows into %s",
            table_name,
            len(rows),
            output_file
        )

    except Exception:
        temp_file.unlink(missing_ok=True)
        logging.exception("Import failed for %s", table_name)
        raise

    finally:
        if conn is not None:
            conn.close()


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--batch-date",
        required=True,
        type=date.fromisoformat
    )

    parser.add_argument(
        "--table",
        required=True,
        choices=[*TABLES, "all"]
    )

    args = parser.parse_args()

    tables = (
        TABLES if args.table == "all"
        else [args.table]
    )

    for table in tables:
        import_table(table, args.batch_date)

    logging.info("Import completed successfully")


if __name__ == "__main__":
    main()
