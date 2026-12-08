import os
import argparse
import logging
from pathlib import Path
from datetime import date

import psycopg2
from psycopg2 import sql
from dotenv import load_dotenv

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

    output_file = output_dir / f"{table_name}.csv"
    temp_file = output_dir / f"{table_name}.csv.tmp"

    conn = None

    try:
        conn = get_connection()

        with conn.cursor() as cur:
            query = sql.SQL("""
                COPY (
                    SELECT * FROM {}
                    ORDER BY {}
                )
                TO STDOUT WITH CSV HEADER
            """).format(
                sql.Identifier(table_name),
                sql.Identifier(TABLES[table_name])
            )

            with temp_file.open(
                "w", encoding="utf-8", newline=""
            ) as file:
                cur.copy_expert(
                    query.as_string(conn), file
                )

        temp_file.replace(output_file)

        logging.info(
            "Imported %s into %s",
            table_name,
            output_file
        )

    except Exception:
        temp_file.unlink(missing_ok=True)
        logging.exception(
            "Import failed for %s", table_name
        )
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
