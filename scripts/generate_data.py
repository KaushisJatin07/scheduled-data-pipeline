import os
import random
import logging
from pathlib import Path
from decimal import Decimal
from datetime import datetime, timedelta, timezone

import psycopg2
from psycopg2.extras import execute_values
from dotenv import load_dotenv
from faker import Faker

BASE_DIR = Path(__file__).resolve().parent.parent
load_dotenv(BASE_DIR / ".env")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

fake = Faker("en_IN")
Faker.seed(42)
random.seed(42)

CUSTOMER_COUNT = 2000
PRODUCT_COUNT = 1000
ORDER_COUNT = 10000


def get_connection():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "127.0.0.1"),
        port=os.getenv("POSTGRES_PORT", "5433"),
        database=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        connect_timeout=10
    )


def generate_customers():
    cities = [
        "Delhi", "Gurgaon", "Noida", "Mumbai",
        "Pune", "Bangalore", "Jaipur", "Chandigarh"
    ]

    return [
        (
            fake.name(),
            f"customer{i}@example.com",
            random.choice(cities)
        )
        for i in range(1, CUSTOMER_COUNT + 1)
    ]


def generate_products():
    categories = [
        "Electronics",
        "Clothing",
        "Accessories",
        "Home Appliances",
        "Furniture",
        "Sports"
    ]

    products = []

    for i in range(1, PRODUCT_COUNT + 1):
        category = random.choice(categories)
        price = Decimal(random.randint(10000, 5000000)) / 100

        products.append(
            (f"{category} Product {i}", category, price)
        )

    return products


def generate_orders(customer_ids, products):
    orders = []
    now = datetime.now(timezone.utc)

    for _ in range(ORDER_COUNT):
        customer_id = random.choice(customer_ids)
        product_id, price = random.choice(products)

        quantity = random.randint(1, 10)

        order_date = now - timedelta(
            days=random.randint(0, 90),
            seconds=random.randint(0, 86399)
        )

        orders.append(
            (
                customer_id,
                product_id,
                quantity,
                price,
                order_date
            )
        )

    return orders


def main():
    conn = None

    try:
        conn = get_connection()

        logging.info("Connected to PostgreSQL")

        with conn.cursor() as cur:

            cur.execute("""
                TRUNCATE TABLE orders, customers, products
                RESTART IDENTITY
            """)

            logging.info("Existing test data cleared")

            customers = generate_customers()

            execute_values(
                cur,
                """
                INSERT INTO customers (name, email, city)
                VALUES %s
                """,
                customers
            )

            logging.info(
                "Inserted %d customers", len(customers)
            )

            products = generate_products()

            execute_values(
                cur,
                """
                INSERT INTO products
                (product_name, category, price)
                VALUES %s
                """,
                products
            )

            logging.info(
                "Inserted %d products", len(products)
            )

            cur.execute("""
                SELECT customer_id FROM customers
                ORDER BY customer_id
            """)

            customer_ids = [
                row[0] for row in cur.fetchall()
            ]

            cur.execute("""
                SELECT product_id, price FROM products
                ORDER BY product_id
            """)

            product_records = cur.fetchall()

            orders = generate_orders(
                customer_ids,
                product_records
            )

            execute_values(
                cur,
                """
                INSERT INTO orders
                (customer_id, product_id, quantity,
                 unit_price, order_date)
                VALUES %s
                """,
                orders
            )

            logging.info(
                "Inserted %d orders", len(orders)
            )

        conn.commit()

        logging.info(
            "Synthetic data generation completed successfully"
        )

    except Exception:
        if conn is not None:
            conn.rollback()

        logging.exception("Data generation failed")
        raise

    finally:
        if conn is not None:
            conn.close()
            logging.info("Database connection closed")


if __name__ == "__main__":
    main()
