import argparse
import os
import random
import time
from uuid import uuid4

from dotenv import load_dotenv
import psycopg

load_dotenv()

HOST = os.environ.get("BIND_ADDR", "127.0.0.1")
PORT = os.environ.get("POSTGRES_PORT", "5432")
DB = os.environ["POSTGRES_DB"]
USER = os.environ["POSTGRES_USER"]
PASSWORD = os.environ["POSTGRES_PASSWORD"]

NAMES = ["Ana", "Bruno", "Carla", "Diego", "Elena", "Fabio", "Gabi", "Hugo"]
NEXT_STATUS = {
    "pending": "paid",
    "paid": "shipped",
    "shipped": "delivered",
}


def get_conn():
    return psycopg.connect(
        host=HOST, port=PORT, dbname=DB, user=USER, password=PASSWORD
    )


def run_batch(conn, batch_num: int) -> None:
    inserted_customers = 0
    inserted_orders = 0
    updated_orders = 0
    deleted_orders = 0

    with conn.cursor() as cur:
        n_customers = 3 if batch_num == 1 else 1
        for _ in range(n_customers):
            name = random.choice(NAMES)
            email = f"{name.lower()}.{uuid4().hex[:8]}@example.com"
            cur.execute(
                "INSERT INTO app.customers (name, email, tier) VALUES (%s, %s, %s)",
                (name, email, "standard"),
            )
            inserted_customers += 1

        cur.execute("SELECT customer_id FROM app.customers")
        customer_ids = [r[0] for r in cur.fetchall()]

        n_orders = 5 if batch_num == 1 else 3
        for _ in range(n_orders):
            cid = random.choice(customer_ids)
            amount = round(random.uniform(25.0, 500.0), 2)
            cur.execute(
                "INSERT INTO app.orders (customer_id, status, amount) VALUES (%s, %s, %s)",
                (cid, "pending", amount),
            )
            inserted_orders += 1

        if batch_num > 1:
            cur.execute(
                """
                SELECT order_id, status
                FROM app.orders
                WHERE status IN ('pending', 'paid', 'shipped')
                ORDER BY order_id
                LIMIT 2
                """
            )
            for order_id, status in cur.fetchall():
                cur.execute(
                    "UPDATE app.orders SET status = %s, updated_at = NOW() WHERE order_id = %s",
                    (NEXT_STATUS[status], order_id),
                )
                updated_orders += 1

            cur.execute(
                """
                UPDATE app.customers
                SET tier = CASE tier WHEN 'standard' THEN 'silver' ELSE 'gold' END,
                    updated_at = NOW()
                WHERE customer_id = (
                    SELECT customer_id FROM app.customers ORDER BY updated_at ASC LIMIT 1
                )
                """
            )

            cur.execute(
                """
                DELETE FROM app.orders
                WHERE order_id = (
                    SELECT order_id FROM app.orders ORDER BY order_id DESC LIMIT 1
                )
                """
            )
            deleted_orders = cur.rowcount

    conn.commit()
    print(
        f"batch={batch_num} ins_cust={inserted_customers} ins_ord={inserted_orders} "
        f"upd_ord={updated_orders} del_ord={deleted_orders}"
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--batches", type=int, default=3)
    parser.add_argument("--interval", type=float, default=5.0)
    parser.add_argument("--continuous", action="store_true")
    args = parser.parse_args()

    batch = 0
    with get_conn() as conn:
        try:
            while True:
                batch += 1
                run_batch(conn, batch)
                if not args.continuous and batch >= args.batches:
                    break
                time.sleep(args.interval)
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()
