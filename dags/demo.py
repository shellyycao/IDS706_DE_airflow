from __future__ import annotations
import csv
from datetime import datetime, timedelta
from airflow import DAG
from airflow.sdk import task
from psycopg2 import Error as DatabaseError
from airflow.providers.postgres.hooks.postgres import PostgresHook
import os
import shutil
from faker import Faker

OUTPUT_DIR = "/opt/airflow/data"
TARGET_TABLE = 'ecommerce_data'

default_args = {
    "owner": "IDS706",
    "retries": 1,
    "retry_delay": timedelta(minutes=2)
}

with DAG(
    dag_id="ecommerce_pipeline",
    start_date=datetime(2025, 10, 1),
    schedule= "@once",
    catchup=False,
) as dag:

    @task()
    def fetch_sales(output_dir: str = OUTPUT_DIR, quantity=100) -> str:
        fake = Faker()
        data = []
        for i in range(quantity):
            data.append({
                "transaction_id": f"TXN{str(i+1).zfill(6)}",
                "customer_id": f"CUST{str(fake.random_int(min=1, max=100)).zfill(4)}",
                "product_category": fake.random_element(elements=('Electronics', 'Clothing', 'Home & Garden', 'Books', 'Sports')),
                "amount": round(fake.random.uniform(10.0, 500.0), 2),
                "quantity": fake.random_int(min=1, max=10),
                "transaction_date": fake.date_time_between(start_date='-60d', end_date='now').strftime('%Y-%m-%d %H:%M:%S'),
                "payment_method": fake.random_element(elements=('Credit Card', 'Debit Card', 'PayPal', 'Cash'))
            })

        filepath = os.path.join(output_dir, "sales.csv")

        with open(filepath, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=data[0].keys())
            writer.writeheader()
            writer.writerows(data)

        print(f"Data saved to {filepath}")

        return filepath

    @task()
    def fetch_customers(output_dir: str = OUTPUT_DIR, quantity=100) -> str:
        fake = Faker()
        data = []
        for i in range(quantity):
            data.append({
                "customer_id": f"CUST{str(i+1).zfill(4)}",
                "firstname": fake.first_name(),
                "lastname": fake.last_name(),
                "email": fake.email(),
                "phone": fake.phone_number(),
                "city": fake.city(),
                "country": fake.country()
        })

        filepath = os.path.join(output_dir, "customers.csv")
        os.makedirs(output_dir, exist_ok=True)

        with open(filepath, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=data[0].keys())
            writer.writeheader()
            writer.writerows(data)

        print(f"Customers data saved to {filepath}")
        return filepath

    @task()
    def merge_csvs(sales_path: str, customers_path: str, output_dir: str = OUTPUT_DIR) -> str:
        merged_path = os.path.join(output_dir, "merged_data.csv")

        with open(sales_path, newline="", encoding="utf-8") as f1, \
             open(customers_path, newline="", encoding="utf-8") as f2:

            sales_reader = list(csv.DictReader(f1))
            customers_reader = list(csv.DictReader(f2))

        merged_data = []
        for i in range(min(len(sales_reader), len(customers_reader))):
            sale = sales_reader[i]
            customer = customers_reader[i]
            merged_data.append({
                "transaction_id": sale["transaction_id"],
                "customer_id": sale["customer_id"],
                "amount": sale["amount"],
                "firstname": customer["firstname"],
                "lastname": customer["lastname"],
                "email": customer["email"]
            })

        with open(merged_path, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=merged_data[0].keys())
            writer.writeheader()
            writer.writerows(merged_data)

        print(f"Merged CSV saved to {merged_path}")
        return merged_path

    @task()
    def load_csv_to_pg(conn_id: str, csv_path: str, table: str = "ecommerce_data", append: bool = True) -> int:
        schema = "week8_demo"

        # Reading the csv file
        with open(csv_path, newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            fieldnames = reader.fieldnames
            rows = [tuple((r.get(col, "") or None) for col in fieldnames) for r in reader]

        if not rows:
            print("No rows found in CSV; nothing to insert.")
            return 0

        # Sql query preparations
        create_schema = f"CREATE SCHEMA IF NOT EXISTS {schema};"
        create_table = f"""
            CREATE TABLE IF NOT EXISTS {schema}.{table} (
                {', '.join([f'{col} TEXT' for col in fieldnames])}
            );
        """

        delete_rows = f"DELETE FROM {schema}.{table};" if not append else None

        insert_sql = f"""
            INSERT INTO {schema}.{table} ({', '.join(fieldnames)})
            VALUES ({', '.join(['%s' for _ in fieldnames])});
        """

        hook = PostgresHook(postgres_conn_id=conn_id)
        conn = hook.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(create_schema)
                cur.execute(create_table)

                if delete_rows:
                    cur.execute(delete_rows)
                    print(f"Cleared existing rows in {schema}.{table}")

                cur.executemany(insert_sql, rows)
                conn.commit()

            inserted = len(rows)
            print(f"Inserted {inserted} rows into {schema}.{table}")
            return inserted

        except DatabaseError as e:
            print(f"Database error: {e}")
            conn.rollback()
            return 0
        finally:
            conn.close()

    @task()
    def clear_folder(folder_path: str = "/opt/airflow/data") -> None:
        """
        Delete all files and subdirectories inside a folder.
        Keeps the folder itself.
        """

        if not os.path.exists(folder_path):
            print(f"Folder {folder_path} does not exist.")
            return

        for filename in os.listdir(folder_path):
            file_path = os.path.join(folder_path, filename)
            try:
                if os.path.isfile(file_path) or os.path.islink(file_path):
                    os.remove(file_path)
                    print(f"Removed file: {file_path}")
                elif os.path.isdir(file_path):
                    shutil.rmtree(file_path)
                    print(f"Removed directory: {file_path}")
            except Exception as e:
                print(f"Failed to delete {file_path}: {e}")

        print('Clean process completed!')

    sales_file = fetch_sales()
    customers_file = fetch_customers()
    merged_path = merge_csvs(sales_file, customers_file)

    load_to_database = load_csv_to_pg(
        conn_id="Postgres",
        csv_path=merged_path,
        table=TARGET_TABLE
        )

    clean_folder = clear_folder(folder_path=OUTPUT_DIR)

    load_to_database >> clean_folder