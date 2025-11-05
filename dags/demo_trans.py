from __future__ import annotations
import csv
from datetime import datetime, timedelta
from airflow import DAG
from airflow.sdk import task
from airflow.utils.task_group import TaskGroup
from psycopg2 import Error as DatabaseError
from airflow.providers.postgres.hooks.postgres import PostgresHook
import os
import shutil
from faker import Faker

OUTPUT_DIR = "/opt/airflow/data"
TARGET_TABLE = 'ecommerce_data1'

default_args = {
    "owner": "IDS706",
    "retries": 1,
    "retry_delay": timedelta(minutes=2)
}

with DAG(
    dag_id="ecommerce_pipeline1",
    start_date=datetime(2025, 10, 1),
    schedule="@daily",  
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

    
    with TaskGroup("transform_data", tooltip="Transform sales and customer data") as transform_group:
        
        @task()
        def transform_sales(sales_path: str, output_dir: str = OUTPUT_DIR) -> str:
            """Apply transformations to sales data"""
            with open(sales_path, newline="", encoding="utf-8") as f:
                reader = list(csv.DictReader(f))
            
            transformed_data = []
            for row in reader:
                amount = float(row['amount'])
                quantity = int(row['quantity'])
                
                
                total_revenue = round(amount * quantity, 2)
                
                
                discount = round(amount * 0.10, 2) if amount > 200 else 0
                
             
                net_amount = round(amount - discount, 2)
                
                
                trans_date = datetime.strptime(row['transaction_date'], '%Y-%m-%d %H:%M:%S')
                
                transformed_data.append({
                    "transaction_id": row['transaction_id'],
                    "customer_id": row['customer_id'],
                    "product_category": row['product_category'],
                    "amount": amount,
                    "quantity": quantity,
                    "total_revenue": total_revenue,
                    "discount": discount,
                    "net_amount": net_amount,
                    "transaction_date": row['transaction_date'],
                    "transaction_year": trans_date.year,
                    "transaction_month": trans_date.month,
                    "transaction_day": trans_date.day,
                    "payment_method": row['payment_method']
                })
            
            filepath = os.path.join(output_dir, "sales_transformed.csv")
            
            with open(filepath, "w", newline="", encoding="utf-8") as f:
                if transformed_data:
                    writer = csv.DictWriter(f, fieldnames=transformed_data[0].keys())
                    writer.writeheader()
                    writer.writerows(transformed_data)
            
            print(f"Transformed sales data saved to {filepath}")
            return filepath
        
        @task()
        def transform_customers(customers_path: str, output_dir: str = OUTPUT_DIR) -> str:
            """Apply transformations to customer data"""
            with open(customers_path, newline="", encoding="utf-8") as f:
                reader = list(csv.DictReader(f))
            
            transformed_data = []
            for row in reader:
              
                full_name = f"{row['firstname']} {row['lastname']}"
                
                
                country_standardized = row['country'].upper()
                
                
                email_domain = row['email'].split('@')[1] if '@' in row['email'] else ''
                
              
                customer_num = int(row['customer_id'].replace('CUST', ''))
                if customer_num <= 30:
                    segment = 'Premium'
                elif customer_num <= 70:
                    segment = 'Standard'
                else:
                    segment = 'Basic'
                
                transformed_data.append({
                    "customer_id": row['customer_id'],
                    "firstname": row['firstname'],
                    "lastname": row['lastname'],
                    "full_name": full_name,
                    "email": row['email'],
                    "email_domain": email_domain,
                    "phone": row['phone'],
                    "city": row['city'],
                    "country": country_standardized,
                    "customer_segment": segment
                })
            
            filepath = os.path.join(output_dir, "customers_transformed.csv")
            
            with open(filepath, "w", newline="", encoding="utf-8") as f:
                if transformed_data:
                    writer = csv.DictWriter(f, fieldnames=transformed_data[0].keys())
                    writer.writeheader()
                    writer.writerows(transformed_data)
            
            print(f"Transformed customer data saved to {filepath}")
            return filepath

        sales_transformed = transform_sales(sales_path="{{ ti.xcom_pull(task_ids='fetch_sales') }}")
        customers_transformed = transform_customers(customers_path="{{ ti.xcom_pull(task_ids='fetch_customers') }}")

    
    @task()
    def merge_csvs(sales_path: str, customers_path: str, output_dir: str = OUTPUT_DIR) -> str:
        merged_path = os.path.join(output_dir, "merged_data.csv")

        with open(sales_path, newline="", encoding="utf-8") as f1, \
             open(customers_path, newline="", encoding="utf-8") as f2:

            sales_reader = list(csv.DictReader(f1))
            customers_reader = list(csv.DictReader(f2))

        # Create customer lookup dictionary
        customer_dict = {row['customer_id']: row for row in customers_reader}

        merged_data = []
        for sale in sales_reader:
            customer_id = sale['customer_id']
            customer = customer_dict.get(customer_id, {})
            
            merged_data.append({
                "transaction_id": sale["transaction_id"],
                "customer_id": customer_id,
                "product_category": sale["product_category"],
                "amount": sale["amount"],
                "quantity": sale["quantity"],
                "total_revenue": sale["total_revenue"],
                "net_amount": sale["net_amount"],
                "discount": sale["discount"],
                "transaction_date": sale["transaction_date"],
                "payment_method": sale["payment_method"],
                "full_name": customer.get("full_name", ""),
                "email": customer.get("email", ""),
                "city": customer.get("city", ""),
                "country": customer.get("country", ""),
                "customer_segment": customer.get("customer_segment", "Unknown")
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


    
    with TaskGroup("analyze_data", tooltip="Analyze data from PostgreSQL") as analysis_group:
        
        @task()
        def analyze_revenue_by_category(conn_id: str) -> None:
            """Analysis 1: Revenue by product category"""
            schema = "week8_demo"
            table = TARGET_TABLE
            
            hook = PostgresHook(postgres_conn_id=conn_id)
            conn = hook.get_conn()
            
            try:
                with conn.cursor() as cur:
                    query = f"""
                        SELECT 
                            product_category,
                            COUNT(*) as transaction_count,
                            SUM(CAST(total_revenue AS FLOAT)) as total_revenue,
                            AVG(CAST(net_amount AS FLOAT)) as avg_transaction_value
                        FROM {schema}.{table}
                        GROUP BY product_category
                        ORDER BY total_revenue DESC;
                    """
                    cur.execute(query)
                    results = cur.fetchall()
                    
                    print("\n========== REVENUE BY CATEGORY ==========")
                    print(f"{'Category':<20} {'Transactions':<15} {'Total Revenue':<15} {'Avg Value':<15}")
                    print("-" * 65)
                    for row in results:
                        print(f"{row[0]:<20} {row[1]:<15} ${row[2]:<14.2f} ${row[3]:<14.2f}")
                    print("=" * 65)
                    
            except DatabaseError as e:
                print(f"Analysis error: {e}")
            finally:
                conn.close()
        
        @task()
        def analyze_customer_segments(conn_id: str) -> None:
            """Analysis 2: Performance by customer segment"""
            schema = "week8_demo"
            table = TARGET_TABLE
            
            hook = PostgresHook(postgres_conn_id=conn_id)
            conn = hook.get_conn()
            
            try:
                with conn.cursor() as cur:
                    query = f"""
                        SELECT 
                            customer_segment,
                            COUNT(DISTINCT customer_id) as customer_count,
                            SUM(CAST(total_revenue AS FLOAT)) as total_revenue,
                            AVG(CAST(net_amount AS FLOAT)) as avg_order_value
                        FROM {schema}.{table}
                        GROUP BY customer_segment
                        ORDER BY total_revenue DESC;
                    """
                    cur.execute(query)
                    results = cur.fetchall()
                    
                    print("\n========== CUSTOMER SEGMENT ANALYSIS ==========")
                    print(f"{'Segment':<15} {'Customers':<12} {'Total Revenue':<15} {'Avg Order Value':<15}")
                    print("-" * 65)
                    for row in results:
                        print(f"{row[0]:<15} {row[1]:<12} ${row[2]:<14.2f} ${row[3]:<14.2f}")
                    print("=" * 65)
                    
            except DatabaseError as e:
                print(f"Analysis error: {e}")
            finally:
                conn.close()
        
        @task()
        def train_simple_model(conn_id: str) -> None:
            """Analysis 3: Simple ML model - Customer value prediction"""
            schema = "week8_demo"
            table = TARGET_TABLE
            
            hook = PostgresHook(postgres_conn_id=conn_id)
            conn = hook.get_conn()
            
            try:
                with conn.cursor() as cur:
        
                    query = f"""
                        SELECT 
                            customer_id,
                            customer_segment,
                            COUNT(*) as purchase_count,
                            SUM(CAST(total_revenue AS FLOAT)) as total_spent,
                            AVG(CAST(quantity AS INT)) as avg_quantity
                        FROM {schema}.{table}
                        GROUP BY customer_id, customer_segment
                        HAVING COUNT(*) > 0;
                    """
                    cur.execute(query)
                    results = cur.fetchall()
                    
          
                    high_value = []
                    medium_value = []
                    low_value = []
                    
                    for row in results:
                        customer_id, segment, purchases, total_spent, avg_qty = row
                      
                        if total_spent > 1000 and purchases >= 3:
                            high_value.append((customer_id, segment, total_spent, purchases))
                        elif total_spent > 500 or purchases >= 2:
                            medium_value.append((customer_id, segment, total_spent, purchases))
                        else:
                            low_value.append((customer_id, segment, total_spent, purchases))
                    
                    print("\n========== CUSTOMER VALUE MODEL RESULTS ==========")
                    print(f"\nHigh Value Customers: {len(high_value)}")
                    print(f"Medium Value Customers: {len(medium_value)}")
                    print(f"Low Value Customers: {len(low_value)}")
                    
                    print("\n--- Top 5 High Value Customers ---")
                    for i, (cust_id, seg, spent, purch) in enumerate(sorted(high_value, key=lambda x: x[2], reverse=True)[:5], 1):
                        print(f"{i}. {cust_id} ({seg}) - ${spent:.2f} spent, {purch} purchases")
                    
                    print("=" * 50)
                    
            except DatabaseError as e:
                print(f"ML model error: {e}")
            finally:
                conn.close()
        
      
        revenue_analysis = analyze_revenue_by_category(conn_id="Postgres")
        segment_analysis = analyze_customer_segments(conn_id="Postgres")
        ml_model = train_simple_model(conn_id="Postgres")

    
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
   
    merged_path = merge_csvs(
        sales_path="{{ ti.xcom_pull(task_ids='transform_data.transform_sales') }}",
        customers_path="{{ ti.xcom_pull(task_ids='transform_data.transform_customers') }}"
    )
    
    load_to_database = load_csv_to_pg(
        conn_id="Postgres",
        csv_path=merged_path,
        table=TARGET_TABLE
    )
    
    
  
    clean_folder = clear_folder(folder_path=OUTPUT_DIR)
    
  
    [sales_file, customers_file] >> transform_group >> merged_path >> load_to_database >> analysis_group >> clean_folder