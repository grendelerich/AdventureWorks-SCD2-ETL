from datetime import datetime
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.microsoft.mssql.hooks.mssql import MsSqlHook
from airflow.providers.postgres.hooks.postgres import PostgresHook


def extract_product():
    source_hook = MsSqlHook(mssql_conn_id="sqlserver_aw")
    source_conn = source_hook.get_conn()
    source_cursor = source_conn.cursor()
    target_hook = PostgresHook(postgres_conn_id="postgres_dw")
    target_conn = target_hook.get_conn()
    target_cursor = target_conn.cursor()

    source_cursor.execute("""
        SELECT ProductID, Name, ProductNumber, ListPrice
        FROM Production.Product;
    """)
    products = source_cursor.fetchall()

    target_cursor.execute("TRUNCATE TABLE stg.product_raw;")
    target_cursor.executemany("""
        INSERT INTO stg.product_raw
        (product_id, product_name, product_number, list_price)
        VALUES (%s, %s, %s, %s);
    """, products)

    target_conn.commit()
    print(f"Loaded {len(products)} products.")

    source_cursor.close()
    source_conn.close()
    target_cursor.close()
    target_conn.close()


def extract_customer():
    source_hook = MsSqlHook(mssql_conn_id="sqlserver_aw")
    source_conn = source_hook.get_conn()
    source_cursor = source_conn.cursor()
    target_hook = PostgresHook(postgres_conn_id="postgres_dw")
    target_conn = target_hook.get_conn()
    target_cursor = target_conn.cursor()

    source_cursor.execute("""
        SELECT
            c.CustomerID,
            c.PersonID,
            p.FirstName,
            p.MiddleName,
            p.LastName,
            c.TerritoryID
        FROM Sales.Customer c
        LEFT JOIN Person.Person p
            ON c.PersonID = p.BusinessEntityID;
    """)
    customers = source_cursor.fetchall()

    target_cursor.execute("TRUNCATE TABLE stg.customer_raw;")
    target_cursor.executemany("""
        INSERT INTO stg.customer_raw
        (customer_id, person_id, first_name, middle_name,
         last_name, territory_id)
        VALUES (%s, %s, %s, %s, %s, %s);
    """, customers)

    target_conn.commit()
    print(f"Loaded {len(customers)} customers.")

    source_cursor.close()
    source_conn.close()
    target_cursor.close()
    target_conn.close()


def extract_territory():
    source_hook = MsSqlHook(mssql_conn_id="sqlserver_aw")
    source_conn = source_hook.get_conn()
    source_cursor = source_conn.cursor()
    target_hook = PostgresHook(postgres_conn_id="postgres_dw")
    target_conn = target_hook.get_conn()
    target_cursor = target_conn.cursor()

    source_cursor.execute("""
        SELECT TerritoryID, Name, CountryRegionCode, [Group]
        FROM Sales.SalesTerritory;
    """)
    territories = source_cursor.fetchall()

    target_cursor.execute("TRUNCATE TABLE stg.territory_raw;")
    target_cursor.executemany("""
        INSERT INTO stg.territory_raw
        (territory_id, territory_name, country_region_code,
         territory_group)
        VALUES (%s, %s, %s, %s);
    """, territories)

    target_conn.commit()
    print(f"Loaded {len(territories)} territories.")

    source_cursor.close()
    source_conn.close()
    target_cursor.close()
    target_conn.close()


def extract_sales_fact():
    source_hook = MsSqlHook(mssql_conn_id="sqlserver_aw")
    source_conn = source_hook.get_conn()
    source_cursor = source_conn.cursor()
    target_hook = PostgresHook(postgres_conn_id="postgres_dw")
    target_conn = target_hook.get_conn()
    target_cursor = target_conn.cursor()

    source_cursor.execute("""
        SELECT
            h.SalesOrderID,
            d.SalesOrderDetailID,
            h.OrderDate,
            h.CustomerID,
            h.TerritoryID,
            d.ProductID,
            d.OrderQty,
            d.UnitPrice,
            d.LineTotal
        FROM Sales.SalesOrderHeader h
        INNER JOIN Sales.SalesOrderDetail d
            ON h.SalesOrderID = d.SalesOrderID;
    """)
    sales = source_cursor.fetchall()

    target_cursor.execute("TRUNCATE TABLE stg.sales_raw;")
    target_cursor.executemany("""
        INSERT INTO stg.sales_raw
        (
            sales_order_id,
            sales_order_detail_id,
            order_date,
            customer_id,
            territory_id,
            product_id,
            order_qty,
            unit_price,
            line_total
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s);
    """, sales)

    target_conn.commit()
    print(f"Loaded {len(sales)} sales records.")

    source_cursor.close()
    source_conn.close()
    target_cursor.close()
    target_conn.close()


def load_dim_product():
    target_hook = PostgresHook(postgres_conn_id="postgres_dw")
    conn = target_hook.get_conn()
    cursor = conn.cursor()

    try:
        cursor.execute("""
            SELECT CASE
                WHEN EXISTS (
                    SELECT 1
                    FROM dim_product
                )
                THEN COALESCE(
                    (
                        SELECT MIN(sr.order_date)::date::timestamp
                        FROM stg.sales_raw sr
                        LEFT JOIN fact_sales fs
                            ON fs.sales_order_detail_id =
                               sr.sales_order_detail_id
                        WHERE fs.sales_order_detail_id IS NULL
                    ),
                    CURRENT_TIMESTAMP
                )
                ELSE (
                    SELECT MIN(order_date)::date - INTERVAL '1 day'
                    FROM stg.sales_raw
                    WHERE order_date IS NOT NULL
                )
            END;
        """)

        effective_date = cursor.fetchone()[0]

        if effective_date is None:
            raise ValueError("Could not determine the product effective date.")

        cursor.execute("""
            UPDATE dim_product dp
            SET
                valid_to = %s,
                is_current = FALSE
            FROM stg.product_raw sr
            WHERE dp.product_id = sr.product_id
              AND dp.is_current = TRUE
              AND dp.list_price IS DISTINCT FROM sr.list_price;
        """, (effective_date,))

        expired = cursor.rowcount

        cursor.execute("""
            INSERT INTO dim_product
            (
                product_id,
                product_name,
                product_number,
                list_price,
                valid_from,
                valid_to,
                is_current
            )
            SELECT
                sr.product_id,
                sr.product_name,
                sr.product_number,
                sr.list_price,
                %s,
                NULL,
                TRUE
            FROM stg.product_raw sr
            WHERE NOT EXISTS (
                SELECT 1
                FROM dim_product dp
                WHERE dp.product_id = sr.product_id
                  AND dp.is_current = TRUE
            )
            OR EXISTS (
                SELECT 1
                FROM dim_product dp
                WHERE dp.product_id = sr.product_id
                  AND dp.is_current = TRUE
                  AND dp.list_price IS DISTINCT FROM sr.list_price
            );
        """, (effective_date,))

        inserted = cursor.rowcount

        conn.commit()

        print(f"Product effective date: {effective_date}")
        print(f"Expired product records: {expired}")
        print(f"Inserted product records: {inserted}")

    except Exception:
        conn.rollback()
        raise
    finally:
        cursor.close()
        conn.close()


def load_dim_customer():
    target_hook = PostgresHook(postgres_conn_id="postgres_dw")
    conn = target_hook.get_conn()
    cursor = conn.cursor()

    try:
        cursor.execute("""
            INSERT INTO dim_customer
            (
                customer_id,
                person_id,
                first_name,
                middle_name,
                last_name,
                full_name,
                territory_id
            )
            SELECT
                customer_id,
                person_id,
                first_name,
                middle_name,
                last_name,
                CONCAT_WS(' ', first_name, middle_name, last_name),
                territory_id
            FROM stg.customer_raw
            ON CONFLICT (customer_id)
            DO UPDATE SET
                person_id = EXCLUDED.person_id,
                first_name = EXCLUDED.first_name,
                middle_name = EXCLUDED.middle_name,
                last_name = EXCLUDED.last_name,
                full_name = EXCLUDED.full_name,
                territory_id = EXCLUDED.territory_id;
        """)

        affected = cursor.rowcount
        conn.commit()
        print(f"Customer records inserted or updated: {affected}")

    except Exception:
        conn.rollback()
        raise
    finally:
        cursor.close()
        conn.close()


def load_dim_territory():
    target_hook = PostgresHook(postgres_conn_id="postgres_dw")
    conn = target_hook.get_conn()
    cursor = conn.cursor()

    try:
        cursor.execute("""
            INSERT INTO dim_sales_territory
            (
                territory_id,
                territory_name,
                country_region_code,
                territory_group
            )
            SELECT
                territory_id,
                territory_name,
                country_region_code,
                territory_group
            FROM stg.territory_raw
            ON CONFLICT (territory_id)
            DO UPDATE SET
                territory_name = EXCLUDED.territory_name,
                country_region_code = EXCLUDED.country_region_code,
                territory_group = EXCLUDED.territory_group;
        """)

        affected = cursor.rowcount

        cursor.execute("""
            INSERT INTO dim_sales_territory
            (
                territory_id,
                territory_name,
                country_region_code,
                territory_group
            )
            VALUES (-1, 'Unknown', 'N/A', 'Unknown')
            ON CONFLICT (territory_id) DO NOTHING;
        """)

        conn.commit()
        print(f"Territory records inserted or updated: {affected}")

    except Exception:
        conn.rollback()
        raise
    finally:
        cursor.close()
        conn.close()


def load_dim_date():
    target_hook = PostgresHook(postgres_conn_id="postgres_dw")
    conn = target_hook.get_conn()
    cursor = conn.cursor()

    try:
        cursor.execute("""
            INSERT INTO dim_date
            (
                date_key,
                full_date,
                day_number,
                month_number,
                month_name,
                quarter_number,
                year_number,
                day_name
            )
            SELECT DISTINCT
                TO_CHAR(order_date::date, 'YYYYMMDD')::INT,
                order_date::date,
                EXTRACT(DAY FROM order_date)::INT,
                EXTRACT(MONTH FROM order_date)::INT,
                TO_CHAR(order_date, 'FMMonth'),
                EXTRACT(QUARTER FROM order_date)::INT,
                EXTRACT(YEAR FROM order_date)::INT,
                TO_CHAR(order_date, 'FMDay')
            FROM stg.sales_raw
            WHERE order_date IS NOT NULL
            ON CONFLICT (full_date) DO NOTHING;
        """)

        inserted = cursor.rowcount
        conn.commit()
        print(f"Date records inserted: {inserted}")

    except Exception:
        conn.rollback()
        raise
    finally:
        cursor.close()
        conn.close()


def load_fact_sales():
    target_hook = PostgresHook(postgres_conn_id="postgres_dw")
    conn = target_hook.get_conn()
    cursor = conn.cursor()

    try:
        cursor.execute("""
            INSERT INTO fact_sales
            (
                sales_order_id,
                sales_order_detail_id,
                date_key,
                product_key,
                customer_key,
                territory_key,
                order_qty,
                unit_price,
                line_total
            )
            SELECT
                sr.sales_order_id,
                sr.sales_order_detail_id,
                dd.date_key,
                dp.product_key,
                dc.customer_key,
                dst.territory_key,
                sr.order_qty,
                sr.unit_price,
                sr.line_total
            FROM stg.sales_raw sr
            INNER JOIN dim_date dd
                ON dd.full_date = sr.order_date::date
            INNER JOIN dim_product dp
                ON dp.product_id = sr.product_id
                AND dp.valid_from <= sr.order_date
                AND (
                    dp.valid_to IS NULL
                    OR sr.order_date < dp.valid_to
                )
            INNER JOIN dim_customer dc
                ON dc.customer_id = sr.customer_id
            INNER JOIN dim_sales_territory dst
                ON dst.territory_id = COALESCE(sr.territory_id, -1)
            WHERE sr.order_date IS NOT NULL
            ON CONFLICT (sales_order_detail_id) DO NOTHING;
        """)

        inserted = cursor.rowcount
        conn.commit()
        print(f"Sales records inserted: {inserted}")

    except Exception:
        conn.rollback()
        raise
    finally:
        cursor.close()
        conn.close()


with DAG(
    dag_id="adventureworks_full_etl",
    start_date=datetime(2026, 12, 14),
    schedule=None,
    catchup=False,
    tags=["AdventureWorks", "ETL"],
) as dag:

    extract_product_task = PythonOperator(
        task_id="extract_product",
        python_callable=extract_product,
    )

    extract_customer_task = PythonOperator(
        task_id="extract_customer",
        python_callable=extract_customer,
    )

    extract_territory_task = PythonOperator(
        task_id="extract_territory",
        python_callable=extract_territory,
    )

    extract_sales_fact_task = PythonOperator(
        task_id="extract_sales_fact",
        python_callable=extract_sales_fact,
    )

    load_dim_product_task = PythonOperator(
        task_id="load_dim_product",
        python_callable=load_dim_product,
    )

    load_dim_customer_task = PythonOperator(
        task_id="load_dim_customer",
        python_callable=load_dim_customer,
    )

    load_dim_territory_task = PythonOperator(
        task_id="load_dim_territory",
        python_callable=load_dim_territory,
    )

    load_dim_date_task = PythonOperator(
        task_id="load_dim_date",
        python_callable=load_dim_date,
    )

    load_fact_sales_task = PythonOperator(
        task_id="load_fact_sales",
        python_callable=load_fact_sales,
    )

    (
        extract_product_task
        >> extract_customer_task
        >> extract_territory_task
        >> extract_sales_fact_task
        >> load_dim_product_task
        >> load_dim_customer_task
        >> load_dim_territory_task
        >> load_dim_date_task
        >> load_fact_sales_task
    )
