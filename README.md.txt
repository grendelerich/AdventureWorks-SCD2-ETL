AdventureWorks SCD Type 2 ETL Project

Project Overview

This project implements an automated ETL pipeline using Apache Airflow, SQL Server, and PostgreSQL.

It uses AdventureWorks data to demonstrate Slowly Changing Dimension (SCD) Type 2 for product price changes while maintaining historical records.

Technologies Used

- PostgreSQL
- Microsoft SQL Server
- Apache Airflow
- Python
- SQL

Project Architecture

SQL Server → Apache Airflow → PostgreSQL

ETL Workflow

1. Extract product, customer, territory, and sales data from SQL Server.
2. Load extracted data into PostgreSQL staging tables.
3. Apply SCD Type 2 to the product dimension.
4. Apply SCD Type 1 to customer and sales territory dimensions.
5. Load the date dimension.
6. Load sales records into the fact table using the appropriate dimension keys.

Repository Structure

AdventureWorks-SCD2-ETL/
|--dags/
│   |--adventureworks_full_etl.py
│
|-- sql/
│   |-- 01_create_schemas.sql
│   |-- 02_create_staging_tables.sql
│   |-- 03_create_dimension_tables.sql
│   |-- 04_create_fact_table.sql
│   |-- 05_validation_queries.sql
│
|-- README.md


Database Tables

Staging Tables
- product_raw
- customer_raw
- territory_raw
- sales_raw

Dimension Tables
- dim_product
- dim_customer
- dim_sales_territory
- dim_date

Fact Table
- fact_sales

SCD Implementation

- SCD Type 2: Maintains historical product price records by expiring old versions and inserting new versions when prices change.
- SCD Type 1: Updates existing customer and territory records without maintaining previous versions.

Execution

The ETL pipeline is executed through the Apache Airflow DAG named adventureworks_full_etl.

Airflow connections are configured separately for SQL Server and PostgreSQL.

