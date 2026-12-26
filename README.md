# Airbnb and Census Data Warehouse

An Airflow pipeline that loads Airbnb listings and Australian census data into Snowflake, models them as a star schema, and builds data marts for analysing the rental market in New South Wales.

## Pipeline

```mermaid
flowchart LR
    A[CSV files] --> B[(RAW)]
    B --> C[(STAGING)]
    C --> D[(DATAWAREHOUSE<br/>star schema)]
    D --> E[(DATAMART)]
    E --> F[CSV export to<br/>Google Cloud Storage]
```

One DAG, `airflow_snowflake_big_data`, runs nine tasks in order:

1. Truncate the existing tables
2. Create a raw table for each CSV, with column types inferred by pandas, and load it with `PUT` and `COPY INTO`
3. Copy raw tables to staging
4. Create the star schema tables
5. Load the listing and host dimensions
6. Build the fact table
7. Copy the finished tables to the warehouse schema
8. Build the data marts
9. Export the marts as CSV

## Data

- **Airbnb listings:** monthly files from May 2020 to April 2021
- **Census:** two 2016 census tables by local government area (LGA)
- **Mapping:** NSW LGA codes and suburbs

## Star schema

```mermaid
erDiagram
    LISTING_D ||--o{ AT3_F : ""
    HOSTING_D ||--o{ AT3_F : ""
    CENSUS_D ||--o{ AT3_F : ""
    LGA_CODE_D ||--o{ AT3_F : ""
    SUBURB_D ||--o{ AT3_F : ""
```

The fact table holds the price and scrape date for each listing, with keys to all five dimensions.

## Data marts

| Mart | Grain | Example metrics |
| --- | --- | --- |
| `dm_listing_neighbourhood` | Listing neighbourhood and month | Active listing rate, median price, superhost rate, month-on-month change |
| `dm_property_type` | Property type, room type, guest capacity and month | The same metrics, split by kind of property |
| `dm_host_neighbourhood` | Host neighbourhood and month | Distinct hosts, estimated revenue per host |

Sample exports are in [`Data Mart files/`](Data%20Mart%20files).

## Files

| File | Purpose |
| --- | --- |
| `dags.py` | DAG definition and load functions |
| `constants.py` | SQL for the dimension and fact loads |
| `CreatingDataWarehouse.sql` | Star schema tables |
| `data_mart_script.sql` | Data mart queries |
| `AdHocQueries.sql` | Analysis queries, such as revenue against mortgage repayments |
| `truncate_table.sql` | Resets tables before a run |

## Setup

The code was written for Airflow on Google Cloud, with source CSVs under `/home/airflow/gcs/dags/data/`.

- Set `ACCOUNT`, `USER`, `PASSWORD`, `ROLE`, `WAREHOUSE`, `DATABASE` and `SCHEMA` as environment variables
- Create an Airflow connection named `snowflake_conn_id`
- Create the `RAW`, `STAGING`, `DATAWAREHOUSE` and `DATAMART` schemas in a Snowflake database named `AT3`
- The DAG looks for the truncate script as `part0_truncate_table.sql`, so rename `truncate_table.sql` to match
- Change the export bucket in `export_datamart_table` to your own
