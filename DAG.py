from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.http.hooks.http import HttpHook
from airflow.utils import timezone

from datetime import timedelta
from sqlalchemy import text
import pandas as pd
from elasticsearch import helpers, Elasticsearch

default_args = {
    "owner": "ghozie",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="Postgres_Ghozie",
    description="CSV besar -> Postgres -> Clean -> Elasticsearch",
    start_date=timezone.datetime(2024, 11, 1),
    schedule_interval="10-30/10 9 * * 6",
    catchup=False,
    default_args=default_args,
    tags=["postgres", "elasticsearch"],
) as dag:

    start_task = BashOperator(
        task_id="start_pipeline",
        bash_command='echo "Memulai pipeline ETL..."'
    )

    def csv_to_postgres():
        '''
        Fungsi untuk mengambil data CSV dan transger ke postgres
        '''
        file_path = "/opt/airflow/dags/P2M3_Ghozie_Ikhsan_Fairuz_data_raw.csv"

        pg_hook = PostgresHook(postgres_conn_id="postgres_ghozie")

        create_sql = """
        DROP TABLE IF EXISTS public.projek_m3;
        CREATE TABLE public.projek_m3 (
            area_type TEXT,
            area_name TEXT,
            year INTEGER,
            time_period TEXT,
            ownership TEXT,
            naics_level TEXT,
            naics_code TEXT,
            industry_name TEXT,
            establishments INTEGER,
            avg_monthly_employment INTEGER,
            emp_month_1 INTEGER,
            emp_month_2 INTEGER,
            emp_month_3 INTEGER,
            total_wages NUMERIC,     
            avg_weekly_wages NUMERIC
        );
        """

        pg_hook.run(create_sql)

        copy_sql = """
        COPY public.projek_m3
        FROM STDIN WITH CSV HEADER
        """

        pg_hook.copy_expert(
            sql=copy_sql,
            filename=file_path
        )

        print("CSV berhasil di-load ke Postgres")

    load_csv_task = PythonOperator(
        task_id="load_csv_to_postgres",
        python_callable=csv_to_postgres,
    )
    def clean_data():
        '''
        Fungsi untuk data cleaning lalu simpan ke postgres dan simpan file baru csv data_clean
        '''
        pg_hook = PostgresHook(postgres_conn_id="postgres_ghozie")
        engine = pg_hook.get_sqlalchemy_engine()
        
        clean_sql = """
        DELETE FROM public.projek_m3 a
        USING public.projek_m3 b
        WHERE a.ctid < b.ctid
        AND a.area_type = b.area_type
        AND a.area_name = b.area_name
        AND a.year = b.year;

        DELETE FROM public.projek_m3
        WHERE area_type IS NULL
        OR area_name IS NULL
        OR year IS NULL;
        """

        pg_hook.run(clean_sql)
        
        df = pd.read_sql(
            "SELECT * FROM public.projek_m3",
            con=engine
        )

        # 3. Simpan ke CSV clean
        output_csv = "/opt/airflow/logs/P2M3_Ghozie_Ikhsan_Fairuz_data_clean.csv"
        df.to_csv(output_csv, index=False)
        print("Data cleaning di Postgres selesai")

    cleaning_task = PythonOperator(
        task_id="clean_data",
        python_callable=clean_data,
    )
    
    def transfer_to_elasticsearch():
        '''
        Fungsi untuk melakukan transger data ke elasticsearch
        '''
        pg_hook = PostgresHook(postgres_conn_id="postgres_ghozie")
        engine = pg_hook.get_sqlalchemy_engine()

        df_iter = pd.read_sql(
            "SELECT * FROM public.projek_m3",
            con=engine,
            chunksize=1000
        )

        http_hook = HttpHook(method="GET", http_conn_id="elasticsearch_default")
        conn = http_hook.get_connection("elasticsearch_default")

        es = Elasticsearch(
            hosts=[{
                "host": conn.host,
                "port": conn.port,
                "scheme": conn.schema or "http"
            }]
        )

        for chunk in df_iter:
            actions = (
                {"_index": "projek_m3_index", "_source": row}
                for row in chunk.to_dict(orient="records")
            )
            helpers.bulk(es, actions)

        print("Data berhasil dikirim ke Elasticsearch")

    transfer_es_task = PythonOperator(
        task_id="transfer_to_elasticsearch",
        python_callable=transfer_to_elasticsearch,
    )

    start_task >> load_csv_task >> cleaning_task >> transfer_es_task
