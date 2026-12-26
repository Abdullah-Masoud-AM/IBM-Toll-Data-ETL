from datetime import datetime
from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator

dag = DAG(
    'ETL_toll_data',
    start_date=datetime(2026, 12, 24),
    schedule=None
)

unzip_data = BashOperator(
    task_id='unzip_data',
    bash_command='mkdir -p /opt/airflow/dags/finalassignment/staging /opt/airflow/data && tar -xzf /opt/airflow/dags/finalassignment/tolldata.tgz -C /opt/airflow/dags/finalassignment/staging',
    dag=dag
)

extract_data_from_csv = BashOperator(
    task_id='extract_data_from_csv',
    bash_command='cut -d"," -f1-6 /opt/airflow/dags/finalassignment/staging/vehicle-data.csv > /opt/airflow/data/csv_data.csv',
    dag=dag
)

extract_data_from_tsv = BashOperator(
    task_id='extract_data_from_tsv',
    bash_command='cut -f1-7 /opt/airflow/dags/finalassignment/staging/tollplaza-data.tsv > /opt/airflow/data/tsv_data.csv',
    dag=dag
)

extract_data_from_fixed_width = BashOperator(
    task_id='extract_data_from_fixed_width',
    bash_command='cut -c 1-6,8-31,33-38,44-47,49-57,59-61,63-67 --output-delimiter="," /opt/airflow/dags/finalassignment/staging/payment-data.txt > /opt/airflow/data/fixed_width_data.csv',
    dag=dag
)

transform_data = BashOperator(
    task_id='transform_data',
    bash_command='paste -d "," /opt/airflow/data/csv_data.csv /opt/airflow/data/tsv_data.csv /opt/airflow/data/fixed_width_data.csv > /opt/airflow/data/transformed_data.csv',
    dag=dag
)

load_data = BashOperator(
    task_id='load_data',
    bash_command='cp /opt/airflow/data/transformed_data.csv /opt/airflow/data/toll_data.csv',
    dag=dag
)

unzip_data >> [
    extract_data_from_csv,
    extract_data_from_tsv,
    extract_data_from_fixed_width
]

[
    extract_data_from_csv,
    extract_data_from_tsv,
    extract_data_from_fixed_width
] >> transform_data

transform_data >> load_data