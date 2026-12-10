FROM apache/airflow:3.3.1

COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt

RUN python -m venv /home/airflow/dbt-venv \
 && /home/airflow/dbt-venv/bin/pip install --no-cache-dir "dbt-core>=1.10.5,<2" "dbt-databricks>=1.10"
ENV DBT_BIN=/home/airflow/dbt-venv/bin/dbt