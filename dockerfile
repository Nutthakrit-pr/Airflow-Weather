FROM apache/airflow:2.7.2
USER root
RUN apt-get update && apt-get install -y build-essential libpq-dev
USER airflow
RUN pip install pandas pyarrow sqlalchemy psycopg2-binary requests