FROM apache/airflow:2.10.5-python3.12
RUN pip install --no-cache-dir --constraint https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.12.txt \
    "apache-airflow==2.10.5" "apache-airflow-providers-google==12.0.0" "apache-airflow-providers-openlineage==2.0.0" \
    && pip install --no-cache-dir "apache-airflow==2.10.5" "google-cloud-firestore==2.21.0"
USER root
WORKDIR /app
COPY --chown=airflow:root dags /app/dags
COPY --chown=airflow:root services /app/services
COPY --chown=airflow:root sql /app/sql
COPY --chown=airflow:root contracts /app/contracts
ENV PYTHONPATH=/app AIRFLOW__CORE__DAGS_FOLDER=/app/dags AIRFLOW__CORE__LOAD_EXAMPLES=False
USER airflow
