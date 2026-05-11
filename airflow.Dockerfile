FROM apache/airflow:2.7.1
USER airflow
ENV PATH="/home/airflow/.local/bin:${PATH}"
RUN pip install apache-airflow-providers-docker==3.8.0