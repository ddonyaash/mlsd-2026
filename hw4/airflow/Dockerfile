FROM apache/airflow:2.10.5-python3.12@sha256:6499a680a93463846d3a6be980e85d601dc97b0d81e82eed9ef5e5cb9da31b79
# Образ airflow блокирует pip от root — ставим пакеты как airflow (как в HW3),
# root нужен только дальше, чтобы разложить файлы по системным путям.
USER airflow
COPY airflow/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt \
    --constraint https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.12.txt
USER root
COPY src /opt/hw4/src
COPY airflow/dags /opt/airflow/dags
RUN chown -R airflow:root /opt/hw4 /opt/airflow/dags
USER airflow
ENV PYTHONPATH=/opt/hw4/src
