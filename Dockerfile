FROM python:3.11.14-slim-bookworm@sha256:65a93d69fa75478d554f4ad27c85c1e69fa184956261b4301ebaf6dbb0a3543d AS worker
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
COPY deploy/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir --only-binary=:all: -r /tmp/requirements.txt && pip check
COPY src/ .

FROM spark:3.5.7-java17-python3@sha256:9ec659a98c6a11096c4ea18742af2f2e3963186ba3e958d132e59a78b6f584d0 AS streaming
USER root
RUN install -d -o 185 -g 0 /state
ADD --chmod=0644 --checksum=sha256:184f8bd4a3cd22299c49090d88b894f81fd7546b4ee64879519a0d76a685dbb8 https://repo.maven.apache.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.7/spark-sql-kafka-0-10_2.12-3.5.7.jar /opt/spark/jars/
ADD --chmod=0644 --checksum=sha256:9701914db5c6d09628b58d2d2c1ccd2c9ea28f32f83dd6cb21f98b8237531ff4 https://repo.maven.apache.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.7/spark-token-provider-kafka-0-10_2.12-3.5.7.jar /opt/spark/jars/
ADD --chmod=0644 --checksum=sha256:9d0a9058c8ede79db6e54ae378ed16fe8d1bead2894635a4aa6aa0b7981668c6 https://repo.maven.apache.org/maven2/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar /opt/spark/jars/
ADD --chmod=0644 --checksum=sha256:ea0505ee7515e58b1ac0e686e4d1a5d9f7d808e251a61bc371aa0595b9963f83 https://repo.maven.apache.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar /opt/spark/jars/
ADD --chmod=0644 --checksum=sha256:bec0b24dcb23f9670172724826584802b80ae6cbdaba03bdebdef9327b962f6a https://repo.maven.apache.org/maven2/com/google/code/findbugs/jsr305/3.0.0/jsr305-3.0.0.jar /opt/spark/jars/
ENV PYTHONPATH=/app PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
COPY src/ .
COPY --from=worker /usr/local/lib/python3.11/site-packages/pymysql /app/pymysql
USER 185

FROM apache/airflow:slim-2.10.5-python3.11@sha256:03ee7dd57d26a81bc18c2bb55e89c5252a76d1b393de26d796d4d28b50bd1f22 AS scheduler
ENV PYTHONPATH=/app PYTHONDONTWRITEBYTECODE=1
USER root
RUN install -d -o airflow -g 0 /data
USER airflow
RUN pip install --no-cache-dir "apache-airflow==2.10.5" "pandas==2.1.4" "pymongo==4.11" "PyMySQL==1.1.1" \
    --constraint https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.11.txt && pip check
COPY src/ /app/
COPY deploy/dags/ /opt/airflow/dags/

FROM worker AS dashboard
COPY deploy/dashboard-requirements.txt /tmp/dashboard-requirements.txt
RUN pip install --no-cache-dir --only-binary=:all: -r /tmp/dashboard-requirements.txt && pip check
