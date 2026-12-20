FROM eclipse-temurin:17-jre AS java

FROM apache/airflow:3.4.0
USER root
COPY --from=java /opt/java/openjdk /opt/java/openjdk

ENV JAVA_HOME=/opt/java/openjdk \
    PATH="/opt/java/openjdk/bin:${PATH}"

USER airflow
RUN pip install --no-cache-dir \
    "apache-airflow==${AIRFLOW_VERSION}" \
    "pyspark==4.2.0" \
    "dbt-core==1.12.7" \
    "dbt-postgres==1.11.0" \
    pandas \
    psycopg2-binary \
    python-dotenv \
    requests
