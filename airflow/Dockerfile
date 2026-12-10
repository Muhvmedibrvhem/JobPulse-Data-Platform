# Airflow image = official Airflow + Java + pyspark (gives us spark-submit, same version as the
# cluster) + PostgreSQL JDBC driver + dbt (in its own Python 3.11 virtualenv, so it is modern and
# its packages never clash with Airflow's).
ARG AIRFLOW_VERSION
# Airflow runs on Python 3.8 on purpose: the Spark image (apache/spark:<ver>-python3) runs Python 3.8, and PySpark
# needs the driver (here) and the workers to have the SAME minor version. dbt is a separate command, so it can differ.
FROM apache/airflow:${AIRFLOW_VERSION}-python3.8
ARG AIRFLOW_VERSION
ARG SPARK_VERSION
ARG PG_JDBC_VERSION
ARG DBT_POSTGRES_VERSION
ARG DBT_CORE_VERSION

USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl \
 && rm -rf /var/lib/apt/lists/* \
 && ln -s "$(dirname "$(dirname "$(readlink -f "$(which java)")")")" /opt/java \
 && mkdir -p /opt/jars \
 && curl -fsSL -o /opt/jars/postgresql.jar \
      https://repo1.maven.org/maven2/org/postgresql/postgresql/${PG_JDBC_VERSION}/postgresql-${PG_JDBC_VERSION}.jar
ENV JAVA_HOME=/opt/java

USER airflow
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" \
      pyspark==${SPARK_VERSION} psycopg2-binary pyyaml \
 && cp /opt/jars/postgresql.jar "$(python -c 'import pyspark,os;print(os.path.join(os.path.dirname(pyspark.__file__),"jars"))')/"

# dbt: "uv" fetches a small standalone Python 3.11 and installs dbt into its own virtualenv.
# (Kept as the LAST layer: changing the dbt versions rebuilds only this step, not Java or Airflow.)
ENV UV_PYTHON_INSTALL_DIR=/home/airflow/uv-python
RUN pip install --no-cache-dir uv \
 && uv venv /home/airflow/dbt-venv --python 3.11 \
 && uv pip install --python /home/airflow/dbt-venv/bin/python \
      "dbt-core==${DBT_CORE_VERSION}" "dbt-postgres==${DBT_POSTGRES_VERSION}"
# dbt goes at the END of PATH: if it came first, "python" would be the dbt venv (which has no pyspark)
ENV PATH="${PATH}:/home/airflow/dbt-venv/bin"

# The scraper runs inside Airflow (the scrape_and_stream DAG): its libraries, and the time-zone database for TZ=Africa/Cairo
USER root
RUN apt-get update && apt-get install -y --no-install-recommends tzdata && rm -rf /var/lib/apt/lists/*
USER airflow
RUN pip install --no-cache-dir beautifulsoup4==4.12.3 pandas==2.0.3
