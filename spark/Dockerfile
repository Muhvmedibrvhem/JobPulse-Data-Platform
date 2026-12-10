# Spark image = official Spark + PostgreSQL JDBC driver + the Python libs our jobs use.
ARG SPARK_VERSION
FROM apache/spark:${SPARK_VERSION}-python3
ARG PG_JDBC_VERSION

USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends curl python3-pip \
 && rm -rf /var/lib/apt/lists/* \
 && curl -fsSL -o /opt/spark/jars/postgresql-${PG_JDBC_VERSION}.jar \
      https://repo1.maven.org/maven2/org/postgresql/postgresql/${PG_JDBC_VERSION}/postgresql-${PG_JDBC_VERSION}.jar \
 && pip3 install --no-cache-dir pyyaml \
 && mkdir -p /opt/spark/work /opt/spark/logs \
 && chown -R spark:spark /opt/spark/work /opt/spark/logs
USER spark
