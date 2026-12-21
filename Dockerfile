FROM python:3.12-slim-bookworm@sha256:632b142d1919e68b62ff253ce73cec78dc0ea7ae7809f096f50e36311ac3d0b2
ENV DEBIAN_FRONTEND=noninteractive \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 \
    SPARK_LOCAL_IP=127.0.0.1
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless ca-certificates curl maven && rm -rf /var/lib/apt/lists/*
WORKDIR /opt/app
COPY requirements/runtime.txt requirements/dev.txt ./requirements/
RUN pip install --no-cache-dir -r requirements/runtime.txt -r requirements/dev.txt
COPY docker/pom.xml /tmp/pom.xml
RUN mvn -q -f /tmp/pom.xml dependency:copy-dependencies -DoutputDirectory=/opt/jars -DincludeScope=runtime && \
    test -s /opt/jars/mysql-connector-j-9.7.0.jar && \
    find /opt/jars -maxdepth 1 -type f -name 'mongo-spark-connector_2.12-10.7.0.jar' | grep -q .
COPY pyproject.toml README.md ./
COPY src/ ./src/
RUN pip install --no-cache-dir .
COPY docker/entrypoint.sh /usr/local/bin/bda501-entrypoint
RUN chmod 0755 /usr/local/bin/bda501-entrypoint
RUN mkdir -p /workspace/outputs && chmod 0777 /workspace/outputs
WORKDIR /workspace
ENTRYPOINT ["/usr/local/bin/bda501-entrypoint"]
CMD ["python", "-c", "print('spark-job image ready')"]
