FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu
USER root
# Kafka source for Structured Streaming (baked in, so the container starts without downloading anything)
RUN cd /opt/spark/jars \
 && curl -fsSLO https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar \
 && curl -fsSLO https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar \
 && curl -fsSLO https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
 && curl -fsSLO https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar
RUN pip install --no-cache-dir numpy==1.26.4 pandas==2.2.3 pymongo==4.10.1
WORKDIR /app
COPY stream_job.py .
CMD ["/opt/spark/bin/spark-submit", "--master", "local[2]", "--driver-memory", "2g", "/app/stream_job.py"]
