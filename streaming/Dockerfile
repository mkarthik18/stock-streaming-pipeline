# Spark with the Kafka connector and Delta Lake built in
FROM apache/spark:3.5.10-python3

ARG MAVEN=https://repo1.maven.org/maven2

# Kafka connector (versions must match Spark)
ADD --chmod=644 ${MAVEN}/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.10/spark-sql-kafka-0-10_2.12-3.5.10.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.10/spark-token-provider-kafka-0-10_2.12-3.5.10.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar /opt/spark/jars/

# Delta Lake
ADD --chmod=644 ${MAVEN}/io/delta/delta-spark_2.12/3.3.3/delta-spark_2.12-3.3.3.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/io/delta/delta-storage/3.3.3/delta-storage-3.3.3.jar /opt/spark/jars/

ENV PATH="/opt/spark/bin:${PATH}"
