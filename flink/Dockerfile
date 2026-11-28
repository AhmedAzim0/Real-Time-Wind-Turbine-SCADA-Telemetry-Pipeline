FROM flink:1.19.1-scala_2.12-java17

# Install Python 3 and PyFlink
RUN apt-get update -y && \
    apt-get install -y python3 python3-pip python3-dev wget && \
    ln -s /usr/bin/python3 /usr/bin/python && \
    pip3 install --no-cache-dir apache-flink==1.19.1 && \
    apt-get clean && rm -rf /var/lib/apt/lists/*

# Download the Flink 1.19 Kafka SQL Connector JAR
RUN wget -P /opt/flink/lib/ \
    https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.3.0-1.19/flink-sql-connector-kafka-3.3.0-1.19.jar