FROM python:3.9-slim

# Install Java 11 from Adoptium (required for Spark 3.3.2 - Java 17+ incompatible)
RUN apt-get update && apt-get install -y \
    curl \
    wget \
    gnupg \
    && rm -rf /var/lib/apt/lists/*

# Add Adoptium repository and install Java 11
RUN mkdir -p /etc/apt/keyrings && \
    curl -fsSL https://packages.adoptium.net/artifactory/api/gpg/key/public | gpg --dearmor -o /etc/apt/keyrings/adoptium.gpg && \
    echo "deb [signed-by=/etc/apt/keyrings/adoptium.gpg] https://packages.adoptium.net/artifactory/deb $(awk -F= '/^VERSION_CODENAME/{print$2}' /etc/os-release) main" | tee /etc/apt/sources.list.d/adoptium.list && \
    apt-get update && \
    apt-get install -y temurin-11-jdk && \
    rm -rf /var/lib/apt/lists/*

# Set JAVA_HOME for Java 11 (works for both amd64 and arm64)
RUN JAVA_HOME_PATH=$(readlink -f /usr/bin/java | sed "s:bin/java::") && \
    echo "export JAVA_HOME=$JAVA_HOME_PATH" >> /root/.bashrc && \
    echo "JAVA_HOME=$JAVA_HOME_PATH" >> /etc/environment

# Set JAVA_HOME - will be detected at runtime
ENV JAVA_HOME=/usr/lib/jvm/temurin-11-jdk-amd64
ENV PATH=$PATH:$JAVA_HOME/bin

# Set Spark version
ENV SPARK_VERSION=3.3.2
ENV HADOOP_VERSION=3

# Download and install Spark (with retry, timeout, and progress)
RUN wget --progress=bar:force:noscroll --timeout=60 --tries=3 --retry-connrefused \
    https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}.tgz && \
    tar -xzf spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}.tgz -C /opt && \
    rm spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}.tgz && \
    mv /opt/spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION} /opt/spark

ENV SPARK_HOME=/opt/spark
ENV PATH=$PATH:$SPARK_HOME/bin:$SPARK_HOME/sbin

# Set up PySpark
ENV PYSPARK_PYTHON=python3
ENV PYSPARK_DRIVER_PYTHON=python3
# PYTHONPATH will be set dynamically to include the correct py4j version

# Download Kafka connector JAR and required dependencies (with retry, timeout, and progress)
RUN mkdir -p $SPARK_HOME/jars && \
    wget --progress=bar:force:noscroll --timeout=60 --tries=3 --retry-connrefused \
    https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/${SPARK_VERSION}/spark-sql-kafka-0-10_2.12-${SPARK_VERSION}.jar -O $SPARK_HOME/jars/spark-sql-kafka-0-10_2.12-${SPARK_VERSION}.jar && \
    wget --progress=bar:force:noscroll --timeout=60 --tries=3 --retry-connrefused \
    https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/2.8.1/kafka-clients-2.8.1.jar -O $SPARK_HOME/jars/kafka-clients-2.8.1.jar && \
    wget --progress=bar:force:noscroll --timeout=60 --tries=3 --retry-connrefused \
    https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/${SPARK_VERSION}/spark-token-provider-kafka-0-10_2.12-${SPARK_VERSION}.jar -O $SPARK_HOME/jars/spark-token-provider-kafka-0-10_2.12-${SPARK_VERSION}.jar && \
    wget --progress=bar:force:noscroll --timeout=60 --tries=3 --retry-connrefused \
    https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar -O $SPARK_HOME/jars/commons-pool2-2.11.1.jar

WORKDIR /app

# Install Python dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy Spark application
COPY streaming_app.py .

# Create directories for Spark local storage and checkpoints
RUN mkdir -p /tmp/spark-local /tmp/spark-checkpoints

ENV SPARK_LOCAL_DIRS=/tmp/spark-local
ENV SPARK_CHECKPOINT_DIR=/tmp/spark-checkpoints

CMD ["python", "streaming_app.py"]

