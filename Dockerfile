FROM eclipse-temurin:11-jdk-jammy
ARG HADOOP_VERSION=3.4.1
ARG SPARK_VERSION=3.5.5
RUN apt-get update && apt-get install -y --no-install-recommends python3 python3-numpy python3-pandas python3-scipy python3-pip curl procps ca-certificates && rm -rf /var/lib/apt/lists/*
RUN curl -fSL --retry 3 https://archive.apache.org/dist/hadoop/common/hadoop-${HADOOP_VERSION}/hadoop-${HADOOP_VERSION}.tar.gz | tar xz -C /opt && mv /opt/hadoop-${HADOOP_VERSION} /opt/hadoop && curl -fSL --retry 3 https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop3.tgz | tar xz -C /opt && mv /opt/spark-${SPARK_VERSION}-bin-hadoop3 /opt/spark
ENV HADOOP_HOME=/opt/hadoop SPARK_HOME=/opt/spark HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop YARN_CONF_DIR=/opt/hadoop/etc/hadoop PYSPARK_PYTHON=/usr/bin/python3 HADOOP_LOG_DIR=/var/log/hadoop
ENV PATH=/opt/hadoop/bin:/opt/hadoop/sbin:/opt/spark/bin:$PATH
COPY infra/*.xml /opt/hadoop/etc/hadoop/
RUN mkdir -p /var/log/hadoop /hdfs/name /hdfs/data && printf '\nexport JAVA_HOME=/opt/java/openjdk\n' >> /opt/hadoop/etc/hadoop/hadoop-env.sh
RUN python3 -m pip install --no-cache-dir pyarrow==15.0.2
WORKDIR /project
