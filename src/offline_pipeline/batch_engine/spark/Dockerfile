FROM alpine:3.22 AS spark-jars

RUN mkdir -p /spark-jars \
    && wget -q -O /spark-jars/bundle-2.32.24.jar \
        https://repo.maven.apache.org/maven2/software/amazon/awssdk/bundle-sdk/2.32.24/bundle-sdk-2.32.24.jar \
    && wget -q -O /spark-jars/hadoop-aws-3.4.1.jar \
        https://repo.maven.apache.org/maven2/org/apache/hadoop/hadoop-aws/3.4.1/hadoop-aws-3.4.1.jar \
    && wget -q -O /spark-jars/spark-hadoop-cloud_2.13-4.0.2.jar \
        https://repo.maven.apache.org/maven2/org/apache/spark/spark-hadoop-cloud_2.13/4.0.2/spark-hadoop-cloud_2.13-4.0.2.jar \
    && wget -q -O /spark-jars/postgresql-42.7.7.jar \
        https://repo.maven.apache.org/maven2/org/postgresql/postgresql/42.7.7/postgresql-42.7.7.jar \
    && echo '90a17f71741299955667fc75afdf06234adb7b77fdf4bc713d78e3e12a3cb76a  /spark-jars/bundle-2.32.24.jar' | sha256sum -c - \
    && echo '01334a07e179cae2b7e251f24857f11e3759108c9d6a79dcbe362a4295227da2  /spark-jars/hadoop-aws-3.4.1.jar' | sha256sum -c - \
    && echo 'c5d41a2fabf5d74b0b1082f7e7c22f1dd0e180126db507c2be5916224b4fe247  /spark-jars/spark-hadoop-cloud_2.13-4.0.2.jar' | sha256sum -c - \
    && echo '157963d60ae66d607e09466e8c0cdf8087e9cb20d0159899ffca96bca2528460  /spark-jars/postgresql-42.7.7.jar' | sha256sum -c -

FROM apache/spark:4.0.2-java21

# Copy startup script
COPY src/offline_pipeline/batch_engine/spark/start-spark.sh /opt/start-spark.sh
COPY src/offline_pipeline/batch_engine/spark/metrics.properties /opt/spark/conf/metrics.properties

COPY --from=spark-jars /spark-jars/ /opt/spark/jars/

# Default command to start Spark master + worker
CMD ["/opt/start-spark.sh"]
