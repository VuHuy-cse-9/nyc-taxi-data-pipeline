FROM apache/spark:4.0.2-java21

# Copy startup script
COPY src/offline_pipeline/batch_engine/spark/start-spark.sh /opt/start-spark.sh

COPY assets/jars/spark/* /opt/spark/jars

# Default command to start Spark master + worker
CMD ["/opt/start-spark.sh"]
