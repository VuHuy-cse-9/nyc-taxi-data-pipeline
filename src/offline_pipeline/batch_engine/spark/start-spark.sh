#!/usr/bin/env bash
set -e

echo "🚀 Starting Spark master..."

# If mode is master, start master; if worker, start worker
if [ "$MODE" == "master" ]; then
    echo "👷 Starting Spark master..."
    /opt/spark/sbin/start-master.sh
elif [ "$MODE" == "worker" ]; then
    echo "👷 Starting Spark worker..."
    /opt/spark/sbin/start-worker.sh spark://spark-master:7077 \
        --cores "${SPARK_WORKER_CORES:-4}" \
        --memory "${SPARK_WORKER_MEMORY:-4g}"
elif [ "$MODE" == "connect" ]; then
    echo "🔌 Starting Spark Connect server..."
    /opt/spark/sbin/start-connect-server.sh \
        --master spark://spark-master:7077 \
        --conf spark.cores.max="${SPARK_CONNECT_CORES_MAX:-4}" \
        --conf spark.driver.host=spark-connect \
        --conf spark.driver.bindAddress=0.0.0.0 \
        --conf spark.connect.grpc.binding.address=0.0.0.0 \
        --conf spark.connect.grpc.binding.port=15002 \
        --conf spark.ui.port=4040 \
        --conf spark.executor.memory="${SPARK_EXECUTOR_MEMORY:-3g}" \
        --conf spark.driver.memory="${SPARK_DRIVER_MEMORY:-1g}" \
        --conf spark.memory.fraction="${SPARK_MEMORY_FRACTION:-0.6}" \
        --conf spark.hadoop.fs.s3a.endpoint="$MINIO_ENDPOINT" \
        --conf spark.hadoop.fs.s3a.access.key="$MINIO_ACCESS_KEY" \
        --conf spark.hadoop.fs.s3a.secret.key="$MINIO_SECRET_KEY" \
        --conf spark.hadoop.fs.s3a.path.style.access=true \
        --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem \
        --conf spark.hadoop.fs.s3a.connection.ssl.enabled="$MINIO_SECURE" \
        --conf spark.hadoop.fs.s3a.committer.name=magic \
        --conf spark.hadoop.fs.s3a.committer.magic.enabled=true \
        --conf spark.hadoop.mapreduce.outputcommitter.factory.scheme.s3a=org.apache.hadoop.fs.s3a.commit.S3ACommitterFactory \
        --conf spark.sql.sources.commitProtocolClass=org.apache.spark.internal.io.cloud.PathOutputCommitProtocol \
        --conf spark.sql.parquet.output.committer.class=org.apache.spark.internal.io.cloud.BindingParquetOutputCommitter \
        --jars /opt/spark/jars/hadoop-aws-3.4.1.jar,/opt/spark/jars/bundle-2.32.24.jar,/opt/spark/jars/spark-hadoop-cloud_2.13-4.0.2.jar,/opt/spark/jars/postgresql-42.7.7.jar
else
    echo "Unsupported MODE: $MODE" >&2
    exit 1
fi

echo "✅ Spark cluster started"

# Keep container alive
echo "🛌 Sleeping indefinitely..."
sleep infinity
