#!/bin/sh

# Start Cassandra in the background
sh /opt/cassandra/bin/cassandra -f &

until cqlsh 127.0.0.1 9042 -e 'DESCRIBE KEYSPACES' >/dev/null 2>&1
do
  echo "Waiting for Cassandra CQL to become ready..."
  sleep 2
done

# Render the Kafka bootstrap endpoint for this deployment. The default matches
# the k3d cluster's CFK NodePort listener; Compose can override it if needed.
KAFKA_PRODUCER_BOOTSTRAP_SERVERS=${KAFKA_PRODUCER_BOOTSTRAP_SERVERS:-k3d-data-platform-cluster-server-0:30000}
sed "s|^kafka.producer.bootstrap.servers=.*|kafka.producer.bootstrap.servers=$KAFKA_PRODUCER_BOOTSTRAP_SERVERS|" \
  "$DEBEZIUM_HOME/config.properties" > "$DEBEZIUM_HOME/config.runtime.properties"

# Run Cassandra Connector
java -Dlog4j.debug \
     -Dlog4j.configuration=file:$DEBEZIUM_HOME/log4j.properties \
     --add-exports java.base/jdk.internal.misc=ALL-UNNAMED \
     --add-exports java.base/jdk.internal.ref=ALL-UNNAMED \
     --add-exports java.base/sun.nio.ch=ALL-UNNAMED \
     --add-exports java.management.rmi/com.sun.jmx.remote.internal.rmi=ALL-UNNAMED \
     --add-exports java.rmi/sun.rmi.registry=ALL-UNNAMED \
     --add-exports java.rmi/sun.rmi.server=ALL-UNNAMED \
     --add-exports java.sql/java.sql=ALL-UNNAMED \
     --add-opens java.base/java.lang.module=ALL-UNNAMED \
     --add-opens java.base/jdk.internal.loader=ALL-UNNAMED \
     --add-opens java.base/jdk.internal.ref=ALL-UNNAMED \
     --add-opens java.base/jdk.internal.reflect=ALL-UNNAMED \
     --add-opens java.base/jdk.internal.math=ALL-UNNAMED \
     --add-opens java.base/jdk.internal.module=ALL-UNNAMED \
     --add-opens java.base/jdk.internal.util.jar=ALL-UNNAMED \
     --add-opens=java.base/sun.nio.ch=ALL-UNNAMED \
     --add-opens jdk.management/com.sun.management.internal=ALL-UNNAMED \
     --add-opens=java.base/java.io=ALL-UNNAMED \
     -jar $DEBEZIUM_HOME/debezium-connector-cassandra.jar $DEBEZIUM_HOME/config.runtime.properties
