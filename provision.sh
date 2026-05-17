#!/bin/bash
set -e

# Wait for Kafka to be ready
echo "Waiting for Kafka..."
sleep 10

KAFKA_CONTAINER="saasauditlogsystem-kafka-1"
# If default folder name is different, we might just run docker-compose exec kafka
# Or do it via java tools directly from host? No, it's safer inside a docker container.
# Assuming we can just use `docker compose exec` ... wait, `provision.sh` is executed at root. We can use `docker compose exec -T kafka ...`

function run_kafka_cmd() {
    docker compose exec -T kafka "$@"
}

echo "Provisioning users... SCRAM-SHA-256"
for tenant in tenant-acme tenant-globex tenant-initech; do
    # Create User
    run_kafka_cmd /opt/bitnami/kafka/bin/kafka-configs.sh --bootstrap-server kafka:9092 --command-config /tmp/admin.properties --entity-type users --entity-name $tenant --alter --add-config "SCRAM-SHA-256=[password=${tenant}-secret]"
    
    # Create Topics
    run_kafka_cmd /opt/bitnami/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --command-config /tmp/admin.properties --create --if-not-exists --topic audit.${tenant}.events --partitions 1 --replication-factor 1
    
    # Set Quotas (1MB/s = 1048576 bytes/s)
    run_kafka_cmd /opt/bitnami/kafka/bin/kafka-configs.sh --bootstrap-server kafka:9092 --command-config /tmp/admin.properties --entity-type users --entity-name $tenant --alter --add-config producer_byte_rate=1048576,consumer_byte_rate=1048576
    
    # Set ACLs
    # Only this tenant can produce/consume its topic.
    # We also need to add group access.
    run_kafka_cmd /opt/bitnami/kafka/bin/kafka-acls.sh --bootstrap-server kafka:9092 --command-config /tmp/admin.properties --add --allow-principal User:$tenant --allow-host '*' --operation Read --operation Write --topic audit.${tenant}.events
    
    run_kafka_cmd /opt/bitnami/kafka/bin/kafka-acls.sh --bootstrap-server kafka:9092 --command-config /tmp/admin.properties --add --allow-principal User:$tenant --allow-host '*' --operation Read --group '*'
done

# Provision violations topic
run_kafka_cmd /opt/bitnami/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --command-config /tmp/admin.properties --create --if-not-exists --topic audit.violations --partitions 1 --replication-factor 1

# Admin ACLs for violations (and archiver for reading everything)
run_kafka_cmd /opt/bitnami/kafka/bin/kafka-acls.sh --bootstrap-server kafka:9092 --command-config /tmp/admin.properties --add --allow-principal User:admin --allow-host '*' --operation All --topic '*'
run_kafka_cmd /opt/bitnami/kafka/bin/kafka-acls.sh --bootstrap-server kafka:9092 --command-config /tmp/admin.properties --add --allow-principal User:admin --allow-host '*' --operation All --group '*'
run_kafka_cmd /opt/bitnami/kafka/bin/kafka-acls.sh --bootstrap-server kafka:9092 --command-config /tmp/admin.properties --add --allow-principal User:admin --allow-host '*' --operation All --cluster 'kafka-cluster'

echo "Provisioning complete."
