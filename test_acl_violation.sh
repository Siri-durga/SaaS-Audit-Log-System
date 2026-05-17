#!/bin/bash
# test_acl_violation.sh

cat <<EOF > /tmp/globex.properties
security.protocol=SASL_PLAINTEXT
sasl.mechanism=SCRAM-SHA-256
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="tenant-globex" password="tenant-globex-secret";
EOF

echo "Attempting to produce to audit.tenant-acme.events as tenant-globex..."
docker compose exec -T kafka bash -c "echo '{\"msg\":\"test\"}' | /opt/bitnami/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --request-required-acks 1 --producer.config /tmp/globex.properties --topic audit.tenant-acme.events"

EXIT_CODE=$?
echo "Exit code: $EXIT_CODE"
if [ $EXIT_CODE -ne 0 ]; then
    echo "ACL violation successfully blocked the request."
    exit $EXIT_CODE
else
    echo "Request was unexpectedly allowed."
    exit 1
fi
