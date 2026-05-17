#!/bin/bash
# test_quota_violation.sh

cat <<EOF > /tmp/initech.properties
security.protocol=SASL_PLAINTEXT
sasl.mechanism=SCRAM-SHA-256
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="tenant-initech" password="tenant-initech-secret";
EOF

# Provide a large payload to hit 1MB/s fast
echo "Generating large payload text..."
# Let's run a performance test tool included in kafka
docker compose exec -T kafka /opt/bitnami/kafka/bin/kafka-producer-perf-test.sh \
    --topic audit.tenant-initech.events \
    --num-records 100000 \
    --record-size 10240 \
    --throughput 5000 \
    --producer.config /tmp/initech.properties | grep -i throttle-time
