#!/bin/bash
# scripts/bootstrap.sh — runs once as the kafka-bootstrap one-shot service.
# Seeds SCRAM users, pre-creates topics, and wires ACLs before labs-api /
# labs-socket are allowed to start (see depends_on in docker-compose.yml).

set -euo pipefail

BIN=/opt/kafka/bin
BS_PLAINTEXT="broker:9092"
BS_SASL="broker:9094"
ADMIN_PROPS="/tmp/admin.properties"

cat > "$ADMIN_PROPS" <<EOF
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="admin" password="${KAFKA_ADMIN_PASSWORD}";
ssl.truststore.location=/etc/kafka/secrets/kafka.truststore.jks
ssl.truststore.password=${SSL_TRUSTSTORE_PASSWORD}
EOF

echo "[1/4] Seeding SCRAM users over the internal PLAINTEXT listener..."
# PLAINTEXT is container-network-only (docker-compose.yml publishes no host
# port for it) and carries no SCRAM users yet — this step exists precisely to
# break that chicken-and-egg problem: you cannot log in as "admin" over
# SASL_SSL before "admin" has a SCRAM credential in the metadata log.
declare -A USERS=(
  [admin]="${KAFKA_ADMIN_PASSWORD}"
  [labs-api]="${LABS_API_PASSWORD}"
  [labs-socket]="${LABS_SOCKET_PASSWORD}"
)
for name in "${!USERS[@]}"; do
  "$BIN/kafka-configs.sh" --bootstrap-server "$BS_PLAINTEXT" --alter \
    --add-config "SCRAM-SHA-512=[iterations=8192,password=${USERS[$name]}]" \
    --entity-type users --entity-name "$name"
done

echo "[2/4] Pre-creating topics (auto-create is disabled on the broker)..."
"$BIN/kafka-topics.sh" --bootstrap-server "$BS_PLAINTEXT" \
  --create --if-not-exists --topic labs.events --partitions 3 --replication-factor 1

"$BIN/kafka-topics.sh" --bootstrap-server "$BS_PLAINTEXT" \
  --create --if-not-exists --topic labs.events.DLT --partitions 1 --replication-factor 1

echo "[3/4] Setting ACLs, authenticated as admin over SASL_SSL..."

# labs-api is a producer only. Write + Describe on its topic — nothing more.
# No consumer-group ACL: labs-api never joins a consumer group, so granting
# Read on a group it doesn't use would be dead, unaudited privilege.
"$BIN/kafka-acls.sh" --bootstrap-server "$BS_SASL" --command-config "$ADMIN_PROPS" \
  --add --allow-principal User:labs-api \
  --operation Write --operation Describe --topic labs.events

# labs-socket reads every labs.* topic through one PREFIXED ACL. Any future
# topic under the prefix (labs.audit, labs.metrics, ...) inherits it — no ACL
# change needed to consume a new topic as long as it stays in the namespace.
"$BIN/kafka-acls.sh" --bootstrap-server "$BS_SASL" --command-config "$ADMIN_PROPS" \
  --add --allow-principal User:labs-socket \
  --operation Read --operation Describe \
  --topic labs. --resource-pattern-type prefixed

"$BIN/kafka-acls.sh" --bootstrap-server "$BS_SASL" --command-config "$ADMIN_PROPS" \
  --add --allow-principal User:labs-socket \
  --operation Read --group labs-socket-group

# labs-socket also PRODUCES to the DLT after retries are exhausted. That's a
# Write operation on a specific topic — the prefixed Read ACL above does not
# grant it. Scoped to the exact DLT topic, not the whole labs.* prefix.
"$BIN/kafka-acls.sh" --bootstrap-server "$BS_SASL" --command-config "$ADMIN_PROPS" \
  --add --allow-principal User:labs-socket \
  --operation Write --topic labs.events.DLT

echo "[4/4] Bootstrap complete. Current ACLs:"
"$BIN/kafka-acls.sh" --bootstrap-server "$BS_SASL" --command-config "$ADMIN_PROPS" --list
