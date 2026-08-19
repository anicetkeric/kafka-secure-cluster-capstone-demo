# kafka-secure-cluster-capstone-demo

Full-stack demo for **Secure Cluster Capstone: TLS + SASL + ACLs + Monitoring** —
Kafka 4 (KRaft) with mTLS, SASL_SSL/SCRAM-SHA-512 authentication, ACL
authorization, and a Prometheus + Grafana monitoring pipeline, driving the
`labs-api` → Kafka → `labs-socket` → WebSocket pipeline from earlier in the
series.

## Prerequisites

- Docker + Docker Compose v2
- OpenSSL and a JDK `keytool` on the host (only for cert generation)
- Java 21 / Maven 3.9+ if you want to run the services outside Docker

## 1. Configure secrets

```bash
cp .env.example .env
# edit .env with real passwords
```

## 2. Generate TLS material

```bash
set -a; source .env; set +a
./secrets/generate-certs.sh
```

This writes `secrets/broker.keystore.jks`, `secrets/kafka.truststore.jks`,
and three plaintext credential files (`broker_keystore_creds`,
`broker_key_creds`, `broker_truststore_creds`) the official `apache/kafka`
image requires alongside the keystore — see the article for why a keystore
password env var alone isn't enough. All of it is gitignored — regenerate
locally, never commit any of it.

## 3. Bring the stack up

```bash
docker compose up -d --build
```

Startup order, enforced by `depends_on`:

1. `broker` — starts and passes its healthcheck (internal PLAINTEXT listener).
2. `kafka-bootstrap` — seeds SCRAM users, creates `labs.events` /
   `labs.events.DLT`, and applies ACLs, then exits `0`.
3. `labs-api`, `labs-socket`, `kafka-exporter` — start once `kafka-bootstrap`
   has completed successfully.
4. `prometheus`, `grafana` — start once the app services are up.

## 4. Verify

```bash
# publish an event
curl -s -X POST http://localhost:8080/api/events \
  -H "Content-Type: application/json" \
  -d '{"type":"ORDER_CREATED","payload":"first secure order"}'

# open the live feed
open client/index.html   # or just double-click it

# Prometheus targets
open http://localhost:9090/targets

# Grafana (admin / $GRAFANA_PASSWORD)
open http://localhost:3000
```

## 5. Prove the ACLs are real

```bash
# labs-socket has no Write ACL on labs.events — this must fail with
# TopicAuthorizationException. (--producer.config /dev/stdin doesn't work
# here: kafka-console-producer.sh reads the whole properties file with a
# single Properties.load() call, which consumes all of stdin up front —
# there'd be nothing left for the message. Write the config to a real file
# first, same as scripts/bootstrap.sh does for the admin client.)
set -a; source .env; set +a
docker compose exec broker bash -c '
cat > /tmp/labs-socket.properties <<EOF
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="labs-socket" password="'"$LABS_SOCKET_PASSWORD"'";
ssl.truststore.location=/etc/kafka/secrets/kafka.truststore.jks
ssl.truststore.password='"$SSL_TRUSTSTORE_PASSWORD"'
EOF
echo "unauthorized test message" | /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server broker:9094 --topic labs.events \
  --producer.config /tmp/labs-socket.properties \
  --producer-property max.block.ms=5000
rm -f /tmp/labs-socket.properties
'
```

Expected output: `org.apache.kafka.common.errors.TopicAuthorizationException:
Not authorized to access topics: [labs.events]`.

## Ports

| Port | Service | Notes |
|---|---|---|
| 9093 | broker (SSL, mTLS) | client cert required |
| 9094 | broker (SASL_SSL) | SCRAM-SHA-512, used by labs-api/labs-socket |
| 9999 | broker (JMX) | JConsole/VisualVM only — not scraped by Prometheus |
| 8080 | labs-api | REST producer |
| 8081 | labs-socket | WebSocket consumer |
| 9308 | kafka-exporter | Prometheus target |
| 9090 | Prometheus | |
| 3000 | Grafana | |

Note: port `9092` (PLAINTEXT) is intentionally **not** published to the host —
see the article's "Common Pitfalls" section for why.
