#!/bin/bash
# secrets/generate-certs.sh — generates a throwaway CA + broker keystore +
# truststore for local development. Run once before `docker compose up`.
#
# Produces:
#   secrets/ca.key, secrets/ca.crt          — self-signed dev CA
#   secrets/broker.keystore.jks             — broker's private key + signed cert
#   secrets/kafka.truststore.jks            — CA cert only (shared by broker + clients)
#   secrets/broker_keystore_creds,
#   secrets/broker_key_creds,
#   secrets/broker_truststore_creds         — plaintext password files the
#                                              official apache/kafka image
#                                              requires (see bottom of file)
#
# For a real cluster, replace the self-signed CA with your org's internal CA
# and reissue broker.keystore.jks from it — clients only need the truststore.

set -euo pipefail

cd "$(dirname "$0")"

: "${SSL_KEYSTORE_PASSWORD:?Set SSL_KEYSTORE_PASSWORD (source your .env first)}"
: "${SSL_KEY_PASSWORD:?Set SSL_KEY_PASSWORD}"
: "${SSL_TRUSTSTORE_PASSWORD:?Set SSL_TRUSTSTORE_PASSWORD}"

VALID_DAYS=3650
# keytool -dname wants comma-separated RFC 2253, not the OpenSSL-style
# leading-slash form used in the -subj flags below — same DN, incompatible
# syntax. Passing the slash form to keytool fails with "Invalid keyword".
KEYTOOL_DNAME="CN=broker, OU=labs, O=boottechsolutions, L=Paris, C=FR"

# Idempotent: keytool prompts (and hangs, since -noprompt isn't set on
# -genkeypair) if the alias/file already exists from a previous partial run.
# Safe to wipe — these are throwaway dev artifacts, regenerated every run.
rm -f ca.key ca.crt ca.srl broker.csr broker-signed.crt \
      broker.keystore.jks kafka.truststore.jks \
      broker_keystore_creds broker_key_creds broker_truststore_creds

echo "[1/5] Generating CA key + self-signed CA certificate..."
openssl req -new -x509 -keyout ca.key -out ca.crt -days "$VALID_DAYS" \
  -subj "/CN=labs-kafka-dev-ca/OU=labs/O=boottechsolutions/L=Paris/C=FR" \
  -passout pass:"$SSL_KEYSTORE_PASSWORD"

echo "[2/5] Generating broker keypair inside a new JKS keystore..."
# -storetype JKS is required: keytool has defaulted to PKCS12 since JDK 9,
# and PKCS12 keystores reject a separate -keypass (silently ignoring it with
# a warning) — which breaks KAFKA_SSL_KEY_PASSWORD being distinct from
# KAFKA_SSL_KEYSTORE_PASSWORD in docker-compose.yml, and produces a file
# named .jks that isn't actually JKS-formatted.
keytool -genkeypair -alias broker -keyalg RSA -keysize 2048 -validity "$VALID_DAYS" \
  -keystore broker.keystore.jks -storetype JKS -storepass "$SSL_KEYSTORE_PASSWORD" \
  -keypass "$SSL_KEY_PASSWORD" -dname "$KEYTOOL_DNAME" \
  -ext "SAN=DNS:broker,DNS:localhost,IP:127.0.0.1"

echo "[3/5] Creating a certificate signing request for the broker key..."
keytool -certreq -alias broker -keystore broker.keystore.jks -storetype JKS \
  -storepass "$SSL_KEYSTORE_PASSWORD" -keypass "$SSL_KEY_PASSWORD" \
  -file broker.csr -ext "SAN=DNS:broker,DNS:localhost,IP:127.0.0.1"

echo "[4/5] Signing the broker certificate with the dev CA..."
openssl x509 -req -CA ca.crt -CAkey ca.key -in broker.csr -out broker-signed.crt \
  -days "$VALID_DAYS" -CAcreateserial -passin pass:"$SSL_KEYSTORE_PASSWORD" \
  -extfile <(printf "subjectAltName=DNS:broker,DNS:localhost,IP:127.0.0.1")

echo "[5/5] Importing CA + signed cert into the broker keystore, and CA into the truststore..."
keytool -importcert -alias ca -file ca.crt -keystore broker.keystore.jks -storetype JKS \
  -storepass "$SSL_KEYSTORE_PASSWORD" -noprompt
keytool -importcert -alias broker -file broker-signed.crt -keystore broker.keystore.jks -storetype JKS \
  -storepass "$SSL_KEYSTORE_PASSWORD" -keypass "$SSL_KEY_PASSWORD" -noprompt

keytool -importcert -alias ca -file ca.crt -keystore kafka.truststore.jks -storetype JKS \
  -storepass "$SSL_TRUSTSTORE_PASSWORD" -noprompt

rm -f broker.csr broker-signed.crt ca.srl

# The official apache/kafka image's docker/configure script does not accept
# a keystore password via env var directly — it requires a *credentials
# file* (plaintext password, referenced by filename) alongside the keystore
# in /etc/kafka/secrets. Without these, the broker fails at startup with an
# unrelated-looking "!1: unbound variable" error before it ever reads
# KAFKA_SSL_KEYSTORE_LOCATION. See docker-compose.yml for how these three
# filenames are wired to KAFKA_SSL_*_CREDENTIALS.
printf '%s' "$SSL_KEYSTORE_PASSWORD" > broker_keystore_creds
printf '%s' "$SSL_KEY_PASSWORD" > broker_key_creds
printf '%s' "$SSL_TRUSTSTORE_PASSWORD" > broker_truststore_creds
chmod 600 broker_keystore_creds broker_key_creds broker_truststore_creds

echo "Done. broker.keystore.jks, kafka.truststore.jks, and credential files are ready in secrets/."
