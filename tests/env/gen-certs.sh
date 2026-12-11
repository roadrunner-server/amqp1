#!/usr/bin/env bash
set -euo pipefail

CERT_DIR="$(cd "$(dirname "$0")/.." && pwd)/test-certs"
mkdir -p "$CERT_DIR"

cat > "$CERT_DIR/ext.cnf" <<'EOF'
subjectAltName = DNS:localhost,IP:127.0.0.1,IP:::1
basicConstraints = CA:FALSE
keyUsage = digitalSignature, keyEncipherment
extendedKeyUsage = serverAuth, clientAuth
EOF

openssl req -x509 -newkey rsa:2048 -nodes -days 7 \
  -keyout "$CERT_DIR/rootCA-key.pem" \
  -out "$CERT_DIR/rootCA.pem" \
  -subj "/CN=rr-amqp1-test-ca" >/dev/null 2>&1

openssl req -newkey rsa:2048 -nodes \
  -keyout "$CERT_DIR/server-key.pem" \
  -out "$CERT_DIR/server.csr" \
  -subj "/CN=localhost" >/dev/null 2>&1

openssl x509 -req -in "$CERT_DIR/server.csr" \
  -CA "$CERT_DIR/rootCA.pem" \
  -CAkey "$CERT_DIR/rootCA-key.pem" \
  -CAcreateserial \
  -out "$CERT_DIR/server.pem" \
  -days 7 \
  -extfile "$CERT_DIR/ext.cnf" >/dev/null 2>&1

openssl req -newkey rsa:2048 -nodes \
  -keyout "$CERT_DIR/client-key.pem" \
  -out "$CERT_DIR/client.csr" \
  -subj "/CN=rr-amqp1-client" >/dev/null 2>&1

openssl x509 -req -in "$CERT_DIR/client.csr" \
  -CA "$CERT_DIR/rootCA.pem" \
  -CAkey "$CERT_DIR/rootCA-key.pem" \
  -CAcreateserial \
  -out "$CERT_DIR/client.pem" \
  -days 7 \
  -extfile "$CERT_DIR/ext.cnf" >/dev/null 2>&1

chmod 644 "$CERT_DIR"/*.pem
