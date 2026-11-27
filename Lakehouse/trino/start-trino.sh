#!/bin/sh
set -eu

tls_dir=/etc/trino/tls
mkdir -p "$tls_dir"
rm -f "$tls_dir/keystore.p12"

keystore_password="$(head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n')"
shared_secret="$(head -c 64 /dev/urandom | od -An -tx1 | tr -d ' \n')"

keytool -genkeypair \
  -alias trino \
  -keyalg RSA \
  -keysize 2048 \
  -validity 3650 \
  -storetype PKCS12 \
  -keystore "$tls_dir/keystore.p12" \
  -storepass "$keystore_password" \
  -keypass "$keystore_password" \
  -dname "CN=localhost" \
  -ext "SAN=dns:localhost,dns:trino,ip:127.0.0.1" \
  -noprompt >/dev/null

cat > /etc/trino/config.properties <<EOF
coordinator=true
node-scheduler.include-coordinator=true
http-server.https.enabled=true
http-server.https.port=8443
http-server.https.keystore.path=$tls_dir/keystore.p12
http-server.https.keystore.key=$keystore_password
http-server.authentication.type=OAUTH2
web-ui.authentication.type=OAUTH2
http-server.authentication.oauth2.issuer=http://localhost:8182/realms/boc
http-server.authentication.oauth2.oidc.discovery=false
http-server.authentication.oauth2.auth-url=http://localhost:8182/realms/boc/protocol/openid-connect/auth
http-server.authentication.oauth2.token-url=http://keycloak:8080/realms/boc/protocol/openid-connect/token
http-server.authentication.oauth2.jwks-url=http://keycloak:8080/realms/boc/protocol/openid-connect/certs
http-server.authentication.oauth2.client-id=trino
http-server.authentication.oauth2.client-secret=$TRINO_OAUTH2_CLIENT_SECRET
http-server.authentication.oauth2.scopes=openid,profile,email,roles
http-server.authentication.oauth2.principal-field=preferred_username
internal-communication.shared-secret=$shared_secret
internal-communication.https.required=true
discovery.uri=https://127.0.0.1:8443
query.max-memory=256MB
query.max-memory-per-node=160MB
memory.heap-headroom-per-node=80MB
EOF

exec /usr/lib/trino/bin/run-trino
