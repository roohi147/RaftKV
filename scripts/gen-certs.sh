#!/usr/bin/env bash
set -euo pipefail

OUT_DIR="${1:-./certs}"
mkdir -p "${OUT_DIR}"

# Generate local Certificate Authority
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 \
  -days 365 -nodes \
  -keyout "${OUT_DIR}/ca.key" \
  -out "${OUT_DIR}/ca.crt" \
  -subj "/CN=RaftKV-Local-CA" >/dev/null 2>&1

gen_cert() {
  local name="$1"
  local eku="$2"
  local san="$3"
  local cfg="${OUT_DIR}/${name}.cnf"

  cat > "${cfg}" <<EOF
[req]
prompt = no
distinguished_name = dn
req_extensions = req_ext

[dn]
CN = ${name}

[req_ext]
subjectAltName = ${san}
extendedKeyUsage = ${eku}
keyUsage = critical, digitalSignature, keyEncipherment
EOF

  openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
    -keyout "${OUT_DIR}/${name}.key" \
    -out "${OUT_DIR}/${name}.csr" \
    -config "${cfg}" >/dev/null 2>&1

  openssl x509 -req -in "${OUT_DIR}/${name}.csr" \
    -CA "${OUT_DIR}/ca.crt" -CAkey "${OUT_DIR}/ca.key" -CAcreateserial \
    -out "${OUT_DIR}/${name}.crt" -days 365 \
    -extensions req_ext -extfile "${cfg}" >/dev/null 2>&1

  rm -f "${OUT_DIR}/${name}.csr" "${cfg}"
}

SAN_BASE="DNS:localhost,IP:127.0.0.1,IP:::1"
for id in n1 n2 n3 n4 n5; do
  gen_cert "${id}" "serverAuth, clientAuth" "${SAN_BASE},DNS:${id},DNS:raftkv-${id}"
done

gen_cert "client" "clientAuth" "${SAN_BASE},DNS:client"

if [ ! -f "${OUT_DIR}/tokens.txt" ]; then
  if command -v openssl >/dev/null 2>&1; then
    echo "raftkv-dev-$(openssl rand -hex 16)" > "${OUT_DIR}/tokens.txt"
  else
    echo "raftkv-dev-token-local" > "${OUT_DIR}/tokens.txt"
  fi
fi

chmod 600 "${OUT_DIR}"/*.key "${OUT_DIR}/tokens.txt"
echo "Generated CA, node (n1..n5), client certificates, and tokens.txt in ${OUT_DIR}"
