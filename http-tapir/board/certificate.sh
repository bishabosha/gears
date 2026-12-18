#!/bin/sh
# Makes a certificate for `localhost` and its key, for `board serve --tls`: board-certificate.pem and board-key.pem,
# in the directory this is run in, or the one named. The certificate is its own authority: a client trusts it by
# being told to (`--trust board-certificate.pem`, `curl --cacert`), and a browser by being asked to go on anyway.
set -e
dir="${1:-.}"
openssl req -x509 -newkey rsa:2048 -nodes -days 30 \
  -keyout "$dir/board-key.pem" -out "$dir/board-certificate.pem" \
  -subj "/CN=localhost" -addext "subjectAltName=DNS:localhost,IP:127.0.0.1" 2>/dev/null
echo "$dir/board-certificate.pem $dir/board-key.pem"
