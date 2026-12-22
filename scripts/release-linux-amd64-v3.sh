#!/usr/bin/env bash
# Run from the checkout root on Ubuntu or Debian with Go 1.27.x.
set -euo pipefail
export GOOS=linux GOARCH=amd64 GOAMD64=v3 CGO_ENABLED=0 GOTOOLCHAIN=local
toolchain=$(go env GOVERSION)
if [[ ! $toolchain =~ ^go1\.27\.[0-9]+$ ]]; then
    echo "Expected a stable Go 1.27.x compiler, found $toolchain" >&2
    exit 1
fi

revision=$(git rev-parse HEAD)
version="alpha-${revision:0:8}-jinxiao-$toolchain"
name="mihomo-linux-amd64-v3-$version"
mkdir -p output

go test -mod=readonly -trimpath -tags with_gvisor -count=1 \
    ./common/pool ./common/queue ./common/utils ./component/trie \
    ./component/fakeip ./component/sniffer ./listener/naive \
    ./dns ./component/pool ./adapter/outbound ./transport/snell \
    ./transport/tuic/... ./transport/kcptun ./hub/route

# Only embed distribution Mozilla roots. Never ship local proxy or private CAs.
ca=component/ca/ca-certificates.crt
if [[ -s $ca ]]; then
    echo "Refusing to overwrite an existing CA bundle" >&2
    exit 1
fi
trap ': > "$ca"' EXIT
while read -r cert; do
    if [[ $cert == mozilla/*.crt ]]; then
        cat "/usr/share/ca-certificates/$cert"
    fi
done < /etc/ca-certificates.conf > "$ca"
grep -q 'BEGIN CERTIFICATE' "$ca"

pkg=github.com/metacubex/mihomo/constant
go build -mod=readonly -buildvcs=true -tags with_gvisor -trimpath \
    -ldflags "-extldflags --static -X $pkg.Version=$version -X $pkg.BuildTime=$(date -u +%FT%TZ) -w -s -buildid=" \
    -o "output/$name" .
go mod verify
(
    cd output
    go version -m "$name" | grep -Fx $'\tbuild\tGOAMD64=v3'
    "./$name" -v | grep -F "$version linux amd64 with $toolchain"
    printf 'mode: rule\nrules:\n  - MATCH,DIRECT\n' | "./$name" -t -f -
    gzip -n -9 -c "$name" > "$name.gz"
    gzip -t "$name.gz"
    sha256sum "$name.gz" > "$name.gz.sha256"
    sha256sum -c "$name.gz.sha256"
)
if [[ -n ${GITHUB_OUTPUT:-} ]]; then
    printf 'version=%s\nasset=output/%s.gz\n' "$version" "$name" >> "$GITHUB_OUTPUT"
fi
