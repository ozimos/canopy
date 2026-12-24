#!/usr/bin/env bash
set -euo pipefail

# Fetches the official electricsql/electric:1.8.1 linux/amd64 OTP release
# into a local temp directory (no Docker daemon or root system changes needed).
# Alternatively, pass RP_ELECTRIC_URL pointing at an existing ElectricSQL instance.

ELECTRIC_TAG="${ELECTRIC_TAG:-1.8.1}"
ELECTRIC_DIR="${ELECTRIC_DIR:-/tmp/canopy-rp-electric}"

if [[ -x "${ELECTRIC_DIR}/app/bin/electric" ]]; then
  echo "ElectricSQL already present at ${ELECTRIC_DIR}/app/bin/electric"
  exit 0
fi

mkdir -p "${ELECTRIC_DIR}"
python3 - "${ELECTRIC_TAG}" "${ELECTRIC_DIR}" <<'PY'
import io, json, os, sys, tarfile, urllib.request

tag, out = sys.argv[1], sys.argv[2]

def get_json(url, headers=None):
    req = urllib.request.Request(url, headers=headers or {})
    with urllib.request.urlopen(req, timeout=60) as r:
        return json.loads(r.read())

tok = get_json(
    "https://auth.docker.io/token?service=registry.docker.io&scope=repository:electricsql/electric:pull"
)["token"]
hdr = {"Authorization": f"Bearer {tok}"}

idx = get_json(
    f"https://registry-1.docker.io/v2/electricsql/electric/manifests/{tag}",
    {**hdr, "Accept": "application/vnd.oci.image.index.v1+json, application/vnd.docker.distribution.manifest.list.v2+json"},
)
amd = [m for m in idx["manifests"] if m["platform"]["os"] == "linux" and m["platform"]["architecture"] == "amd64"][0]
man = get_json(
    f"https://registry-1.docker.io/v2/electricsql/electric/manifests/{amd['digest']}",
    {**hdr, "Accept": "application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.v2+json"},
)

for i, layer in enumerate(man["layers"]):
    if layer["size"] < 2000:
        continue
    url = f"https://registry-1.docker.io/v2/electricsql/electric/blobs/{layer['digest']}"
    req = urllib.request.Request(url, headers=hdr)
    with urllib.request.urlopen(req, timeout=120) as r:
        data = r.read()
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:*") as tf:
        for m in tf.getmembers():
            if m.name == "app" or m.name.startswith("app/"):
                if m.isdev():
                    continue
                target = os.path.join(out, m.name)
                os.makedirs(os.path.dirname(target), exist_ok=True)
                tf.extract(m, path=out, set_attrs=True)

print(f"Extracted ElectricSQL {tag} to {out}/app")
PY

chmod +x "${ELECTRIC_DIR}/app/bin/"* "${ELECTRIC_DIR}/app/erts-"*/bin/* "${ELECTRIC_DIR}/app/releases/"*/elixir "${ELECTRIC_DIR}/app/lib/"*/priv/bin/* 2>/dev/null || true
RELEASE_ROOT="${ELECTRIC_DIR}/app" "${ELECTRIC_DIR}/app/bin/electric" version
