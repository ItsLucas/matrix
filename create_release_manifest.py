#!/usr/bin/env python3
"""Create a signed Matrix agent release manifest.

Usage example:
python create_release_manifest.py \
  --version 0.2.0 \
  --arch x86_64 \
  --url https://example.com/matrix-agent \
  --artifact ./matrix-agent \
  --secret update-signing-secret \
  --output release-manifest.json
"""

from __future__ import annotations

import argparse
import hashlib
import hmac
import json
from collections.abc import Mapping
from pathlib import Path


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="create signed release manifest")
    parser.add_argument("--version", required=True, help="release version")
    parser.add_argument("--arch", required=True, help="target architecture")
    parser.add_argument("--url", required=True, help="artifact download url")
    parser.add_argument("--artifact", required=True, help="local artifact path")
    parser.add_argument("--secret", required=True, help="manifest signing secret")
    parser.add_argument("--output", required=True, help="output json file path")
    parser.add_argument(
        "--min-agent-version",
        default=None,
        help="optional minimum compatible agent version",
    )
    return parser.parse_args()


def sha256_hex(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def sign_manifest(payload: Mapping[str, str | None], secret: str) -> str:
    version = payload.get("version") or ""
    arch = payload.get("arch") or ""
    url = payload.get("url") or ""
    sha256 = payload.get("sha256") or ""
    min_agent_version = payload.get("min_agent_version") or ""
    canonical = "\n".join(
        [
            version,
            arch,
            url,
            sha256,
            min_agent_version,
        ]
    )
    return hmac.new(secret.encode("utf-8"), canonical.encode("utf-8"), hashlib.sha256).hexdigest()


def main() -> None:
    args = parse_args()
    artifact_path = Path(args.artifact)
    if not artifact_path.exists():
        raise SystemExit(f"artifact does not exist: {artifact_path}")

    manifest: dict[str, str | None] = {
        "version": args.version,
        "arch": args.arch,
        "url": args.url,
        "sha256": sha256_hex(artifact_path),
        "signature": "",
        "min_agent_version": args.min_agent_version,
    }
    signature = sign_manifest(manifest, args.secret)
    manifest["signature"] = signature

    output_path = Path(args.output)
    output_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    print(f"wrote signed manifest: {output_path}")


if __name__ == "__main__":
    main()
