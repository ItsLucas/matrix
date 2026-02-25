# Storage Setup Guide (S3 / R2 / MinIO)

This project uses S3-compatible object storage as control plane state.

Recommended model:

1. provision endpoint + credentials
2. start `matrix-server`
3. run `POST /api/storage/init`
4. let agents self-register via `ready.json`

Do not manually write `pending.toml` during normal operations. Use server APIs.

`pending.toml` is a queue index, not inline workflow content. Example:

```toml
workflows = ["workflows/agent-001/1771461784-1.toml"]
```

## Required Bucket Permissions

Server credentials should allow:

- `s3:CreateBucket` (or equivalent)
- `s3:ListBucket`
- `s3:GetObject`
- `s3:PutObject`

Agent credentials should allow:

- `s3:GetObject` on `agents/<agent_id>/*`
- `s3:GetObject` on `workflows/<agent_id>/*`
- `s3:PutObject` on `agents/<agent_id>/ready.json`
- `s3:PutObject` on `agents/<agent_id>/pending.toml`

## A) AWS S3

1. Create an IAM user/key with bucket access.
2. Use standard endpoint in config: `https://s3.<region>.amazonaws.com`.
3. Start server with `server.toml` using that endpoint, bucket, and keys.
4. Initialize from server:

```bash
curl -fsS -X POST "http://127.0.0.1:9000/api/storage/init" \
  -H 'content-type: application/json' \
  -d '{"create_placeholders":true,"write_bootstrap_marker":true}'
```

## B) Cloudflare R2

1. Create an R2 bucket.
2. Create R2 API token and access keys.
3. Use endpoint format:
   - `https://<account-id>.r2.cloudflarestorage.com`
4. Set `region = "auto"` (or leave empty).
5. Start server and run the same storage init call.

Current R2 support status:

- Supported: endpoint override + SigV4 auth + object read/write/list over S3 API.
- Supported: dynamic agent discovery (`ready.json`), workflow assignment, self-update manifest/object reads.
- Caveat: some R2 setups do not allow `CreateBucket` via S3 API token. Server init now falls back to `HeadBucket`; if bucket already exists and is accessible, init continues.
- Recommendation: pre-create bucket in Cloudflare dashboard/API, then call `/api/storage/init` to write placeholders and bootstrap marker.

## C) MinIO (local/dev)

1. Run MinIO:

```bash
docker run -d --rm --name matrix-minio \
  -p 9000:9000 -p 9001:9001 \
  -e MINIO_ROOT_USER=minioadmin \
  -e MINIO_ROOT_PASSWORD=minioadmin \
  minio/minio server /data --console-address :9001
```

2. Use endpoint `http://127.0.0.1:9000`, `region = "us-east-1"`.
3. Start server and run storage init.

## Validate Initialization

After `POST /api/storage/init`, expected keys:

- `agents/.keep`
- `workflows/.keep`
- `completed/.keep`
- `bootstrap/initialized.json`

Then start agent(s); each should write:

- `agents/<agent_id>/ready.json`

Server discovery source in `GET /api/agents`:

- `source = "dynamic_ready_report"` when discovered from `ready.json`
- `source = "static_config_fallback"` when only from `server.toml` fallback entries
