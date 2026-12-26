---
title: Docker Deployment
description: Run LynxDB with Docker and Docker Compose - image tags, volumes, environment variables and health checks.
---

# Docker Deployment

Run LynxDB with ![Docker](pathname:///img/logos/docker-color.svg) Docker or Docker Compose using the official `ghcr.io/lynxbase/lynxdb` image.

## Quick Start

```bash
docker run -d --name lynxdb \
  -p 3100:3100 \
  -v lynxdb-data:/data \
  -e LYNXDB_LISTEN=0.0.0.0:3100 \
  -e LYNXDB_DATA_DIR=/data \
  ghcr.io/lynxbase/lynxdb:latest

curl -fsS http://localhost:3100/health  # liveness
curl -fsS http://localhost:3100/ready   # readiness
```

Set `LYNXDB_LISTEN=0.0.0.0:3100`: the default `localhost:3100` is not reachable through a published port. Set `LYNXDB_DATA_DIR` to a mounted volume, or data is written inside the container's filesystem.

## Image

The image is built `FROM scratch`: it holds the static `lynxdb` binary at `/usr/local/bin/lynxdb` and the CA certificate bundle, nothing else. There is no shell, `curl` or `wget` in the image. The entrypoint is `lynxdb` and the default command is `server`, so arguments after the image name replace `server`:

```bash
docker run --rm ghcr.io/lynxbase/lynxdb:latest version
docker run -d ... ghcr.io/lynxbase/lynxdb:latest server --addr 0.0.0.0:3100 --data-dir /data
```

| Tag | Contents |
|-----|----------|
| `latest` | The newest release |
| `<line>`, for example `26.11` | The newest release of one line |
| `<version>`, for example `26.11.1.80` | A specific release or release candidate |

Images are published for `linux/amd64` and `linux/arm64`. A release candidate has only its version tag and is not meant for production. Each image carries a build attestation: `gh attestation verify oci://ghcr.io/lynxbase/lynxdb:26.11.1.80 --repo lynxbase/lynxdb`.

## docker run Examples

### Without a data directory

```bash
docker run -d --name lynxdb -p 3100:3100 \
  ghcr.io/lynxbase/lynxdb:latest server --addr 0.0.0.0:3100 --data-dir ""
```

With an empty data directory the server keeps its indexes in a temporary directory that it removes when it stops. Nothing outlives the container, and the server refuses to start in this mode with `--auth`.

### Persistent, with TLS and auth

Mount a root key secret file and point `LYNXDB_AUTH_ROOT_KEY_FILE` (or `LYNXDB_ROOT_KEY_FILE`) at it so the server stores your key on first start without printing credentials to container logs:

```bash
docker run -d --name lynxdb -p 3100:3100 \
  -v lynxdb-data:/data \
  -v /srv/lynxdb/tls:/tls:ro \
  -v /srv/lynxdb/root-key:/run/secrets/lynxdb_root_key:ro \
  -e LYNXDB_LISTEN=0.0.0.0:3100 \
  -e LYNXDB_DATA_DIR=/data \
  -e LYNXDB_RETENTION=30d \
  -e LYNXDB_AUTH_ENABLED=true \
  -e LYNXDB_AUTH_ROOT_KEY_FILE=/run/secrets/lynxdb_root_key \
  ghcr.io/lynxbase/lynxdb:latest server \
    --tls-cert /tls/server.crt --tls-key /tls/server.key
```

The secret file holds a root key in `lynx_rk_<12 alnum>_<32 alnum>` format (a single trailing newline is ignored). Keys are stored as SHA-256 digests in the volume under `/data/auth`. If `LYNXDB_AUTH_ROOT_KEY_FILE` and `LYNXDB_AUTH_ROOT_KEY` are omitted, the first start with an empty key store generates a root key and prints it once to stderr.

### With a config file

`/etc/lynxdb/config.yaml` is in the config search path, so mounting a file there is enough:

```bash
docker run -d --name lynxdb -p 3100:3100 \
  -v lynxdb-data:/data \
  -v /srv/lynxdb/config.yaml:/etc/lynxdb/config.yaml:ro \
  ghcr.io/lynxbase/lynxdb:latest
```

The file must set `listen: "0.0.0.0:3100"` and `data_dir: "/data"`.

### Other ports

Publish only the listeners you use:

| Port | Listener | Setting |
|------|----------|---------|
| 3100 | HTTP API | `listen` |
| 4318 | OTLP/HTTP, when enabled with `--otlp-http-listen 0.0.0.0:4318` | `ingest.otlp.http_listen` |
| 5514, 6514 | Syslog | `syslog.udp`, `syslog.tcp` |

## Docker Compose

### Single node

```yaml
# compose.yaml
services:
  lynxdb:
    image: ghcr.io/lynxbase/lynxdb:latest
    ports:
      - "3100:3100"
    volumes:
      - lynxdb-data:/data
    environment:
      LYNXDB_LISTEN: "0.0.0.0:3100"
      LYNXDB_DATA_DIR: "/data"
      LYNXDB_RETENTION: "30d"
      LYNXDB_QUERY_MAX_CONCURRENT: "32"
    restart: unless-stopped
    healthcheck:
      test: ["CMD", "/usr/local/bin/lynxdb", "health", "--ready", "--timeout", "3s"]
      interval: 30s
      timeout: 5s
      retries: 3
    deploy:
      resources:
        limits:
          memory: 4g

volumes:
  lynxdb-data:
```

Compose runs [`lynxdb health --ready`](../cli/status.md#health) directly to check `GET /ready`. It needs no shell or API key, even with `--auth`. Use the HTTP status of `GET /health` for a separate liveness check. For a different container port or TLS, set `--server` to the server URL, for example `https://localhost:4100`.

### Log shippers

Shippers such as Filebeat, Fluent Bit and Vector send to the Elasticsearch bulk API at the server root (`http://lynxdb:3100`), Splunk HEC or OTLP; with `--auth` they need a key with the `ingest` scope. See the [Ingest Data guides](../guides/ingest-data.md) for shipper configs.

## Custom Image

```dockerfile
FROM ghcr.io/lynxbase/lynxdb:latest
COPY config.yaml /etc/lynxdb/config.yaml
```

The base image's entrypoint and command still apply.

## Querying from the Host

```bash
lynxdb query --server http://localhost:3100 'source=main level=ERROR | stats count() by host'
docker exec lynxdb lynxdb query 'source=main | stats count() by host'
```

## Updating the Image

Data lives in the volume, so replacing the container keeps it:

```bash
docker pull ghcr.io/lynxbase/lynxdb:latest
docker stop lynxdb && docker rm lynxdb
docker run -d --name lynxdb ... ghcr.io/lynxbase/lynxdb:latest

# Compose
docker compose pull && docker compose up -d
```

## Next Steps

- [Kubernetes Deployment](./kubernetes.md)
- [Environment Variables](../configuration/environment-variables.md)
- [TLS and Authentication](./tls-auth.md)
