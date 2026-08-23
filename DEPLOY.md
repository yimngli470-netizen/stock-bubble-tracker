# Deployment — AWS EC2 (us-east-2)

Deployed 2026-08-22.

| | |
|---|---|
| Instance | `i-0dc0e88adb8a32d55` — t4g.small (Graviton/arm64), 20 GB gp3 |
| AMI | `ami-0cecbf92546943d6c` (Amazon Linux 2023, arm64) |
| Region / AZ | us-east-2 / us-east-2c |
| Security group | `sg-02a52222e62fb04ee` — **no inbound rules at all** |
| IAM | role + instance profile `bubble-tracker-ssm` (AmazonSSMManagedInstanceCore) |
| App dir | `/opt/bubble` |
| Public URL | Cloudflare quick tunnel — **changes on every restart**, see below |
| Cost | ~$14/month (instance + EBS) |

## Access model — nothing listens on the internet

Both channels dial **outbound**, so the box needs no open ports:

- **Management**: SSM Session Manager (`aws ssm start-session --target i-0dc0e88adb8a32d55`)
- **Public dashboard**: `cloudflared` tunnel to the `api` container

The API is bound to `127.0.0.1:8080` on the host and Postgres publishes no port
at all. Compare `docker-compose.yml` (local dev — publishes 5432 for psql from
your laptop) with `docker-compose.prod.yml`.

## The tunnel URL is ephemeral ⚠

A `trycloudflare.com` **quick tunnel gets a random hostname that changes every
time `cloudflared` restarts** — including on reboot and on `docker compose up`.
Do not bookmark it. To retrieve the current one:

```bash
aws ssm send-command --instance-ids i-0dc0e88adb8a32d55 \
  --document-name AWS-RunShellScript \
  --parameters 'commands=["docker logs bubble_tunnel 2>&1 | grep -oE \"https://[a-z0-9-]+\\.trycloudflare\\.com\" | tail -1"]'
# then: aws ssm get-command-invocation --command-id <id> --instance-id i-0dc0e88adb8a32d55
```

**To get a permanent URL**: create a named tunnel in a Cloudflare account (needs
a domain on Cloudflare DNS), then in `docker-compose.prod.yml` replace

```yaml
command: tunnel --no-autoupdate --url http://api:8080
```

with

```yaml
command: tunnel --no-autoupdate run --token ${CF_TUNNEL_TOKEN}
```

and put `CF_TUNNEL_TOKEN=...` in `/opt/bubble/.env`. That is the only change needed.

## Secrets

`POSTGRES_PASSWORD` is generated **on the instance** at bootstrap into
`/opt/bubble/.env` (mode 600) and is never committed. **This GitHub repo is
public** — never put a real secret in a tracked file.

## Common operations

```bash
# open a shell
aws ssm start-session --target i-0dc0e88adb8a32d55
sudo -i && cd /opt/bubble

# deploy new code
git pull && docker compose -f docker-compose.prod.yml up -d --build

# logs
docker compose -f docker-compose.prod.yml logs -f worker
docker logs bubble_tunnel        # tunnel URL lives here

# restart everything (NOTE: this changes the public URL)
systemctl restart bubble
```

## Rebuilding the box from scratch

`scripts/ec2-bootstrap.sh` is the user-data script. It is the real one, including
the fix for the failure the first attempt hit: **Amazon Linux's `docker` package
does not ship the buildx plugin, and current `docker compose build` refuses to
run without it** (`compose build requires buildx 0.17.0 or later`). buildx is
installed explicitly from GitHub releases.

## Migrating data to a fresh instance

The dataset is small (~73 KB gzipped) and mostly re-derivable from public
sources, but the composite history is worth keeping:

```bash
# on the source host
docker exec bubble_db pg_dump -U bubble -d bubble_tracker --no-owner | gzip > bubble.sql.gz

# on the target: stop writers, replace schema, restore, restart
docker compose -f docker-compose.prod.yml stop worker api
docker exec -i bubble_db psql -U bubble -d bubble_tracker \
  -c "DROP SCHEMA public CASCADE; CREATE SCHEMA public;"
gunzip -c bubble.sql.gz | docker exec -i bubble_db psql -U bubble -d bubble_tracker -q -f -
docker compose -f docker-compose.prod.yml start api worker
```

The worker's startup backfill only covers `BACKFILL_DAYS` (default 7), so a fresh
instance without a restore starts with a week of data and empty history charts.
