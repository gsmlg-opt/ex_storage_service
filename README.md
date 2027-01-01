# ExStorageService

[![GitHub release](https://img.shields.io/github/v/release/gsmlg-opt/ex_storage_service)](https://github.com/gsmlg-opt/ex_storage_service/releases)
[![Docker image](https://img.shields.io/badge/docker-ghcr.io%2Fgsmlg--dev%2Fess-blue)](https://github.com/orgs/gsmlg-dev/packages/container/package/ess)
[![ex_storage_service on Hex.pm](https://img.shields.io/hexpm/v/ex_storage_service.svg)](https://hex.pm/packages/ex_storage_service)
[![ex_storage_service_cli on Hex.pm](https://img.shields.io/hexpm/v/ex_storage_service_cli.svg)](https://hex.pm/packages/ex_storage_service_cli)

ExStorageService is an S3-compatible object storage server built with Elixir/OTP.
It runs a Plug/Gaoxy S3 API, a Phoenix LiveView admin portal, and an optional
`ess` command-line client from one umbrella repository. Metadata is stored in
Concord/Viewstamped Replication KV, and object bytes are stored directly on a content-addressed
disk backend; the service does not use Ecto or an external database.

## Features

- **S3-compatible API** - Path-style bucket and object operations with AWS Signature V4 authentication
- **IAM** - Users, access keys, and AWS-style policy evaluation with allow/deny statements, action wildcards, and ARN resource matching
- **Multipart uploads** - Create, upload parts, complete, abort, list parts, and garbage collect abandoned uploads
- **Bucket versioning** - Enable or suspend object versioning per bucket
- **Object lifecycle** - Configure expiration rules for objects
- **Cross-cluster replication** - Eventual S3 disaster-recovery copies through a durable, leased outbox; separate from RF/W cluster durability
- **Cloud cache** - Per-bucket upstream cache support for AWS S3, Cloudflare R2, MinIO, and S3-compatible providers
- **Webhook notifications** - S3-style bucket event notifications for object changes
- **Presigned URLs** - Time-limited object access with policy checks at generation time
- **Admin portal** - Phoenix LiveView UI for buckets, users, policies, settings, cloud cache, and audit logs
- **Observability** - Prometheus-style metrics, Phoenix LiveDashboard in development, telemetry, and audit logging
- **Content-addressable storage** - SHA-256-addressed object files with deduplication and zero-copy reads

## Quick Start

```bash
# Install dependencies and build assets
mix setup

# Start the S3 API on :9000 and admin portal on :4900
mix phx.server
```

Open the admin portal at <http://localhost:4900>.

Default development admin credentials:

```text
admin / admin
```

By default, `ESS_S3_AUTH_ENABLED=false`, so local S3 requests do not require
real credentials. Development startup also seeds a fixed full-access key for
auth-enabled testing:

```text
Access Key: AKIA-DEV-ACCESS-KEY
Secret Key: DEV-SECRET-ACCESS-KEY-DO-NOT-USE
```

Health and metrics endpoints:

```bash
curl http://localhost:9000/health
curl http://localhost:4900/metrics
```

## Docker Deployment

ExStorageService is distributed as a lightweight Docker image at
`ghcr.io/gsmlg-dev/ess:latest`.

### First-time Docker configuration

For a new data volume, run this Bash block once. Choose the password you will
use to sign in as `admin`. Back up the resulting private file alongside your
volume backups. Reuse it on every restart and upgrade so stored credentials
remain decryptable.

```bash
(
  set -euo pipefail
  set -o noclobber
  umask 077
  config_dir="${XDG_CONFIG_HOME:-$HOME/.config}/ess"
  mkdir -p "$config_dir"
  read -rsp 'Choose an admin password: ' password
  printf '\n'
  [[ -n "$password" && "$password" != admin ]] || { echo 'Choose a non-default password.' >&2; exit 1; }
  password_hash=$(printf '%s' "$password" | openssl dgst -sha256 -r | cut -d' ' -f1)
  master_key=$(openssl rand -base64 32)
  session_key=$(openssl rand -hex 64)
  printf '%s\n' ESS_S3_AUTH_ENABLED=true ESS_ADMIN_USER=admin \
    "ESS_ADMIN_PASSWORD_HASH=$password_hash" "ESS_MASTER_KEY=$master_key" \
    "SECRET_KEY_BASE=$session_key" > "$config_dir/server.env"
)
```

### Running with Docker

```bash
docker run -d \
  --name ess \
  --restart unless-stopped \
  -p 127.0.0.1:9000:9000 \
  -p 127.0.0.1:4900:4900 \
  -v ess-data:/data \
  -e ESS_DATA_ROOT=/data \
  --env-file "${XDG_CONFIG_HOME:-$HOME/.config}/ess/server.env" \
  ghcr.io/gsmlg-dev/ess:latest
```

Check readiness at <http://localhost:9000/health/ready>, then sign in at
<http://localhost:4900> to create an IAM user and S3 access key.

The image also exposes port `9100` for the private cluster data-plane transport
(HMAC-signed, optional TLS). **Never publish that port on a public network**;
keep it reachable only between cluster data nodes on a trusted boundary.

### Running with Docker Compose

Create a `docker-compose.yml` file:

```yaml
services:
  ess:
    image: ghcr.io/gsmlg-dev/ess:latest
    restart: unless-stopped
    ports:
      - "127.0.0.1:9000:9000"   # S3 API
      - "127.0.0.1:4900:4900"   # Admin portal
    volumes:
      - ess-data:/data
    environment:
      ESS_DATA_ROOT: /data
      ESS_S3_PORT: "9000"
      ESS_ADMIN_PORT: "4900"
      ESS_S3_AUTH_ENABLED: "true"
      ESS_ADMIN_USER: admin
      ESS_ADMIN_PASSWORD_HASH: "${ESS_ADMIN_PASSWORD_HASH:?required}"
      ESS_MASTER_KEY: "${ESS_MASTER_KEY:?required}"
      SECRET_KEY_BASE: "${SECRET_KEY_BASE:?required}"
      PHX_HOST: "${PHX_HOST:-localhost}"

volumes:
  ess-data:
```

Start the service with the same private configuration file:

```bash
docker compose --env-file "${XDG_CONFIG_HOME:-$HOME/.config}/ess/server.env" up -d
```

For production-oriented deployment notes, see [docs/deploy.md](docs/deploy.md).

## Clients

### AWS CLI

```bash
aws configure set aws_access_key_id dummy
aws configure set aws_secret_access_key dummy
aws configure set default.region us-east-1

aws --endpoint-url http://localhost:9000 s3 ls
aws --endpoint-url http://localhost:9000 s3 mb s3://my-bucket
aws --endpoint-url http://localhost:9000 s3 cp file.txt s3://my-bucket/file.txt
aws --endpoint-url http://localhost:9000 s3 cp s3://my-bucket/file.txt downloaded.txt
aws --endpoint-url http://localhost:9000 s3 rm s3://my-bucket/file.txt
```

### MinIO Client

[MinIO Client (`mc`)](https://min.io/docs/minio/linux/reference/minio-mc.html)
works well for local object storage workflows.

```bash
mc alias set ess http://localhost:9000 dummy dummy

mc ls ess
mc mb ess/my-bucket
mc cp file.txt ess/my-bucket/
mc cp ess/my-bucket/file.txt .
mc rm ess/my-bucket/file.txt
mc mirror ./local-dir ess/my-bucket/backup
```

When S3 auth is enabled, create an IAM user and access key in the admin portal,
then use those credentials instead of `dummy`.

### ExStorageService CLI

This repository also contains `apps/ex_storage_service_cli`, which builds the
`ess` escript client and is published as
[`ex_storage_service_cli`](https://hex.pm/packages/ex_storage_service_cli) on Hex.pm.

```bash
mix do --app ex_storage_service_cli escript.build
./apps/ex_storage_service_cli/ess configure
./apps/ex_storage_service_cli/ess mb my-bucket
./apps/ex_storage_service_cli/ess cp ./file.txt s3://my-bucket/file.txt
./apps/ex_storage_service_cli/ess ls my-bucket
./apps/ex_storage_service_cli/ess tree my-bucket
```

For a RustFS-style workflow, configure a named endpoint once and use it in
bucket and object paths.

```bash
ess alias set store http://localhost:9000 "$access_key" "$secret_key"
ess ls store/
ess cp -r ./reports/ store/my-bucket/reports/ --concurrency 4
```

Published releases can be installed with:

```bash
mix escript.install hex ex_storage_service_cli
```

CLI commands include:

| Command | Purpose |
|---|---|
| `ess configure` | Store endpoint and credentials in `~/.config/ess/config.toml` |
| `ess mb <bucket>` | Create a bucket |
| `ess rb <bucket>` | Delete a bucket |
| `ess ls [bucket[/prefix]]` | List buckets or objects |
| `ess tree <bucket[/prefix]>` | Display objects as a directory tree |
| `ess cp <src> <dst>` | Upload, download, or copy objects |
| `ess rm s3://bucket/key` | Delete an object |
| `ess mv <src> <dst>` | Move an object by copy and delete |
| `ess presign s3://bucket/key` | Generate a presigned object URL |
| `ess info` | Show server health information |
| `ess version` | Print the CLI version |

The client also provides AWS-style `ess s3` and model-backed `ess s3api`
commands, native named aliases, transfer recovery, synchronization, and explicit
IAM Identity Center login/logout. Use `ess COMMAND --help` for the accepted
command-specific options. The [CLI guide](apps/ex_storage_service_cli/README.md)
covers frontend selection, credentials, alias migration/restore, output, and
safety. The pinned baseline is AWS CLI 2.31.18; see the
[compatibility reports](docs/cli/compatibility/coverage.md) for scoped evidence
and remaining gaps rather than assuming complete AWS or mc parity.

CLI installation builds a small C11 native resource library and pager helper,
requiring a C compiler (`CC`, otherwise `cc`) and OTP development headers.
Escript execution requires matching Erlang/OTP, OS, and CPU; it needs no runtime
compiler or storage-server applications. Package/runtime probes pass on Linux
x86_64 with Elixir 1.18.0/OTP 27, 1.18.5/OTP 28 and 1.19.6/OTP 28, and macOS
26 arm64/x86_64 with Elixir 1.19.6/OTP 28. Other combinations remain unverified;
interactive paging is Linux-only.

Native socket read/write inactivity defaults to ten minutes. Override it with
`--conn-read-deadline` / `--conn-write-deadline`; zero disables that direction.
Positive durations must be exactly representable in whole milliseconds, up to
`4294967295ms`. AWS `--cli-read-timeout` controls read inactivity independently
of connection setup; zero disables it. Requests have no overall timeout.
The HTTP/1 adapter uses request-scoped network and consumer-acknowledgement
policies, allowing bounded slow delivery without changing global timers.
Socket inactivity, explicit total deadlines and cancellation stay independent.
HTTP 0.21.13 also waits for successful fixed-length upload source finalization.

CLI environment settings supplement the server settings below:

| Variable | Client behavior |
| --- | --- |
| `ESS_CONFIG_DIR`, `XDG_CONFIG_HOME` | Native config override, otherwise `~/.config/ess` |
| `ESS_STATE_DIR`, `XDG_STATE_HOME` | Durable transfer state: explicit ESS root, otherwise `<XDG_STATE_HOME>/ess`, then `~/.local/state/ess` |
| `AWS_DEFAULT_OUTPUT` | Selected structured format unless explicitly overridden |
| `AWS_RETRY_MODE`, `AWS_MAX_ATTEMPTS` | `standard` (default) or `adaptive`; total attempts default 3 |
| `AWS_USE_FIPS_ENDPOINT`, `AWS_USE_DUALSTACK_ENDPOINT` | Boolean AWS endpoint-resolution settings |
| `AWS_ENDPOINT_URL_S3_CONTROL`, `AWS_ENDPOINT_URL_STS` | Independent control endpoints for move validation; STS also serves role/web-identity credentials |
| `AWS_STS_REGIONAL_ENDPOINTS` | ESS extension: explicit `regional` (default) or `legacy` STS mode within pinned partition rules |
| `AWS_IGNORE_CONFIGURED_ENDPOINT_URLS` | Ignore configured AWS service/global endpoints when true |
| `AWS_CLI_S3_MV_VALIDATE_SAME_S3_PATHS` | Enable underlying AWS move path checks with exact case-insensitive `true` |
| `AWS_S3_USE_ARN_REGION` | Applicable Outposts ARN region policy |
| `AWS_REQUEST_CHECKSUM_CALCULATION`, `AWS_RESPONSE_CHECKSUM_VALIDATION` | `when_supported` or `when_required` checksum policy |
| `AWS_EC2_METADATA_V1_DISABLED` | Forbid IMDSv1 fallback when true |
| `AWS_CLI_AUTO_PROMPT` | Explicit `on`, `on-partial`, or `off` (default); terminal required |
| `AWS_PAGER` | TTY pager; empty disables; overrides profile `cli_pager`, `PAGER`, then `less` |
| `PAGER`, `LESS` | Pager fallback/options; default `LESS=FRX` only when absent |
| `CC` | Build-time native C compiler executable |
| `ESS_RESOURCE_LARGE_BYTES` | Test-only transfer acceptance object size in bytes; default `67108864`, multi-GiB acceptance `2147483648` |

AWS namespaces separately honor standard AWS profile, credentials-file, region,
endpoint, CA-bundle and provider settings; they do not load native ESS aliases.
Profile `cli_binary_format` is read before blob decoding; explicit
`--cli-binary-format` wins, default `base64`; `fileb://` preserves raw bytes.
Auto-prompt uses bounded stderr questions and sensitive echo suppression, with
a different UI from AWS's full-screen editor. Pager output uses private bounded
spooling (64 MiB, five-minute pager deadline); raw binary output bypasses paging.

## Architecture

The umbrella contains five apps:

| App | Purpose |
|---|---|
| `ex_storage_service` | Core storage engine, Concord metadata, IAM, replication, lifecycle, cloud cache, notifications, and background processes |
| `ex_storage_service_cluster` | Private authenticated streaming transport between cluster data nodes |
| `ex_storage_service_s3` | S3-compatible Plug.Router served by Gaoxy on port 9000 |
| `ex_storage_service_web` | Phoenix LiveView admin portal served on port 4900 |
| `ex_storage_service_cli` | Standalone `ess` command-line client packaged as an escript |

Runtime services:

| Server | Default port | Stack | Purpose |
|---|---:|---|---|
| S3 API | 9000 | Plug.Router + Gaoxy | S3-compatible object operations |
| Admin portal | 4900 | Phoenix + LiveView + Gaoxy | Web dashboard and management |
| Internal cluster transport | 9100 | Gaoxy + HMAC + optional TLS | Private data-plane between cluster data nodes (never expose publicly) |

The umbrella locks all listeners to `gaoxy_http` 0.16.9. Phoenix uses
`Gaoxy.PhoenixAdapter` and `gaoxy_websock_adapter` for LiveView upgrades.
Phoenix and S3 retain HTTP/1 and cleartext HTTP/2 prior-knowledge support;
the private cluster transport uses HTTP/1.
S3 and internal transport preserve HEAD representation lengths and allow
progressing transfers without a total request deadline, while retaining finite
header, read, and write inactivity limits. Their aggregate byte budgets are
256 MiB and 64 MiB respectively; Phoenix also reserves a 256 MiB aggregate
budget for HTTP/2. Object and blob sizes remain separately bounded.
The S3 wire-body ceiling also accounts for AWS chunk framing and trailers.

Outbound HTTP clients use [`http_fetch`](https://github.com/gsmlg-dev/http_fetch)
1.0.1 for the SDK, CLI, cloud cache, remote inventory synchronization, webhooks,
internal cluster transport, and cross-cluster replication. Signed requests do
not follow redirects. Cluster and replication uploads use bounded streams with
an explicit Content-Length and upload chunks of at most 64 KiB. Cluster downloads
validate headers before
forwarding bytes with acknowledged backpressure.
Webhook retries remain controlled by the notification worker.

The core, SDK and CLI packages require `http_fetch ~> 1.0`. Gaoxy 0.16.9's
published requirements admit the coordinated 1.0.1 client and engine packages,
including Abyss and Hell.
The SDK retains `:request_timeout` for request-deadline expiry. Buffered core
requests return failed streamed bodies as error tuples, including
`HTTP.ResponseError`.
HTTPS clients use ExSSL with certificate
verification enabled, retaining custom CA, hostname/SNI and client-certificate
support through the existing `ssl:` options. Legacy `tls_backend: :ssl` is no
longer supported by the upstream client.

Bundler 10.1.18 supports [Plug 1.21](https://github.com/duskmoon-dev/duskmoon-bundler/issues/59)
and retains the HTTP constraint repair tracked in
[DuskMoon Bundler #17](https://github.com/duskmoon-dev/duskmoon-bundler/issues/17).
Its published GNU native libraries require glibc 2.43. GNU umbrella development
and CI therefore require Ubuntu 26.04 or a compatible newer environment; Docker
uses Ubuntu 26.04 for both build and runtime stages. Use Bundler's published
native libraries without forcing source builds. Standalone CLI platform acceptance
remains separate from the web toolchain's native requirements.

The admin portal aligns the DuskMoon Phoenix Hex and npm packages with
`@duskmoon-dev/core` and `@duskmoon-dev/icons` at 2.8.0. LiveView and React
use the same [DuskMoon UI icons](https://github.com/duskmoon-dev/design/tree/main/icons/ui)
by Duskmoon design / OpenAI, licensed under [CC BY-NC-ND 4.0](https://creativecommons.org/licenses/by-nc-nd/4.0/).
The Buckets, Users and Policies grids support
search, typed filters, sorting, column settings and selection across pages.
Use **+** in the toolbar to create an entry. Row actions apply only to that
row, even when several rows are selected. Files and Audit Log keep their
server-side paging controls.

The admin portal includes `duskmoon_icons` (Elixir implementation © 2022
Jonathan Gao), `@duskmoon-dev/icons` and the original
[Duskmoon UI icons](https://github.com/duskmoon-dev/design/tree/main/icons/ui)
by Duskmoon design / OpenAI. The icon packages and artwork are licensed under
[CC BY-NC-ND 4.0](https://creativecommons.org/licenses/by-nc-nd/4.0/).

Storage requests set `decode_body: false` to preserve stored gzip/deflate object
bytes and their Content-Encoding metadata. This uses the raw response support
released in [http_fetch#27](https://github.com/gsmlg-dev/http_fetch/issues/27).
Independent S3 test clients sign with the SDK signer over `http_fetch`; production
object requests use `http_fetch`.

Repository layout:

| Path | Contents |
|---|---|
| `apps/ex_storage_service/` | Core domain logic, Concord metadata, IAM, storage, replication, lifecycle, notifications, metrics |
| `apps/ex_storage_service_cluster/` | Private authenticated streaming transport for content-addressed blobs between data nodes |
| `apps/ex_storage_service_s3/` | Plug.Router S3 API, SigV4 auth, authorization plugs, XML responses, multipart handlers |
| `apps/ex_storage_service_web/` | Phoenix LiveView admin portal, DuskMoon UI components, Duskmoon Bundler asset pipeline |
| `apps/ex_storage_service_cli/` | Standalone `ess` escript client |
| `e2e/` | Python and shell integration checks for S3 compatibility and cloud cache |
| `docs/` | Deployment notes and product requirements |

### Metadata and Storage

- **Metadata**: [Concord](https://hex.pm/packages/concord), a Viewstamped Replication-backed distributed key-value store. No Ecto database, migrations, or Repo are used.
- **Objects**: Content-addressable files on disk under `ESS_DATA_ROOT`, addressed by SHA-256 and deduplicated across object keys.
- **Secrets**: IAM and cloud-cache secrets are encrypted with `ESS_MASTER_KEY`.

### S3 API Operations

| Category | Operations |
|---|---|
| Buckets | ListBuckets, CreateBucket, DeleteBucket, HeadBucket |
| Objects | ListObjectsV2, GetObject, HeadObject, PutObject, CopyObject, DeleteObject, DeleteObjects |
| Multipart | CreateMultipartUpload, UploadPart, CompleteMultipartUpload, AbortMultipartUpload, ListParts |
| Config | Versioning, Lifecycle, Notification |
| Access | SigV4 headers, presigned URLs, IAM authorization |

For `COMPOSITE` multipart uploads, `CompleteMultipartUpload` accepts the Base64
checksum of the ordered part digests with or without the exact `-<part-count>`
suffix. ESS includes the count in the stored checksum and in responses.

### Filesystem namespaces for dedicated hosted buckets

Ordinary S3 buckets accept flat keys such as `a` and `a/b`. For a bucket that
must unpack onto a portable filesystem, use the release console to enable a
durable policy by bucket name. Optional directories reserve their complete
paths and ancestors even while empty.

```elixir
alias ExStorageService.Metadata.FilesystemNamespace
FilesystemNamespace.enable("knowledge", directories: ["bundles/current"])
FilesystemNamespace.status("knowledge")
```

Activation checks existing visible keys. If it reports conflicts, the policy
stays pending and fences visible publications. Remove the conflicting objects
or versions and call `enable/2` again. Reservations accumulate across calls
and survive restarts and bucket recreation. The active policy rejects directory
markers, file/directory collisions and incompatible spellings, including
case-folded or Unicode-equivalent names. It covers PUT, destination COPY,
multipart completion and restoring a historical head. After a rejected
completion, resolve the conflict and retry with the existing upload ID and parts.

For an existing bucket, activation first requires a ready listing index. A missing
or building index returns its listing error without installing or extending a
pending policy. Finish the explicit, verified-backup and quiescence-gated listing
backfill before retrying activation. A policy left pending by an older release
does not need to be removed: the current offline backfill owner can replay its
sealed manifest's heads while ordinary publication remains fenced. After backfill
cutover, call `enable/2` again; any filesystem conflicts still require remediation.

Activation and each newly visible path read the bucket's heads in bounded
pages and validate its visible inventory. Overwriting an already visible key
uses a point read. Enabling cloud-cache on a protected bucket, or enabling the
policy on a gateway bucket, returns `:filesystem_namespace_gateway_unsupported`.

### Admin Portal Pages

- **Dashboard** - System overview and health
- **Buckets** - Create, delete, browse objects, generate presigned URLs
- **Bucket files** - Object browser with upload/download/delete workflows
- **Bucket settings** - Versioning, lifecycle, notifications, replication, and cloud cache
- **Users** - Create, suspend, activate, delete IAM users and manage access keys
- **Policies** - Create and manage IAM policies
- **Audit log** - Search administrative and S3 events
- **Metrics** - Prometheus text endpoint at `/metrics`; see [capacity and transfer diagnostics](docs/operations/capacity-metrics.md) and [replication backlog](docs/operations/replication-backlog.md)

## Configuration

| Variable | Default | Description |
|---|---|---|
| `ESS_DATA_ROOT` | `/tmp/ex_storage_service/data` | Storage and Concord data root |
| `ESS_AUTO_START` | `true` | Start the default storage instance with the core application |
| `ESS_INSTANCE` | `default` | Stable local storage instance name |
| `ESS_BLOB_ROOT` | `${ESS_DATA_ROOT}/cas` | Ready content-addressed blob files |
| `ESS_TMP_ROOT` | `${ESS_BLOB_ROOT}/tmp` | Staging files; must share a filesystem with the blob root for atomic publication |
| `ESS_RA_ROOT` | `${ESS_DATA_ROOT}/ra` | Legacy embedding compatibility value; Concord 3 does not use Ra storage |
| `ESS_METADATA_ROOT` | `${ESS_DATA_ROOT}/concord` | Node-local Concord/VSR metadata state |
| `ESS_CONCORD_COMMAND_VERSION` | `0` | Concord command format. Mirror requires `1`; other modes accept `0` or `1`. Empty restore targets require explicit `1`, retained through recovery, restart and activation; existing databases require explicit migration before switching |
| `ESS_MODE` | `standalone` | `standalone`, `cluster` (three metadata voters), or `mirror` (two synchronous data nodes) |
| `ESS_MIRROR_CHECKPOINT_ENABLED` | `false` | Enable bounded Mirror history and journal checkpoints. Keep enabled after the first ready anchor. |
| `ESS_MIRROR_CATALOG_BACKEND` | `maps` | Local live metadata storage. `ordered` and `disk` require Mirror with checkpoints enabled. |
| `ESS_NODE_ROLE` | `data` | Node role: `data` or, in cluster mode, `metadata` |
| `ESS_NODE_ID` | `default` in standalone | Stable node identity, required in mirror and cluster modes and matched against the member list |
| `ESS_NODE_GENERATION` | `1` | Positive storage-node incarnation used to fence stale replica acknowledgements; increment after replacing local storage |
| `ESS_NODE_ENABLED` | `true` | Persistent placement eligibility control for this node |
| `ESS_NODE_DRAINING` | `false` | Exclude this node from new placement while retaining existing replicas |
| `ESS_NODE_ZONE` | none | Optional single-datacenter zone label recorded with node metadata |
| `ESS_NODE_CAPACITY` | none | Optional positive capacity value recorded for control-plane policy |
| `ESS_CLUSTER_NAME` | `ex_storage_service` in standalone | Stable group name, required and identical on every mirror or cluster member |
| `ESS_CLUSTER_TOPOLOGY` | `none` | Discovery strategy. Mirror and cluster default to `static` and also support `dns` |
| `ESS_CLUSTER_MEMBERS` | empty | Ordered fixed membership as `id=node@host` entries: three in cluster mode, two in mirror mode |
| `ESS_CLUSTER_SEEDS` | other members | Comma-separated Erlang nodes for static discovery or DNS queries for DNS discovery |
| `ESS_CLUSTER_BOOTSTRAP` | `false` | Set `true` on all members only for the first start of an entirely empty cluster or mirror |
| `ESS_INTERNAL_BIND` | `127.0.0.1` | Numeric IPv4 or IPv6 address for the private blob transport listener |
| `ESS_INTERNAL_PORT` | `9100` | Private blob transport port, from 1 through 65535 |
| `ESS_INTERNAL_ADVERTISED_URL` | none | Peer-reachable HTTP(S) base URL, required on mirror and cluster data nodes |
| `ESS_INTERNAL_SECRET` | none | Shared HMAC secret; at least 32 bytes on every production mirror or cluster node |
| `ESS_INTERNAL_TLS_CERTFILE` | none | Internal listener TLS certificate path; configure with the key path |
| `ESS_INTERNAL_TLS_KEYFILE` | none | Internal listener TLS private-key path; configure with the certificate path |
| `ESS_INTERNAL_AUTH_SKEW_SECONDS` | `300` | Positive timestamp-skew and replay-window bound for internal requests |
| `ESS_REPLICATION_FACTOR` | `1` standalone, `2` mirror/cluster | Desired blob replica count; must be at least 1 |
| `ESS_WRITE_QUORUM` | `1` standalone, `2` mirror/cluster | Required durable writes; must satisfy `1 <= W <= RF` |
| `ESS_ALLOW_DEGRADED_WRITES` | `false` | Enabled and required in mirror mode. Explicitly permit a cluster commit with at least one durable replica; records degraded durability and mandatory repair |
| `ESS_REPLICA_CONCURRENCY` | `4` | Instance-wide maximum number of concurrent remote blob transfers |
| `ESS_REPAIR_CONCURRENCY` | `2` | Concurrency bound shared by durable repair, scrub, and cleanup jobs. Mirror rejoin also caps its own workers at the lesser of this value and 4. |
| `ESS_REPAIR_ENABLED` | `true` on mirror and cluster data nodes | Enable deterministic repair/rebalance/drain cleanup planning and handlers |
| `ESS_SCRUB_ENABLED` | `true` on mirror and cluster data nodes | Enable rate-limited checksum scrub planning and handlers |
| `ESS_ORPHAN_GRACE_SECONDS` | `86400` | Minimum grace period before later GC may consider unreferenced pre-commit blobs |
| `ESS_CLUSTER_DATA_PLANE_ENABLED` | `true` in mirror, otherwise `false` | Explicitly activate quorum blob writes on cluster data nodes |
| `ESS_PUBLIC_S3_ENABLED` | `true` standalone/mirror, `false` cluster | Start public S3; cluster data nodes must enable the data plane first |
| `ESS_WEB_ENABLED` | `false` in mirror, otherwise `true` | Start the Phoenix admin listener. Mirror supports explicit opt-in. Set to `false` for three-voter clusters |
| `ESS_METADATA_SCHEMA` | `v2` | Metadata activation decision; `v1` permits compatibility reads but rejects object mutations |
| `ESS_S3_PORT` | `9000` | S3 API port |
| `ESS_S3_REGION` | `us-east-1` | Hosted bucket location and region response headers. Native `ess mb` accepts custom signing regions such as `cn-beijing-132` |
| `ESS_ADMIN_PORT` | `4900` | Admin portal port |
| `ESS_S3_AUTH_ENABLED` | `false` | Require SigV4 authentication and IAM authorization for S3 requests |
| `ESS_S3_LIST_BUCKETS_MODE` | `aws` | Use `minio` to allow authenticated bucket-scoped discovery on the S3 service root |
| `ESS_ADMIN_USER` | `admin` | Root admin username |
| `ESS_ADMIN_PASSWORD_HASH` | SHA256 of `admin` | Root admin password hash |
| `ESS_MASTER_KEY` | fixed dev/test key | AES-256 secret encryption key; required in production |
| `SECRET_KEY_BASE` | none | Phoenix session signing key; required in production |
| `PHX_HOST` | `localhost` | Production URL host for the admin portal |

The appbar version tooltip includes build metadata embedded at compilation.
`ESS_BUILD_GIT_REF`, `ESS_BUILD_GIT_SHA`, and `ESS_BUILD_TIME` are optional
build-time environment variables, also accepted as Docker build arguments.
`ESS_BUILD_TIME` is the UTC ISO 8601 timestamp when the image build starts,
not the commit date or GitHub release publication time. The Build and Release
workflows supply these values; the release Git ref is the intended version tag,
and its SHA identifies the checked-out source before the version-bump commit.
These values are embedded in the release and do not require Git at runtime.

### Bucket discovery for scoped clients

The default `aws` mode requires `s3:ListAllMyBuckets` for signed `GET /`.
Set `ESS_S3_LIST_BUCKETS_MODE=minio` on every S3 listener to support clients
that discover their own buckets without global access. An explicit global
deny still returns `403 AccessDenied`. A global allow keeps the full listing.
Otherwise the response includes only existing buckets where the caller has
`s3:ListBucket` on the bucket ARN. Explicit denies take precedence. If none
are visible, the request returns `403 AccessDenied`.

For example, `s3:ListBucket` on `arn:aws:s3:::reports` plus `s3:*` on
`arn:aws:s3:::reports/*` reveals only `reports`. An object wildcard alone
does not grant discovery. This setting leaves direct bucket and object
authorization, root access and unauthenticated development mode unchanged.

### Native two-host mirror

Set `ESS_MODE=mirror` on two hosts with independent durable volumes. Each S3
address accepts requests. Concord orders metadata updates through one owner,
and ESS confirms healthy writes after the data and metadata are durable on
both hosts. After either host stops, the eligible survivor accepts reads and
writes using its local disk. During this period new writes have one copy.
This mode supports hosted buckets. Cloud-cache PUT and copies to cloud-backed
destinations retain the cluster mode restrictions.

For multipart completion the writer checks each part's SHA-256 as it builds
the final object. The peer can assemble the same object from its own parts
using an authenticated manifest request. It reports byte progress with
private HTTP 102 responses and acknowledges only after verifying the whole
hash and size and durably committing the bytes. Both peers sync the staging
file at 8 MiB intervals to limit dirty data competing with disk health checks.
The final file and directory syncs still run. A peer without the recipe or
usable parts can still receive the verified object by bounded streaming PUT.
Allow disk space for both parts and the assembled object on each host.

Slow, unconditional mirror completions on unversioned buckets without
negotiated checksums use S3's `CompleteMultipartUpload` progress format.
After 15 seconds ESS sends HTTP 200 and periodic whitespace while the commit
finishes. Read the entire XML response. Only `CompleteMultipartUploadResult`
confirms success. An `Error` document can arrive after HTTP 200. Check the
object and outstanding upload after any disconnect or ambiguous result.
Requests with conditional headers, checksums or versioning retain a single
final response with their status and result headers.

A pair may mix Linux amd64 and arm64 hosts. For x86 NAS models without AVX
or FMA, including the Synology DS720+, use the multi-architecture image from
v0.10.1 or later. The web app uses MDEx 0.16 with the `mdex_native` 0.5
parser. The image builder selects its portable x86 binary with
`MDEX_NATIVE_USE_LEGACY_ARTIFACTS=true`. Operators can pull the same version tag
on both hosts.

Example shared configuration for a pair on a private LAN:

```sh
ESS_MODE=mirror
ESS_CLUSTER_NAME=storage-pair
ESS_CLUSTER_MEMBERS=a=ess@10.0.0.11,b=ess@10.0.0.12
ESS_CLUSTER_BOOTSTRAP=true
ESS_S3_AUTH_ENABLED=true
```

On host A, set `ESS_NODE_ID=a`, `ESS_INTERNAL_BIND=10.0.0.11`,
`ESS_INTERNAL_ADVERTISED_URL=http://10.0.0.11:9100`, and start the release
with `RELEASE_DISTRIBUTION=name` and `RELEASE_NODE=ess@10.0.0.11`. Use
`b` and `10.0.0.12` on host B. Configure the same private `RELEASE_COOKIE`,
`ESS_INTERNAL_SECRET` (at least 32 bytes) and `ESS_MASTER_KEY` on both.
Keep Erlang distribution and the authenticated private transport on the
trusted network. For this host-IP example, use `--network host` if running
the image through Docker or Podman. Each host needs its own persistent
`/data` volume. Use fresh metadata and blob roots on first startup.
The first entry in the ordered member list is the initial owner.
To enable the admin portal on either or both members, set `ESS_WEB_ENABLED=true`
and configure `ESS_ADMIN_PASSWORD_HASH`, `SECRET_KEY_BASE` and `PHX_HOST`
(the public admin hostname). Use matching credentials and session secrets on
both members. The admin listener defaults to port 4900 (`ESS_ADMIN_PORT`).
A reverse proxy can send sessions to either healthy member while paired.
Bucket and IAM changes use the same Concord metadata on both. Forward
WebSocket upgrades and use the S3 readiness endpoint to select a healthy
backend. During a partition, send all admin and S3 traffic to the same
designated writer and fence the other member. Without the portal, operators
can provision IAM through `bin/ess remote` on either paired member.

Open **Mirror** from the admin dashboard or visit `/mirror` to see which node
served the page, which node owns metadata writes, and what each member reports.
The page refreshes automatically. The log index gap compares two separately
sampled indexes and can change during writes. An unavailable peer has no
current index or gap. The dashboard's replication queue counts background jobs.

Start both hosts once with bootstrap enabled, then set
`ESS_CLUSTER_BOOTSTRAP=false` for subsequent starts. Monitor
`GET /health/ready` at each S3 address. After a failure, restart the missing
host with its original identity and volumes. ESS replays intervening metadata
and verifies or transfers the referenced CAS files, including multipart parts,
before that host can take over. After a simultaneous shutdown, start both hosts
to establish which journal is current. Keep enough space for the metadata
journal and retained object bytes. The legacy CAS collectors and packer are
disabled in mirror mode. The VSR bundle restore workflow supports standalone
and three-voter restores.

**Upgrading a mirror to Concord 3.4.1.** Stop writes, take a consistent offline
backup of both hosts' metadata and blob roots, and upgrade both peers together.
Mirror can read existing WAL v1 frames and writes new frames as v2 even with
checkpointing disabled. Keep the original identities, command version 1 and
bootstrap off on restart. Preserve each pair’s checkpoint setting during the
upgrade. First verify rejoin and signed object reads on both peers. Never turn
off checkpointing on a pair that already has a ready anchor.

**Recovery checks.** After metadata catch-up, a returning mirror must verify
the live CAS on both peers before it can take over. Peers negotiate inventory
support over the signed private health endpoint. Each batch covers up to
32 loose objects of at most 64 KiB each. Both peers verify sizes and complete
SHA-256 hashes. A mismatch triggers per-object verification and repair.
Larger objects and peers without the capability use individual checks.
Authentication, generation and response correlation failures block rejoin.
Keep the internal listener private.
The `[:ex_storage_service, :cluster, :mirror_inventory, :stop]` event reports
the native duration of a page of checks and repairs, its object count,
the worker limit, the negotiated protocol and the outcome.

When Mirror rejects an S3 request at metadata admission, the 503 includes
`x-ess-mirror-reason`. The bounded labels are `metadata_timeout`,
`metadata_unavailable`, `mirror_unarmed`, `mirror_recovering` and
`mirror_not_ready`. Inspect both `checks.metadata` and `checks.data` on
`/health/ready`. Correlate failures with routing queue, local and peer
durations, checkpoint times, listener admission counters and cgroup memory
events. A 503 alone does not establish WAL pressure or a multipart failure.

**Mirror rejoin on Linux.** Verifying local blobs can fill the cgroup v2 file
cache while the peer needs to answer signed blob HEAD requests.
[Gaoxy 0.16.9](https://github.com/gsmlg-dev/gaoxy/issues/32) counts clean
inactive file pages as reclaimable against the local hard limit. Dirty pages,
writeback, ancestor limits and `memory.high` still constrain admission.

**Optional mirror checkpoints.** `ESS_MIRROR_CHECKPOINT_ENABLED` defaults to
`false`, which retains the full journal and revision history. To bound old
history, first test on disposable copies with representative memory and disk
limits. After the coordinated upgrade, quiesce writes, verify fresh offline
backups and set `ESS_MIRROR_CHECKPOINT_ENABLED=true` on **both** peers.
Wait for both to be mirrored and armed. On each host inspect
`/app/bin/ess rpc 'IO.inspect(Concord.Engine.Mirror.checkpoint_status())'`.
Check that `active` is true, `last_error` is nil and the generation and base
advance. Two successful cuts retire the original journal. Never delete WAL
or snapshot files manually. Once a ready anchor persists, disabling the flag
or downgrading in place is unsafe. Rollback requires restoring both backups
together and reconciling later writes.

**Live Mirror catalog.** The default `maps` preserves full ETS views. With
checkpoints enabled, set `ESS_MIRROR_CATALOG_BACKEND=ordered` for one
in-memory tree or `disk` for an in-memory key index and file-backed values.
Both select compact views. Restart to change the local backend. Test on an
isolated pair with the same limits, command version and maintenance settings
before changing a deployment. Verify `checkpoint.catalog.backend` and
`rows` through the RPC above on each member.

Disk mode needs a writable local filesystem beside the journal that supports
unlinking open files. Avoid tmpfs. Budget for page cache, pinned records and
a second file during rejoin. The unlinked file is rebuilt from the verified
checkpoint and committed WAL on restart. Inspect `checkpoint.catalog.bytes`
and `live_bytes` since directory listings omit it. Keep both recovery roots.

Concord retains a 1,024-revision window and schedules dirty checkpoints at
4,096 operations, 16 MiB of WAL or a periodic interval of 15 minutes with
`disk` and 60 seconds with other backends. The active WAL, journal and
history each have a 32 MiB budget. Each snapshot can be up to 512 MiB.
Allow space for retained generations, staging, recovery and the live metadata,
including operation receipts and jobs. These limits do not cap process memory.
The 28,584-object migration at 768 MiB per peer remains blocked. A Concord 3.3.1
test exceeded that budget with current metadata alone, even without history or
a WAL. See [Concord #132](https://github.com/gsmlg-dev/concord/issues/132), the
[Concord upgrade guide](https://github.com/gsmlg-dev/concord/blob/v3.4.1/docs/mirror-checkpoint.md)
and [ESS #37](https://github.com/gsmlg-opt/ex_storage_service/issues/37).

During a network partition, direct clients to one side until both journals
and object stores synchronize again. ESS requires paired acknowledgements for
autonomous metadata maintenance. Embedded applications must apply the same
rule to additional background writers. Selecting `ESS_MODE=mirror` opts into
the single-writer deployment contract. A common client address or client retry policy can
be provided by the deployment.

### Three-voter cluster

Standalone local storage remains the default with RF=1/W=1. Phase 4 also
supports a fixed, ordered three-voter Concord metadata cluster with static or
DNS discovery. Start every cluster BEAM with a distributed Erlang node name
and a non-default shared cookie. `ESS_NODE_ID` is the stable storage identity;
the transient Erlang process and PID are not used as voter identity.

On the first start of a completely empty cluster, set
`ESS_CLUSTER_BOOTSTRAP=true` on all three voters. After durable VSR state
exists, restart every voter with the flag false. Concord validates the stored
cluster configuration, replica identity, and ordered membership against the
runtime configuration. Membership reconfiguration is not supported in this
phase.

Phase 6 permits active-active public object writes only on cluster data nodes
when both `ESS_CLUSTER_DATA_PLANE_ENABLED=true` and
`ESS_PUBLIC_S3_ENABLED=true`. The default remains closed. Each PUT is staged
once, placed by deterministic rendezvous hashing, and becomes visible only
after the configured number of checksum-verified durable acknowledgements and
one atomic metadata transaction. RF=2/W=2 remains the strict cluster default.

Phase 7 lets either active API/data node serve a committed object. Reads prefer
a checksum-valid local CAS file, then preflight and lazily stream a ready remote
replica, including exact byte ranges. Missing object metadata remains a 404;
present metadata with no available replica is a 503. Full remote reads can tee
one bounded chunk at a time into local CAS for read repair. Partial ranges and
disconnected/incomplete streams do not publish repairs.

Phase 8 persists cross-cluster replication, repair, scrub, and cleanup work as
v2 outbox events and materializes them into independently leased jobs. Claim,
renewal, completion, and failure use Concord compare-and-swap transactions with
owner generation and fencing tokens. Data nodes dispatch eventual external S3
PUT/DELETE jobs with bounded concurrency and streaming request bodies;
metadata-only nodes do not start the dispatcher. Phase 9 assigns bounded
descriptor shards deterministically, repairs missing replicas, rate-limits
scrubs and rebalance, and retires draining/excess replicas only after Concord
still confirms RF. External S3 replication is disaster recovery only and never
counts toward cluster RF/W.

`GET /health` is liveness-only. `GET /health/ready` requires both a
quorum-confirmed metadata read and enough authenticated, healthy eligible data
nodes to satisfy W. `GET /health/status` returns a sanitized desired-versus-
actual replica summary and repair backlog. Local GC uses operation intents and
per-hash transactional locks so a writer and physical deletion cannot win the
same race; pending or unknown commits remain protected through the orphan
grace window.

The admin listener remains disabled in cluster mode, and metadata-role nodes
start no CAS, transfer tasks, S3 listener, or admin listener.

Increment `ESS_NODE_GENERATION` whenever a node's local storage is replaced so
stale acknowledgements cannot satisfy a new write. Node enabled/draining state,
zone, and capacity are persistent control-plane metadata; no high-frequency
heartbeat is written through Concord. Request-time transport attempts determine
availability. Cloud-cache bucket PUTs remain unavailable in cluster mode
because that legacy backend does not yet use the streaming quorum transaction
path.

Set `ESS_INTERNAL_ADVERTISED_URL` on each cluster data node to the private
HTTP(S) base URL peers can reach. The URL must not contain credentials, query,
fragment, or a non-root path. The bind address is numeric; when using the
loopback default, only local peers can connect. Never expose the internal port
to the public Internet. Use TLS or mTLS at the private deployment boundary;
when this release terminates TLS directly, both `ESS_INTERNAL_TLS_CERTFILE` and
`ESS_INTERNAL_TLS_KEYFILE` are required. HMAC remains mandatory in production
cluster mode: configure the same high-entropy `ESS_INTERNAL_SECRET` of at least
32 bytes on all three voters. Secret values are never included in configuration
errors or structured configuration inspection.

Run the isolated three-voter acceptance harness explicitly with:

```sh
PAGER=cat mix test apps/ex_storage_service/test/ex_storage_service/cluster/three_voter_cluster_test.exs --include cluster
```

The server also exposes bounded operator Mix tasks for metadata inventory and
migration, cluster status/bootstrap, blob locate/audit, repair planning and
enqueueing, and node drain/status:

```sh
PAGER=cat MIX_ENV=prod mix ess.metadata.schema_status --replication-factor 2
PAGER=cat MIX_ENV=prod mix ess.metadata.migrate_v2 --replication-factor 2
PAGER=cat MIX_ENV=prod mix ess.cluster.bootstrap
PAGER=cat MIX_ENV=prod mix ess.cluster.status
PAGER=cat MIX_ENV=prod mix ess.blob.locate SHA256
PAGER=cat MIX_ENV=prod mix ess.blob.audit --limit 100
PAGER=cat MIX_ENV=prod mix ess.repair.plan --shard 00 --limit 100
PAGER=cat MIX_ENV=prod mix ess.repair.run --shard 00 --limit 100
PAGER=cat MIX_ENV=prod mix ess.node.drain NODE_ID
PAGER=cat MIX_ENV=prod mix ess.node.status NODE_ID --limit 100
```

These tasks run inside a source checkout; they are not commands of the
standalone S3 client escript. Release-container equivalents, Concord backup
and restore steps, full-shard preflight requirements, and rollback boundaries
are documented in
[the standalone-to-cluster upgrade runbook](docs/operations/cluster-upgrade.md).
Public listings require a ready transactional listing index. Existing buckets
need the quiesced, backup-verified [resumable index build](docs/operations/listing-index.md)
before writers resume; legacy records and rollback artifacts are retained.
This procedure also converts legacy cloud-backed buckets: it verifies the
selected current object against the upstream service without requiring an
upstream-only body in local CAS. Historical cloud metadata and markers are
retained; hosted records keep their CAS/RF checks. Gateway configuration changes
or failed upstream verification keep the bucket gated. New backups declare
`hosted-and-pinned-v1` reference coverage; existing bundles retain their original
verification policy. See the runbook for the upgrade window and upstream-data
backup boundary.
The [S3 compatibility profile](docs/s3-compatibility.md) describes supported modes;
[hardening verification](docs/reports/s3-hardening-verification.md) records current
results and unresolved acceptance blockers.
Resource acceptance runners set private `E2E_RESOURCE_PYTHON` to the absolute
pinned interpreter and `E2E_RESOURCE_ROOT` to disposable observation output.
Their Port observer shares the BEAM's PID/mount namespace and records fresh
filesystem/RSS measurements alongside the original BEAM metric windows.
The original 100 ms coverage and resource bounds apply; observer shutdown is
verified before fixture cleanup. These variables configure test instrumentation.
The manual `resource-cadence-diagnostic.yml` workflow instruments both data observers
for an incomplete cluster-resource prefix. It preserves the original sampling,
coverage, quorum and resource limits; its artifacts cannot satisfy acceptance or
publication gates. Private instrumentation uses `ESS_DIAGNOSTIC_PINNED_PYTHON`
for the absolute pinned interpreter, `ESS_DIAGNOSTIC_EVIDENCE` for unique output,
and `ESS_OBSERVER_DIAGNOSTIC_ROOT` for private per-observer trace/socket files.
`ESS_DIAGNOSTIC_MODE` selects `probe-only` (default: compact thread CPU,
context-switch and schedstat brackets without ptrace or full per-probe snapshots)
or the retained intrusive `syscall-trace` mode. `filesystem-trace` combines
compact brackets with a raw filesystem syscall filter that excludes read/write
and futex tracing and decodes no paths or payloads. All modes require complete
delivery, original export verification and stopped identities; both traced modes
require natural trace completion. None certifies acceptance.
These variables do not configure production behavior. Workflow-local
`DIAGNOSTIC_LABEL` selects evidence paths; `ENABLE_SCHEDULER_ACCOUNTING`
optionally enables scheduler accounting on the disposable hosted VM and retains
readback. See [the diagnostic guide](e2e/diagnostics/resource_cadence/README.md).

The manual `completion-stage-diagnostic.yml` workflow runs original Phase 1 and
IAM checks on a disposable cluster, tracing only the second 32-request completion
race. Each node's trace is capped at 20 seconds and 4,096 events, with fixed stage
names and allowlisted error classifications. It excludes arguments, connection
data and arbitrary results, and retains drained shutdown receipts. The private
launcher reuses `ESS_DIAGNOSTIC_PINNED_PYTHON` and `ESS_DIAGNOSTIC_EVIDENCE` above.
This diagnostic cannot certify acceptance. See [the completion diagnostic guide](e2e/diagnostics/completion_stage/README.md).

Retained standalone startup failures keep the child exit status and bounded
allowlisted markers in `startup-failure.json`; full runtime logs remain private.
These markers are diagnostic observations, not a root-cause or acceptance claim.

Index diagnostics use test-only `ESS_INDEX_PROGRESS` for bounded JSONL progress
and `ESS_INDEX_SOURCE_SHA256` / `ESS_INDEX_SOURCE_HEAD` for source identity.
They do not change production storage settings.
The supported local A/B/C topology is in
[the three-node Compose example](deploy/cluster/README.md).

The versioned [`ex_storage_service`](https://hex.pm/packages/ex_storage_service)
Hex package contains only the embeddable core application, not the S3 or admin
applications. For embedding, set `ESS_AUTO_START=false`,
`ESS_PUBLIC_S3_ENABLED=false`, and
`ESS_WEB_ENABLED=false`, then add `ExStorageService.child_spec/1` to the host
supervision tree. The host may stop and restart that local instance without
stopping its own application. Concord/VSR remains shared application
infrastructure: Phase 3 supports one Concord metadata instance per BEAM, even
though local worker names are instance-scoped.

Concord 3 requires an explicit ordered VSR membership, including for a
standalone singleton. Configure the embedding host with the same singleton
shape used by this umbrella's `config/runtime.exs`:

```elixir
config :concord,
  data_dir: "/var/lib/my_app/ess/concord",
  vsr: [
    group_id: :ex_storage_service_metadata,
    replica_id: node(),
    members: [%{id: node(), endpoint: node()}],
    storage: :file,
    bootstrap: false
  ]
```

The S3 application is not currently published to Hex. A host that needs an
in-process S3 listener can use sibling path dependencies from a checkout:

```elixir
def deps do
  [
    {:ex_storage_service, path: "../ex_storage_service/apps/ex_storage_service"},
    {:ex_storage_service_s3, path: "../ex_storage_service/apps/ex_storage_service_s3"}
  ]
end
```

Configure the listener before the applications start. With core auto-start
disabled, the host remains responsible for supervising
`ExStorageService.child_spec/1`; the S3 application starts its own Gaoxy
listener:

```elixir
config :ex_storage_service,
  s3_port: 9000,
  s3_auth_enabled: false

config :ex_storage_service_s3,
  enabled: true
```

Enable S3 authentication in production and configure the core credentials as
described in the environment table above. Set `enabled: false` when the host
will supervise its own `Gaoxy.HTTP` child with
`plug: {ExStorageServiceS3.Router, []}` and the storage limits from
`ExStorageServiceS3.Application.children/1`.

The complete staged-write, deduplication, range-read, integrity-check, root
layout, backup, and upgrade contract is documented in
[`apps/ex_storage_service/README.md`](apps/ex_storage_service/README.md#embedding).

Embedded object operations should pass the validated `ExStorageService.Context`
as the `:context` option to `ExStorageService.ObjectService`. Filesystem workers
still use the application-level roots in this phase, so startup rejects a child
that combines per-child root overrides with any filesystem worker left enabled.
Configure split roots at the application/environment level to run those workers,
or disable them for a child whose roots differ.

`ESS_METADATA_SCHEMA=v2` enables the atomic metadata schema. Existing v1
records remain readable and are not migrated automatically. Once v2 records
have been written, an old binary cannot read them; rollback requires restoring
metadata from a pre-v2 backup. Set `ESS_METADATA_SCHEMA=v1` only as a
read-only compatibility decision before any v2 writes; object metadata
mutations are rejected instead of falling back to the unsafe legacy
multi-write sequence.

Concord 3.0 replaces Ra with Viewstamped Replication and does not read or
migrate Concord 2.x Ra storage. This application does not automatically migrate
ESS metadata schemas or Concord command formats. Before upgrading an installation
with existing metadata, retain a complete backup of the old metadata state and plan an
explicit export/restore boundary; starting the new binary creates or recovers
only the VSR state under `ESS_METADATA_ROOT`.

The core requires Concord `~> 3.4.1`. The lockfile selects matching Concord,
Viewstamped Replication and ExTurso 3.4.1 packages. File-backed VSR now replays
the WAL one frame at a time during recovery, preserving its existing WAL and
checkpoint formats. The packages retain the 3.1.2 fixes for
committed-prefix transition validation, primary-discovery read deadlines, native
range pagination and new-backup checksum portability. Version 3.1.4 makes supported
direct put/delete compatibility-view and observer updates incremental and bounds
ready singleton read allocation. Version 3.1.5 extends incremental view updates
to supported atomic transactions and avoids revalidating an unchanged retained
log on ready single-node reads. Version 3.1.6 bounds ready singleton runtime
writes through owned protocol transitions and an indexed retained log, and
rebinds transient local process identities when restoring backups. Version 3.1.7
extends owned transitions to normal multi-voter write/apply events and singleton
heartbeats, avoiding full retained-history rebuilding. Recovery, snapshots, state changes
and exceptional fallbacks retain validation.

Version 3.1.8's Turso engine serves key-only prefix/range pages from a covering
metadata index without fetching or decoding stored values after readiness.
Existing Turso-engine stores automatically backfill this projection in a one-time
transaction that reads current records; plan an upgrade window for large stores
and retain a verified backup. Original record/history blobs and revision counters
remain unchanged. The projection adds metadata storage and write work. For direct
Turso-engine consumers, before serving traffic,
`Concord.Turso.list(prefix: "", limit: 1, keys_only: true, timeout: :infinity)`
can finish the backfill without a finite deadline; a busy pool can still return
`{:error, :timeout}`. This internal projection update does not change ESS metadata
schemas or `ESS_CONCORD_COMMAND_VERSION`. ESS defaults to file-backed VSR, whose
storage and wire formats remain unchanged by these releases.

Versions 3.1.9 and 3.1.10 preserve admission and readiness deadlines for VSR
commands and Turso operations. Revision CAS and queued Turso lists remain opt-in;
ESS keeps its existing transaction API and command versions 0/1. Version 3.1.11
updates embedded Turso from 0.8.2 to 0.8.3. These dependency updates do not certify
ESS cluster, resource or listing acceptance; fresh full acceptance is required.

Version 3.1.12 also bounds normal owned multi-voter reads, barriers and late
acknowledgements without rebuilding retained history (Concord #112). Recovery,
state transfer and different-view paths retain exhaustive validation. Turso adds
revision-pinned prefix/range pages and atomic prefix replacement; ESS does not
enable these APIs in this upgrade. Existing Turso stores backfill historical
metadata projections and byte-seek indexes during readiness. Plan an upgrade
window and retain verified backups. Pre-3.1.12 touches discarded prior versions
that cannot be reconstructed; capture a snapshot revision only after all writers
upgrade. TTL visibility remains based on the current wall clock.

Version 3.1.13 clarifies the existing point-read contract: a non-nil `:revision`
returns the historical value even with `metadata: true`; snapshot Records come
from revision-bound lists. ESS continues to use current point Records and its
existing list API. Turso prefix replacement now permits 501 total puts, while
generic batches remain capped at 500 and lower configured limits still apply.
ESS does not enable prefix replacement or change command formats in this update.

Version 3.1.14 adds optional node-local Turso conditional bulk puts, with 500
total pairs, shared publication revisions and one operation deadline. Its VSR
and ExTurso runtime sources are unchanged from 3.1.13. ESS retains file-backed
VSR and does not enable this API. That release did not establish repairs for
the then-unresolved index, resource-observation or replica-repair acceptance failures.

Version 3.1.15 updates Concord's E2E-only HTTP client requirement to the 1.0 RC
series. Its production Elixir and native sources are unchanged from 3.1.14;
ESS retains its existing metadata APIs, command formats and release blockers.

Version 3.1.16 fixes the periodic VSR statistics stalls tracked in
[Concord #119](https://github.com/gsmlg-dev/concord/issues/119). Ordinary statistics
use incrementally maintained exact ETF byte counts and a bounded conflict sample;
recovery, snapshots, reconciliation and command admission retain exhaustive
validation. Derived statistics are rebuilt on recovery and do not change the v4
snapshot format. Version 3.1.17 retains this repair and adds byte-ordered Turso
indexes and optional node-local 32 MiB CAS admission. ESS keeps file-backed VSR,
its existing 16 MiB replicated admission and command formats 0/1. It does not
enable the optional Turso APIs. Version 3.1.18 updates embedded Turso to
0.9.0-pre.2 for FTS source-build compatibility with Rust 1.100.
Full current-source acceptance remains required before publication.

Version-one command admission still checks
representations. New backups declare deterministic ETF checksums;
verify restoration on the same OTP major before changing runtimes. Existing
legacy backups retain their original checksum rules: an invalid checksum stays
invalid, and affected backups must be recreated on their originating VM after
upgrading. Unknown checksum schemes are rejected.

`ESS_CONCORD_COMMAND_VERSION` defaults to `0` to preserve existing databases.
For an empty restore target, explicitly set it to `1` on every target voter
before restoration, and keep `1` through recovery, every restart and activation.
Command version `1` restores the revision-aware state required by ESS metadata
reads. Do not switch an existing version `0` database to `1` without an explicit
migration: quiesce writers, retain a verified backup and perform Concord's
legacy-state reconciliation before resuming writes. ESS never changes existing
command formats or reconciles legacy state automatically.

Production startup refuses insecure defaults for enabled listeners:

- `ESS_S3_AUTH_ENABLED` must be true when the S3 listener is enabled.
- `ESS_ADMIN_PASSWORD_HASH` must not be the default `admin` hash when the web listener is enabled.
- `SECRET_KEY_BASE` is required when the web listener is enabled.
- `ESS_MASTER_KEY` is always required.

Generate production secrets with:

```bash
mix phx.gen.secret 32   # ESS_MASTER_KEY
mix phx.gen.secret      # SECRET_KEY_BASE
```

## Development

### Requirements

- Elixir `>= 1.18.0` (Docker images pin Elixir `1.19.5`)
- Erlang/OTP 28 for CI parity
- Node.js 20+ and npm (or Bun) for the Duskmoon asset pipeline — installed automatically by `mix setup` via `duskmoon_npm`
- No standalone Tailwind CLI is required

### Commands

```bash
mix setup                             # Install deps, Duskmoon packages, DuskMoon bundle, and assets
mix phx.server                        # Start S3 API and admin portal with dev watchers
mix release ess                       # Build the production release (matches the Docker image)
mix assets.deploy                     # Build and digest assets for production
mix test                              # Run all tests
mix test apps/ex_storage_service/test     # Run core tests only
mix test apps/ex_storage_service_s3/test  # Run S3 API tests only
mix test apps/ex_storage_service_web/test # Run web tests only
mix test apps/ex_storage_service_cli/test # Run CLI tests only
mix test path/to/test.exs             # Run one test file
mix test path/to/test.exs:42          # Run one test
mix format                            # Format code
mix format --check-formatted          # Check formatting
mix compile --warnings-as-errors      # Compile with CI warning strictness
mix duskmoon_bundler.build            # Build frontend assets
mix do --app ex_storage_service_cli escript.build # Build the local ess CLI
```

### Asset Pipeline

The admin UI uses Duskmoon Bundler and DuskMoon:

- `duskmoon_bundler` builds JavaScript and Tailwind CSS from Elixir tooling.
- `duskmoon_npm` provides `mix npm.install` for packages such as `@duskmoon-dev/core`; it auto-discovers npm or Bun.
- The admin UI pins `duskmoon_phoenix` on Hex and npm and `@duskmoon-dev/core` on npm to the same version from [Duskmoon Web](https://github.com/duskmoon-dev/duskmoon-web).
- The root npm workspace lockfile supplies the Docker and CI asset builds.
- Assets live in `apps/ex_storage_service_web/assets/`.
- Static output is written to `apps/ex_storage_service_web/priv/static/assets/`.

<!-- TODO(upstream): duskmoon-dev/duskmoon-bundler#56
     WORKAROUND(upstream): duskmoon-dev/duskmoon-bundler#56 -->
When changing DuskMoon versions, regenerate both lockfiles with npm and check
that `npm ci` and `mix do --app ex_storage_service_web npm.install --frozen`
retain the `tailwindcss` peer imported by the admin stylesheet. This extra step
can be removed when a released [installer fix](https://github.com/duskmoon-dev/duskmoon-bundler/issues/56)
preserves required peers during upgrades.

### End-to-End Checks

For lightweight daily interoperability, run the sequential
standalone Boto3 profile with a private Python environment containing the pinned
`e2e/hardening-requirements.txt` clients:

```bash
PAGER=cat bash e2e/run_hardening_daily.sh /absolute/venv/bin/python unique-run
```

It checks normal S3 operations with small payloads, authentication and default
SDK checksums, and retains `daily.json` plus logs under
`docs/reports/s3-hardening/daily-unique-run/`. The closeout delivery requires all
original A01–A38 clauses, including isolated scale, resources, faults, cluster
and restoration. Historical daily evidence retains its narrower scope.

Run the small application contracts with
`PAGER=cat bash e2e/run_daily_unit_tests.sh all`; `core` and `cli` select package
contracts separately. Automatic correctness runs complete core/S3/transport/web
suites plus CLI contracts using `python3 e2e/run_correctness_tests.py --output
docs/reports/s3-hardening/unique-correctness`; `--extended` includes the full CLI
suite. Receipts contain selected files and actual per-application counts.
Release validation first requires candidate-specific full acceptance, then daily
HTTP checks and fresh package, escript and image verification.

The `e2e/` directory contains S3 compatibility checks that run against a local
server. See [e2e/README.md](e2e/README.md) for the exact environment setup and
commands.

For Docker deployment details beyond the quick examples above, see
[docs/deploy.md](docs/deploy.md).

## Coding Agents & Automation

This project includes [AGENTS.md](AGENTS.md), which documents repo-specific
instructions for terminal-based AI coding agents.

## End-to-End Testing

Black-box S3 compatibility checks live in [e2e/](e2e/). See
[e2e/README.md](e2e/README.md) for the local signed-S3 exercise and persistence
verification workflow and cloud-cache checks against a RustFS upstream. The
cloud-cache tests use the generic `s3_compat` provider with `mc`. The standalone
S3 compatibility harness uses Boto3.

Cloud-cache E2E upstream settings:

| Variable | Default | Purpose |
| --- | --- | --- |
| `RUSTFS_ENDPOINT` | `http://localhost:9100` | RustFS S3 API endpoint |
| `RUSTFS_ACCESS_KEY` | `rustfsadmin` | Test upstream access key |
| `RUSTFS_SECRET_KEY` | `rustfsadmin` | Test upstream secret key |
| `RUSTFS_BUCKET` | `upstream-e2e` | Test upstream bucket |

## CI/CD

Hosted jobs that reserve native journal ports use the official
`MIX_OS_CONCURRENCY_LOCK=0` within each isolated job, where Mix runs sequentially.
This avoids the Elixir 1.19.6 build-lock self-deadlock documented in
[elixir-lang/elixir#15761](https://github.com/elixir-lang/elixir/issues/15761)
and fixed upstream by [#15765](https://github.com/elixir-lang/elixir/pull/15765).
Native transfer-journal mutexes remain enabled. Shared checkouts with concurrent
Mix processes must retain the OS build lock; this is not a production setting.

GitHub Actions workflows include:

- **CI** (`ci.yml`) - compile with warnings as errors and check formatting
- **S3 Hardening** (`s3-hardening.yml`) - daily-use standalone checks by default; extended acceptance requires explicit manual selection
- **Test** (`test.yml`) - complete fast core, S3, transport and web correctness suites, retained CLI contracts and harness checks
- **CLI Compatibility** (`cli-compatibility.yml`) - verify a Linux package installation by default; manual `extended: true` retains full suites, resource/provider checks and the platform matrix
- **Build** (`build.yml`) - build Linux amd64 and arm64 images and publish a shared index with `edge` and source-SHA tags
- **Release** (`release.yml`) - the sole manual release entry, publishing all components with one version and canonical `v<version>` tag
- **E2E Test** (`e2e-test.yml`) - manually run the standalone signed-S3/admin exercise and restart persistence check
- **Cluster Integration** (`cluster-e2e.yml`) - manually run the retained three-voter and active-active failure/restart checks
- **Cloud Cache E2E** (`cloud-cache-e2e.yml`) - manually validate cloud cache against RustFS
- **Publish CLI** (`publish-cli.yml`) - reusable release job for `ex_storage_service_cli` and downloadable CLI assets
- **Publish core** (`publish-core.yml`) - reusable release job for the embeddable `ex_storage_service` package
- **Publish SDK** (`publish-sdk.yml`) - reusable release job for the standalone `ex_storage_service_sdk` package

Dispatch `release.yml` with the next available shared `version`, `git_ref` (the
full current `main` source SHA), and `acceptance_run_id` (a successful extended
`s3-hardening.yml` run for that exact SHA). It downloads and revalidates all
acceptance evidence after preparing the local version-only commit and before
pushing it or publishing artifacts. The workflow aligns all application versions,
validates the release, and publishes the GHCR image, all three Hex packages and CLI
assets under `v<version>`. It promotes the highest canonical stable version to
both the image's `latest` tag and GitHub's latest release. Older retries can
finish their versioned artifacts even after a newer stable tag exists.
Existing Hex versions are reused only when their verified payload exactly
matches the candidate. The earlier `cli-v0.6.8` release remains available for
historical download links; future releases use only `v<version>`.
[Verified v0.6.10](https://github.com/gsmlg-opt/ex_storage_service/releases/tag/v0.6.10)
includes the S3 daily-use hardening, both Hex packages, server image and CLI
assets. Daily tests, public package installation, downloaded CLI execution and
image verification are recorded in the
[v0.6.10 release report](docs/reports/s3-release-0.6.10.md).
[Historical v0.6.9](https://github.com/gsmlg-opt/ex_storage_service/releases/tag/v0.6.9)
includes both Hex packages, the server image and CLI assets; exact source,
checksums and public runtime evidence are in the
[release verification report](docs/cli/compatibility/release-verification.md).

## License

Copyright (c) 2025 GSMLG
