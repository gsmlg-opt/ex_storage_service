import Config

data_root =
  System.get_env(
    "ESS_DATA_ROOT",
    if(config_env() == :test,
      do: "/tmp/ex_storage_service/test_data",
      else: "/tmp/ex_storage_service/data"
    )
  )

s3_auth_enabled_value = System.get_env("ESS_S3_AUTH_ENABLED", "false") |> String.downcase()
s3_auth_enabled? = s3_auth_enabled_value in ["1", "true", "yes", "on"]

s3_list_buckets_mode =
  case System.get_env("ESS_S3_LIST_BUCKETS_MODE", "aws") do
    "aws" -> :aws
    "minio" -> :minio
    value -> raise "ESS_S3_LIST_BUCKETS_MODE must be aws or minio, got: #{inspect(value)}"
  end

parse_boolean = fn variable, default ->
  case System.get_env(variable, default) |> String.downcase() do
    value when value in ["1", "true", "yes", "on"] -> true
    value when value in ["0", "false", "no", "off"] -> false
    value -> raise "#{variable} must be a boolean, got: #{inspect(value)}"
  end
end

parse_positive_integer = fn variable, default ->
  value = System.get_env(variable, default)

  case Integer.parse(value) do
    {integer, ""} when integer > 0 -> integer
    _ -> raise "#{variable} must be an integer greater than or equal to 1, got: #{inspect(value)}"
  end
end

parse_port = fn variable, default ->
  value = System.get_env(variable, default)

  case Integer.parse(value) do
    {port, ""} when port >= 1 and port <= 65_535 ->
      port

    _other ->
      raise "#{variable} must be an integer between 1 and 65535, got: #{inspect(value)}"
  end
end

parse_ip_address = fn variable, default ->
  value = System.get_env(variable, default)

  case :inet.parse_address(String.to_charlist(value)) do
    {:ok, address} -> address
    {:error, :einval} -> raise "#{variable} must be an IPv4 or IPv6 address"
  end
end

optional_env = fn variable ->
  case System.get_env(variable) do
    nil -> nil
    "" -> nil
    value -> value
  end
end

auto_start? = parse_boolean.("ESS_AUTO_START", "true")
instance = System.get_env("ESS_INSTANCE", "default")
blob_root = System.get_env("ESS_BLOB_ROOT", Path.join(data_root, "cas"))
tmp_root = System.get_env("ESS_TMP_ROOT", Path.join(blob_root, "tmp"))
ra_root = System.get_env("ESS_RA_ROOT", Path.join(data_root, "ra"))
metadata_root = System.get_env("ESS_METADATA_ROOT", Path.join(data_root, "concord"))

mode =
  case System.get_env("ESS_MODE", "standalone") |> String.downcase() do
    "standalone" -> :standalone
    "cluster" -> :cluster
    "mirror" -> :mirror
    value -> raise "ESS_MODE must be standalone, cluster, or mirror, got: #{inspect(value)}"
  end

mirror_catalog_backend =
  case System.get_env("ESS_MIRROR_CATALOG_BACKEND", "maps") do
    "maps" ->
      :maps

    "ordered" ->
      :ordered

    "disk" ->
      :disk

    value ->
      raise "ESS_MIRROR_CATALOG_BACKEND must be maps, ordered or disk, got: #{inspect(value)}"
  end

if mirror_catalog_backend != :maps and mode != :mirror do
  raise "ESS_MIRROR_CATALOG_BACKEND=#{mirror_catalog_backend} requires ESS_MODE=mirror"
end

concord_command_version =
  case System.get_env("ESS_CONCORD_COMMAND_VERSION", if(mode == :mirror, do: "1", else: "0")) do
    "0" -> 0
    "1" -> 1
    value -> raise "ESS_CONCORD_COMMAND_VERSION must be 0 or 1, got: #{inspect(value)}"
  end

distributed? = mode in [:cluster, :mirror]
mirror_default = to_string(mode == :mirror)
web_enabled? = parse_boolean.("ESS_WEB_ENABLED", to_string(mode != :mirror))

public_s3_enabled? =
  parse_boolean.("ESS_PUBLIC_S3_ENABLED", if(mode == :cluster, do: "false", else: "true"))

node_role =
  case System.get_env("ESS_NODE_ROLE", "data") |> String.downcase() do
    "data" -> :data
    "metadata" -> :metadata
    value -> raise "ESS_NODE_ROLE must be data or metadata, got: #{inspect(value)}"
  end

cluster_topology =
  case System.get_env("ESS_CLUSTER_TOPOLOGY", if(distributed?, do: "static", else: "none"))
       |> String.downcase() do
    "none" -> :none
    "static" -> :static
    "dns" -> :dns
    value -> raise "ESS_CLUSTER_TOPOLOGY must be none, static, or dns, got: #{inspect(value)}"
  end

node_id = System.get_env("ESS_NODE_ID", if(distributed?, do: "", else: "default"))
node_generation = parse_positive_integer.("ESS_NODE_GENERATION", "1")
node_enabled? = parse_boolean.("ESS_NODE_ENABLED", "true")
node_draining? = parse_boolean.("ESS_NODE_DRAINING", "false")
node_zone = optional_env.("ESS_NODE_ZONE")

node_capacity =
  case optional_env.("ESS_NODE_CAPACITY") do
    nil -> nil
    _value -> parse_positive_integer.("ESS_NODE_CAPACITY", "1")
  end

cluster_name =
  System.get_env("ESS_CLUSTER_NAME", if(distributed?, do: "", else: "ex_storage_service"))

parse_cluster_members = fn value ->
  value
  |> String.split(",", trim: true)
  |> Enum.map(fn entry ->
    case String.split(entry, "=", parts: 2) do
      [id, endpoint] when id != "" and endpoint != "" ->
        %{id: id, endpoint: String.to_atom(endpoint)}

      _ ->
        raise "ESS_CLUSTER_MEMBERS must use ordered id=node@host entries, got: #{inspect(entry)}"
    end
  end)
end

cluster_members =
  case {mode, System.get_env("ESS_CLUSTER_MEMBERS")} do
    {:standalone, _value} -> []
    {_, nil} -> []
    {_, value} -> parse_cluster_members.(value)
  end

cluster_seeds =
  case {mode, cluster_topology, System.get_env("ESS_CLUSTER_SEEDS")} do
    {:standalone, _topology, _value} ->
      []

    {_, :static, nil} ->
      cluster_members
      |> Enum.map(& &1.endpoint)
      |> Enum.reject(&(&1 == node()))

    {_, :static, value} ->
      value
      |> String.split(",", trim: true)
      |> Enum.map(&String.to_atom/1)

    {_, :dns, nil} ->
      []

    {_, :dns, value} ->
      String.split(value, ",", trim: true)

    {_, :none, _value} ->
      []
  end

cluster_bootstrap? = parse_boolean.("ESS_CLUSTER_BOOTSTRAP", "false")

internal_transport_enabled? = distributed? and node_role == :data
internal_bind = parse_ip_address.("ESS_INTERNAL_BIND", "127.0.0.1")
internal_port = parse_port.("ESS_INTERNAL_PORT", "9100")
internal_advertised_url = optional_env.("ESS_INTERNAL_ADVERTISED_URL")
internal_secret = optional_env.("ESS_INTERNAL_SECRET")
internal_tls_certfile = optional_env.("ESS_INTERNAL_TLS_CERTFILE")
internal_tls_keyfile = optional_env.("ESS_INTERNAL_TLS_KEYFILE")
internal_auth_skew_seconds = parse_positive_integer.("ESS_INTERNAL_AUTH_SKEW_SECONDS", "300")

internal_tls =
  case {internal_tls_certfile, internal_tls_keyfile} do
    {nil, nil} ->
      nil

    {certfile, keyfile} when is_binary(certfile) and is_binary(keyfile) ->
      %{certfile: certfile, keyfile: keyfile}

    _partial ->
      raise "ESS_INTERNAL_TLS_CERTFILE and ESS_INTERNAL_TLS_KEYFILE must be configured together"
  end

max_object_size = 5 * 1024 * 1024 * 1024

metadata_schema =
  case System.get_env("ESS_METADATA_SCHEMA", "v2") |> String.downcase() do
    "v1" -> :v1
    "v2" -> :v2
    value -> raise "ESS_METADATA_SCHEMA must be v1 or v2, got: #{inspect(value)}"
  end

instance_config = [
  auto_start: auto_start?,
  instance: instance,
  mode: mode,
  node_role: node_role,
  node_id: node_id,
  node_generation: node_generation,
  node_enabled: node_enabled?,
  node_draining: node_draining?,
  node_zone: node_zone,
  node_capacity: node_capacity,
  cluster_name: cluster_name,
  cluster_topology: cluster_topology,
  cluster_members: cluster_members,
  cluster_seeds: cluster_seeds,
  cluster_bootstrap: cluster_bootstrap?,
  erlang_node: node(),
  erlang_cookie: Node.get_cookie(),
  internal_bind: internal_bind,
  internal_port: internal_port,
  internal_advertised_url: internal_advertised_url,
  internal_secret: internal_secret,
  internal_tls_certfile: internal_tls_certfile,
  internal_tls_keyfile: internal_tls_keyfile,
  internal_auth_skew_seconds: internal_auth_skew_seconds,
  data_root: data_root,
  blob_root: blob_root,
  tmp_root: tmp_root,
  ra_root: ra_root,
  metadata_root: metadata_root,
  web_enabled: web_enabled?,
  workers: %{
    repair:
      parse_boolean.(
        "ESS_REPAIR_ENABLED",
        if(distributed? and node_role == :data, do: "true", else: "false")
      ),
    scrub:
      parse_boolean.(
        "ESS_SCRUB_ENABLED",
        if(distributed? and node_role == :data, do: "true", else: "false")
      )
  },
  replication_factor:
    parse_positive_integer.("ESS_REPLICATION_FACTOR", if(distributed?, do: "2", else: "1")),
  write_quorum: parse_positive_integer.("ESS_WRITE_QUORUM", if(distributed?, do: "2", else: "1")),
  allow_degraded_writes: parse_boolean.("ESS_ALLOW_DEGRADED_WRITES", mirror_default),
  replica_concurrency: parse_positive_integer.("ESS_REPLICA_CONCURRENCY", "4"),
  repair_concurrency: parse_positive_integer.("ESS_REPAIR_CONCURRENCY", "2"),
  orphan_grace_seconds: parse_positive_integer.("ESS_ORPHAN_GRACE_SECONDS", "86400"),
  cluster_data_plane_enabled: parse_boolean.("ESS_CLUSTER_DATA_PLANE_ENABLED", mirror_default),
  public_s3_enabled: public_s3_enabled?,
  metadata_schema: metadata_schema
]

# Compute the well-known default admin password hash once at the top so it can
# be referenced both in the config block and in the prod guard below.
default_admin_hash = Base.encode16(:crypto.hash(:sha256, "admin"), case: :lower)

# Concord 3 uses an explicit singleton Viewstamped Replication configuration
# for standalone mode. A singleton can initialize empty storage and recover
# durable storage with bootstrap disabled.
mirror_path = Path.join(metadata_root, "mirror")

if mode == :mirror do
  if File.exists?(Path.join(metadata_root, "vsr")) do
    raise "mirror mode requires a separate metadata root from an existing VSR store"
  end

  unless Node.alive?() and Node.get_cookie() != :nocookie and length(cluster_members) == 2 and
           Enum.count(cluster_members, &(&1.id == node_id and &1.endpoint == node())) == 1 and
           length(Enum.uniq_by(cluster_members, & &1.id)) == 2 and
           length(Enum.uniq_by(cluster_members, & &1.endpoint)) == 2 do
    raise "mirror mode requires two distinct ordered ESS_CLUSTER_MEMBERS including this node"
  end

  if concord_command_version != 1, do: raise("mirror mode requires ESS_CONCORD_COMMAND_VERSION=1")
  peer = Enum.find(cluster_members, &(&1.endpoint != node()))

  # Negotiating checkpoints persists a new storage format on both peers.
  # Never opt an existing full-journal pair in just because it upgraded.
  # TODO(upstream): gsmlg-dev/concord#132 — verify live catalog memory and
  # cold recovery under the target limit before approving constrained mirrors.
  checkpoint? = parse_boolean.("ESS_MIRROR_CHECKPOINT_ENABLED", "false")

  if mirror_catalog_backend != :maps and not checkpoint? do
    raise "ESS_MIRROR_CATALOG_BACKEND=#{mirror_catalog_backend} requires ESS_MIRROR_CHECKPOINT_ENABLED=true"
  end

  config :concord,
    data_dir: metadata_root,
    mirror: [
      group: {cluster_name, Enum.map(cluster_members, &{&1.id, &1.endpoint})},
      peer: peer.endpoint,
      primary: hd(cluster_members).endpoint,
      path: mirror_path,
      assume_single_writer: true,
      command_version: concord_command_version,
      checkpoint: checkpoint?,
      catalog_backend: mirror_catalog_backend,
      bootstrap: cluster_bootstrap?,
      replication_hook: ExStorageService.Cluster.MirrorBlobs
    ]
else
  if File.exists?(mirror_path) do
    raise "existing mirror metadata requires ESS_MODE=mirror"
  end

  concord_vsr =
    case mode do
      :standalone ->
        [
          group_id: :ex_storage_service_metadata,
          replica_id: node(),
          members: [%{id: node(), endpoint: node()}],
          storage: :file,
          command_version: concord_command_version,
          bootstrap: false
        ]

      :cluster ->
        [
          group_id: cluster_name,
          replica_id: node_id,
          members: cluster_members,
          transport: :distribution,
          storage: :file,
          storage_path: Path.join(metadata_root, "vsr"),
          command_version: concord_command_version,
          bootstrap: cluster_bootstrap?
        ]
    end

  config :concord, data_dir: metadata_root, vsr: concord_vsr
end

config :ex_storage_service,
  auto_start: auto_start?,
  data_root: data_root,
  blob_root: blob_root,
  tmp_root: tmp_root,
  ra_root: ra_root,
  metadata_root: metadata_root,
  node_role: node_role,
  cluster_transport: ExStorageServiceCluster.Transport.HTTP,
  instance_config: instance_config,
  s3_port:
    String.to_integer(
      System.get_env("ESS_S3_PORT", if(config_env() == :test, do: "9001", else: "9000"))
    ),
  admin_port:
    String.to_integer(
      System.get_env("ESS_ADMIN_PORT", if(config_env() == :test, do: "4002", else: "4900"))
    ),
  s3_auth_enabled: s3_auth_enabled?,
  s3_list_buckets_mode: s3_list_buckets_mode,
  s3_region: System.get_env("ESS_S3_REGION", "us-east-1"),
  root_admin_user: System.get_env("ESS_ADMIN_USER", "admin"),
  root_admin_password_hash: System.get_env("ESS_ADMIN_PASSWORD_HASH", default_admin_hash),
  master_key:
    System.get_env("ESS_MASTER_KEY") ||
      if(config_env() != :prod,
        # Fixed dev/test key so encrypted secrets in Concord survive restarts.
        # NEVER use this value in production — set ESS_MASTER_KEY instead.
        do: Base.encode64("ex_storage_service_dev_master_key!!"),
        else: nil
      ),
  multipart_gc_interval: :timer.hours(1),
  multipart_max_age: :timer.hours(24),
  sync_interval: :timer.seconds(30),
  max_object_size: max_object_size,
  max_part_size: max_object_size,
  # The S3 minimum part size (5 MiB) applies to every part but the last. It is
  # disabled in the test env so multipart mechanics tests can use tiny parts.
  min_part_size: if(config_env() == :test, do: 0, else: 5 * 1024 * 1024)

cluster_data_plane_enabled? =
  Keyword.fetch!(instance_config, :cluster_data_plane_enabled)

config :ex_storage_service_s3,
  enabled:
    public_s3_enabled? and node_role == :data and
      (mode == :standalone or cluster_data_plane_enabled?)

config :ex_storage_service_web, enabled: web_enabled? and node_role == :data

config :ex_storage_service_cluster,
  enabled: internal_transport_enabled?,
  allow_compose: mode == :mirror,
  allow_inventory: mode == :mirror,
  repair_corrupt_blob: mode == :mirror,
  bind: internal_bind,
  port: internal_port,
  advertised_url: internal_advertised_url,
  secret: internal_secret,
  auth_skew_seconds: internal_auth_skew_seconds,
  tls: internal_tls,
  node_id: node_id,
  node_generation: node_generation,
  blob_store_opts: [
    root: blob_root,
    tmp_dir: Path.join(tmp_root, "uploads"),
    managed_staging: [instance: instance, node_id: node_id]
  ],
  # The replicated body of a completed multipart upload can exceed the single PUT limit.
  max_blob_size: if(mode == :mirror, do: 5 * 1024 * 1024 * 1024 * 1024, else: max_object_size)

if config_env() == :prod do
  if distributed? and (is_nil(internal_secret) or byte_size(internal_secret) < 32) do
    raise """
    ESS_INTERNAL_SECRET must contain at least 32 bytes in production cluster mode.

    Configure the same high-entropy shared secret on every cluster node.
    """
  end

  # ── Security guardrail 1: S3 auth must be explicitly enabled ───────────────
  if public_s3_enabled? and not s3_auth_enabled? do
    raise """
    ESS_S3_AUTH_ENABLED must be set to "true" in production.

    Allowing unauthenticated S3 access in production is a critical security risk.
    Set ESS_S3_AUTH_ENABLED=true in your environment or Docker compose file.
    """
  end

  # ── Security guardrail 2: reject the well-known default admin password ──────
  configured_admin_hash = System.get_env("ESS_ADMIN_PASSWORD_HASH", default_admin_hash)

  if web_enabled? and configured_admin_hash == default_admin_hash do
    raise """
    ESS_ADMIN_PASSWORD_HASH must be explicitly set in production.

    Do not use the default "admin" password. Generate a hash with:

        echo -n "your-secure-password" | sha256sum | awk '{print $1}'

    Then set ESS_ADMIN_PASSWORD_HASH to that value.
    """
  end

  master_key =
    System.get_env("ESS_MASTER_KEY") ||
      raise """
      environment variable ESS_MASTER_KEY is missing.
      You can generate one by calling: mix phx.gen.secret 32
      """

  config :ex_storage_service, master_key: master_key

  if web_enabled? do
    secret_key_base =
      System.get_env("SECRET_KEY_BASE") ||
        raise """
        environment variable SECRET_KEY_BASE is missing.
        You can generate one by calling: mix phx.gen.secret
        """

    host = System.get_env("PHX_HOST", "localhost")
    port = String.to_integer(System.get_env("ESS_ADMIN_PORT", "4900"))

    config :ex_storage_service_web, ExStorageServiceWeb.Endpoint,
      url: [host: host, port: 443, scheme: "https"],
      http: [
        ip: {0, 0, 0, 0, 0, 0, 0, 0},
        port: port
      ],
      secret_key_base: secret_key_base,
      server: true
  end
end
