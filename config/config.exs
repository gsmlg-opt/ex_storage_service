import Config

build_value = fn name ->
  case System.get_env(name) do
    value when value in [nil, ""] -> nil
    value -> value
  end
end

git_value = fn args ->
  with git when not is_nil(git) <- System.find_executable("git"),
       {value, 0} <- System.cmd(git, args, stderr_to_stdout: true) do
    String.trim(value)
  else
    _ -> nil
  end
end

config :ex_storage_service_web, :build_info,
  environment: config_env(),
  git_ref: build_value.("ESS_BUILD_GIT_REF") || git_value.(["rev-parse", "--abbrev-ref", "HEAD"]),
  git_sha: build_value.("ESS_BUILD_GIT_SHA") || git_value.(["rev-parse", "HEAD"]),
  build_time: build_value.("ESS_BUILD_TIME")

config :ex_storage_service_web, ExStorageServiceWeb.Endpoint,
  url: [host: "localhost"],
  adapter: Gaoxy.PhoenixAdapter,
  # Reserve the native HTTP/2 budget; WebSockAdapter retains its 10 MB frame limit.
  http: [
    protocols: [:http2, :http1],
    h2c: :prior_knowledge,
    limits: %{max_bytes: 256 * 1024 * 1024}
  ],
  render_errors: [
    formats: [html: ExStorageServiceWeb.ErrorHTML, json: ExStorageServiceWeb.ErrorJSON],
    layout: false
  ],
  pubsub_server: ExStorageService.PubSub,
  live_view: [signing_salt: "ess_live_view"]

config :ex_storage_service, :json_library, Jason
config :ex_storage_service, :s3_region, "us-east-1"

# Always expose download bodies as streams; callers decide whether to buffer them.
# http_fetch 1.0.0-rc.11+ derives its Content-Encoding decode cap as 10 x the
# streaming threshold, which a threshold of 0 would turn into a 0-byte cap (every
# gzip body, e.g. npm metadata during asset builds, fails with
# :decoded_body_too_large). Keep http_fetch's normal 50 MB bound explicitly.
config :http_fetch, streaming_threshold: 0, max_decoded_body_size: 50_000_000

config :duskmoon_bundler,
  entry: Path.expand("../apps/ex_storage_service_web/assets/js/app.js", __DIR__),
  root: Path.expand("../apps/ex_storage_service_web/assets", __DIR__),
  outdir: Path.expand("../apps/ex_storage_service_web/priv/static/assets", __DIR__),
  resolve_dirs: [Path.expand("../deps", __DIR__), Path.expand("../node_modules", __DIR__)],
  target: :es2022,
  tailwind: [
    css: Path.expand("../apps/ex_storage_service_web/assets/css/app.css", __DIR__),
    sources: [
      %{
        base: Path.expand("../apps/ex_storage_service_web/lib/", __DIR__),
        pattern: "**/*.{ex,heex}"
      },
      %{
        base: Path.expand("../apps/ex_storage_service_web/assets/", __DIR__),
        pattern: "**/*.{js,ts,jsx,tsx}"
      },
      %{base: Path.expand("../deps/duskmoon_phoenix/lib", __DIR__), pattern: "**/*.{ex,heex}"},
      %{base: Path.expand("../deps/duskmoon_phoenix/assets/js", __DIR__), pattern: "**/*.js"}
    ]
  ]

# Concord configuration
config :concord,
  data_dir: "/tmp/ex_storage_service/concord",
  vsr: [
    group_id: :ex_storage_service_metadata,
    replica_id: node(),
    members: [%{id: node(), endpoint: node()}],
    bootstrap: false
  ],
  http: [enabled: false],
  prometheus_enabled: false

config :logger, :console,
  format: "$time $metadata[$level] $message\n",
  metadata: [:request_id]

config :phoenix, :json_library, Jason

import_config "#{config_env()}.exs"
