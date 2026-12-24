defmodule ExStorageServiceWeb.MixProject do
  use Mix.Project

  def project do
    [
      app: :ex_storage_service_web,
      version: "0.10.10",
      build_path: "../../_build",
      config_path: "../../config/config.exs",
      deps_path: "../../deps",
      lockfile: "../../mix.lock",
      elixir: ">= 1.18.0",
      elixirc_paths: elixirc_paths(Mix.env()),
      start_permanent: Mix.env() == :prod,
      listeners: [Phoenix.CodeReloader],
      aliases: aliases(),
      deps: deps()
    ]
  end

  def application do
    [
      mod: {ExStorageServiceWeb.Application, []},
      extra_applications: [:logger, :runtime_tools]
    ]
  end

  defp elixirc_paths(:test), do: ["lib", "test/support"]
  defp elixirc_paths(_), do: ["lib"]

  defp deps do
    [
      {:ex_storage_service, in_umbrella: true},
      {:ex_storage_service_s3, in_umbrella: true},
      {:gaoxy_http, "~> 0.16"},
      {:websock_adapter, "~> 0.16", hex: :gaoxy_websock_adapter, override: true},
      {:phoenix, "~> 1.8"},
      {:phoenix_live_view, "~> 1.2"},
      {:phoenix_html, "~> 4.4"},
      {:lazy_html, "~> 0.1"},
      {:phoenix_live_dashboard, "~> 0.9"},
      {:formata, "~> 0.4"},
      {:phoenix_live_reload, "~> 1.7", only: :dev},
      # MDEx 0.16 requires applications to supply the parser used in release images.
      {:mdex, "~> 0.16"},
      {:mdex_native, "~> 0.5"},
      {:duskmoon_bundler, "~> 10.1"},
      {:duskmoon_phoenix, "~> 2.8"}
    ]
  end

  defp aliases do
    [
      setup: ["deps.get", "assets.setup", "assets.build"],
      "assets.setup": ["npm.install"],
      "assets.build": ["duskmoon_bundler.build"],
      "assets.deploy": ["duskmoon_bundler.build", "phx.digest"]
    ]
  end
end
