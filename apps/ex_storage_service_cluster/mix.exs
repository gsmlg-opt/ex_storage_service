defmodule ExStorageServiceCluster.MixProject do
  use Mix.Project

  def project do
    [
      app: :ex_storage_service_cluster,
      version: "0.10.10",
      build_path: "../../_build",
      config_path: "../../config/config.exs",
      deps_path: "../../deps",
      lockfile: "../../mix.lock",
      elixir: ">= 1.18.0",
      elixirc_paths: elixirc_paths(Mix.env()),
      start_permanent: Mix.env() == :prod,
      deps: deps()
    ]
  end

  def application do
    [
      mod: {ExStorageServiceCluster.Application, []},
      extra_applications: [:logger, :crypto]
    ]
  end

  defp elixirc_paths(:test), do: ["lib", "test/support"]
  defp elixirc_paths(_), do: ["lib"]

  defp deps do
    [
      {:ex_storage_service, in_umbrella: true},
      {:gaoxy_http, "~> 0.16"},
      {:plug, "~> 1.21"}
    ]
  end
end
