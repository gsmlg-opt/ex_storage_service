defmodule ExStorageServiceCluster.ApplicationTest do
  use ExUnit.Case, async: true

  alias ExStorageServiceCluster.{Application, InternalAuth, ReplayCache, Router}

  @base_opts [
    enabled: true,
    secret: "phase5-test-secret-at-least-32-bytes",
    node_id: "data-a",
    node_generation: 1,
    blob_store_opts: [root: "/tmp/unused", tmp_dir: "/tmp/unused-stage"],
    max_blob_size: 1_024,
    bind: {127, 0, 0, 1},
    port: 19_100
  ]

  test "disabled and metadata-derived configurations start no listener" do
    assert Application.children(enabled: false) == []
  end

  test "enabled data nodes start replay protection before the private listener" do
    assert [
             {ReplayCache, replay_opts},
             {Gaoxy.HTTP, http_opts}
           ] = Application.children(@base_opts)

    assert replay_opts[:table] == InternalAuth.ReplayTable
    assert http_opts[:id] == Router
    assert http_opts[:plug] |> elem(0) == Router
    assert http_opts[:ip] == {127, 0, 0, 1}
    assert http_opts[:port] == 19_100
    assert http_opts[:transport] == :tcp
    assert http_opts[:protocols] == [:http1]

    assert http_opts[:http_limits] == %{
             max_body_bytes: 1_024,
             max_read_chunk: 65_536,
             request_timeout: :infinity,
             read_timeout: 60_000,
             write_timeout: 60_000
           }

    assert {:ok, spec} = Gaoxy.HTTP.service_spec(http_opts)
    assert spec.handler_options.http_limits.header_timeout == 5_000
    assert spec.limits.max_bytes == 64 * 1_024 * 1_024
  end

  test "TLS certificate and key use Gaoxy's private HTTP/1 listener" do
    tls = %{certfile: "/run/ess/cert.pem", keyfile: "/run/ess/key.pem"}
    [_cache, {Gaoxy.HTTP, options}] = Application.children(Keyword.put(@base_opts, :tls, tls))

    assert options[:transport] == :tls
    assert options[:tls] == tls
    assert options[:protocols] == [:http1]
    assert options[:ip] == {127, 0, 0, 1}
  end

  test "retains custom inactivity and object-size bounds without a whole-transfer deadline" do
    opts = Keyword.merge(@base_opts, read_timeout: 120_000, max_blob_size: 2_147_483_648)
    [_cache, {Gaoxy.HTTP, options}] = Application.children(opts)

    assert options[:http_limits].read_timeout == 120_000
    assert options[:http_limits].max_body_bytes == 2_147_483_648
    assert options[:http_limits].request_timeout == :infinity
    assert options[:limits].max_bytes == 64 * 1_024 * 1_024
    assert {_router, router_opts} = options[:plug]
    assert router_opts[:read_timeout] == 120_000
  end

  test "an omitted bind address remains private loopback" do
    [_cache, {Gaoxy.HTTP, options}] = Application.children(Keyword.delete(@base_opts, :bind))

    assert options[:ip] == {127, 0, 0, 1}
  end

  # ESS #37 / gaoxy#32. A cold rejoin hashes local CAS files before issuing
  # private HEAD requests. Replay the receiving peer's cgroup v2 observation.
  test "private listener admission credits clean inactive cache during mirror rejoin" do
    [_, {Gaoxy.HTTP, opts}] = Application.children(@base_opts)
    window = opts[:http_limits].max_read_chunk

    assert admission(window, 0, 0) == :ok
    assert admission(window, 44_974_080, 0) == {:error, :system_memory_pressure}
    assert admission(window, 0, 44_974_080) == {:error, :system_memory_pressure}
  end

  defp admission(window, dirty, writeback) do
    alias Gaoxy.ResourceBudget.{Safety, SystemMemory}

    limit = 768 * 1_024 * 1_024

    detection =
      SystemMemory.select(2 * limit, [limit], %{controller_locations: [{:v2, "/leaf", "/leaf"}]})

    files = %{
      "/proc/meminfo" => "MemAvailable: 1048576 kB\n",
      "/leaf/memory.max" => Integer.to_string(limit),
      "/leaf/memory.high" => "max",
      "/leaf/memory.current" => "797827072",
      "/leaf/memory.stat" => """
      file 356573184
      inactive_file 44974080
      file_dirty #{dirty}
      file_writeback #{writeback}
      """
    }

    {:ok, sample} =
      Safety.detect(detection, platform: {:unix, :linux}, read_file: &Map.fetch(files, &1))

    usage = %{retained_bytes: 0, temporary_bytes: window, pending_processes: 0}
    Safety.check(usage, Map.put(sample, :retained_baseline, 0), limit, sample.sampled_at, %{})
  end
end
