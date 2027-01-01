defmodule ExStorageService.Cluster.DataReadinessTest do
  use ExUnit.Case, async: true

  alias ExStorageService.Cluster.{DataReadiness, Health, Node}
  alias ExStorageService.{Context, InstanceConfig}

  defmodule MembershipStub do
    def members(_config, opts), do: {:ok, Keyword.fetch!(opts, :members)}
  end

  defmodule TransportStub do
    def health(_context, node, opts) do
      if node.node_id in Keyword.get(opts, :healthy_nodes, []), do: :ok, else: {:error, :down}
    end
  end

  defmodule SurvivorBackend do
    def status(_opts), do: {:ok, %{state: :degraded, leader: node(), armed: true}}
  end

  defmodule Routes do
    def status(opts) do
      send(self(), {:route, opts})
      [result | rest] = Process.get(__MODULE__)
      Process.put(__MODULE__, rest)
      result
    end
  end

  @paired {:ok, %{state: :mirrored, leader: :primary, armed: true, peer_armed: true}}

  test "one fresh mirrored route per health call still checks both physical stores" do
    opts = mirror_options()
    Process.put(Routes, [@paired, @paired, @paired, @paired])
    assert {:ok, _} = Health.readiness(opts)
    assert_received {:route, [timeout: 1_000]}
    refute_received {:route, _}

    for bad <- [
          Keyword.put(opts, :transport_opts, healthy_nodes: []),
          put_in(opts, [:context, Access.key(:config), Access.key(:node_generation)], 2),
          Keyword.put(opts, :local_storage_checker, fn _ ->
            {:error, :storage_engine_not_running}
          end)
        ] do
      assert {:error, %{checks: %{metadata: %{ready: true}, data: %{ready: false}}}} =
               Health.readiness(bad)

      assert_received {:route, [timeout: 1_000]}
      refute_received {:route, _}
    end
  end

  test "survivors and legacy routes need a fresh data probe and failures remain independent" do
    opts = mirror_options()
    fenced = {:ok, %{state: :mirrored, leader: :primary, armed: true, peer_armed: false}}

    for status <- [
          %{state: :degraded, leader: node(), armed: true},
          %{state: :recovering, leader: node(), armed: true},
          %{state: :mirrored, leader: :primary}
        ] do
      Process.put(Routes, [{:ok, status}, fenced])

      assert {:error, %{checks: %{metadata: %{ready: true}, data: %{reason: "mirror_not_ready"}}}} =
               Health.readiness(opts)
    end

    Process.put(Routes, [{:error, :timeout}, @paired, fenced, @paired])

    for reason <- ["timeout", "mirror_not_ready"] do
      assert {:error, %{checks: %{metadata: %{reason: ^reason}, data: %{ready: true}}}} =
               Health.readiness(opts)
    end

    assert Process.get(Routes) == []
  end

  test "custom metadata cannot provide the data route and custom providers still run" do
    opts = mirror_options()
    Process.put(Routes, [{:error, :timeout}, @paired, @paired])

    assert {:error, %{checks: %{metadata: %{ready: true}, data: %{reason: "timeout"}}}} =
             Health.readiness(Keyword.put(opts, :metadata_checker, fn _ -> @paired end))

    provider = fn _, _ -> {:error, :provider_failure} end

    assert {:error, %{checks: %{metadata: %{ready: true}, data: %{reason: "provider_failure"}}}} =
             Health.readiness(Keyword.put(opts, :data_health_provider, provider))

    assert {:error, %{checks: %{metadata: %{ready: true}, data: %{reason: "custom_failure"}}}} =
             Health.readiness(
               Keyword.put(opts, :data_checker, fn _ -> {:error, :custom_failure} end)
             )
  end

  defp mirror_options do
    ctx = context()

    [
      context: %{ctx | config: %{ctx.config | mode: :mirror}},
      backend: Routes,
      membership: MembershipStub,
      transport: TransportStub,
      local_storage_checker: fn _ -> :ok end,
      transport_opts: [healthy_nodes: ["node-b"]],
      membership_opts: [members: [member("node-a"), member("node-b")]]
    ]
  end

  test "only the eligible local disk counts on a surviving mirror node" do
    ctx = context()
    mirror = %{ctx | config: %{ctx.config | mode: :mirror}}

    opts = [
      backend: SurvivorBackend,
      membership: MembershipStub,
      transport: TransportStub,
      local_storage_checker: fn _ -> :ok end,
      transport_opts: [healthy_nodes: ["node-b"]],
      membership_opts: [members: [member("node-a"), member("node-b")]]
    ]

    assert {:ok, %{healthy_nodes: 1, required_write_quorum: 1}} =
             DataReadiness.check(mirror, opts)

    members = [member("node-a", draining: true), member("node-b")]

    assert {:error, {:insufficient_healthy_nodes, %{healthy: 0, required: 1}}} =
             DataReadiness.check(mirror, put_in(opts, [:membership_opts, :members], members))
  end

  defmodule BlockingTransportStub do
    def health(_context, node, opts) do
      send(Keyword.fetch!(opts, :owner), {:health_probe_started, node.node_id, self()})

      receive do
        :release -> :ok
      end
    end
  end

  test "strict W becomes unavailable when fewer than W eligible nodes are healthy" do
    context = context()
    members = [member("node-a"), member("node-b"), member("node-c", role: :metadata)]

    opts = [
      membership: MembershipStub,
      transport: TransportStub,
      local_storage_checker: fn _context -> :ok end,
      membership_opts: [members: members],
      transport_opts: [healthy_nodes: []]
    ]

    assert {:error, {:insufficient_healthy_nodes, %{healthy: 1, required: 2}}} =
             DataReadiness.check(context, opts)

    assert {:ok, %{healthy_nodes: 2, required_write_quorum: 2}} =
             DataReadiness.check(
               context,
               put_in(opts, [:transport_opts, :healthy_nodes], ["node-b"])
             )
  end

  test "draining and disabled nodes do not satisfy the write quorum" do
    context = context()

    members = [
      member("node-a"),
      member("node-b", draining: true),
      member("node-c", enabled: false)
    ]

    assert {:error, {:insufficient_healthy_nodes, %{healthy: 1, required: 2}}} =
             DataReadiness.check(context,
               membership: MembershipStub,
               transport: TransportStub,
               local_storage_checker: fn _context -> :ok end,
               membership_opts: [members: members],
               transport_opts: [healthy_nodes: ["node-b", "node-c"]]
             )
  end

  test "remote health probes run concurrently under the replica task supervisor" do
    context = context()
    members = [member("node-a"), member("node-b"), member("node-c")]
    owner = self()

    task =
      Task.async(fn ->
        DataReadiness.check(context,
          membership: MembershipStub,
          transport: BlockingTransportStub,
          local_storage_checker: fn _context -> :ok end,
          membership_opts: [members: members],
          transport_opts: [owner: owner],
          probe_timeout: 1_000
        )
      end)

    assert_receive {:health_probe_started, "node-b", node_b}
    assert_receive {:health_probe_started, "node-c", node_c}
    send(node_b, :release)
    send(node_c, :release)

    assert {:ok, %{healthy_nodes: 3}} = Task.await(task)
  end

  defp context do
    {:ok, config} = InstanceConfig.new(auto_start: false)

    context =
      Context.new(%{
        config
        | mode: :cluster,
          node_id: "node-a",
          node_generation: 1,
          replication_factor: 2,
          write_quorum: 2
      })

    %{context | replica_task_supervisor: start_supervised!(Task.Supervisor)}
  end

  defp member(node_id, opts \\ []) do
    %{
      mod_revision: :erlang.phash2(node_id),
      node: %Node{
        schema: 2,
        node_id: node_id,
        generation: 1,
        role: Keyword.get(opts, :role, :data),
        erlang_endpoint: :"#{node_id}@127.0.0.1",
        internal_endpoint: "http://#{node_id}.internal:9100",
        enabled: Keyword.get(opts, :enabled, true),
        draining: Keyword.get(opts, :draining, false),
        zone: nil,
        capacity: nil,
        updated_at: "2026-07-29T00:00:00Z"
      }
    }
  end
end
