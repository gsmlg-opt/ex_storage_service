defmodule ExStorageService.Cluster.WriteCoordinatorTest do
  use ExUnit.Case, async: true

  alias ExStorageService.BlobStore.LocalCAS
  alias ExStorageService.Cluster.{Node, ReplicaAck, WriteCoordinator}
  alias ExStorageService.{Context, InstanceConfig}

  defmodule Transport do
    @behaviour ExStorageService.Cluster.Transport

    def head_blob(_context, node, hash, opts) do
      send(
        Keyword.fetch!(opts, :test_pid),
        {:head, node.node_id, hash, Keyword.fetch!(opts, :request_id)}
      )

      if Keyword.get(opts, :block, false) do
        send(Keyword.fetch!(opts, :test_pid), {:blocked_transfer, self()})
        receive do: (:release -> :ok)
      end

      Process.sleep(Keyword.get(opts, :delay_ms, 0))

      case Keyword.get(opts, :head_result, :missing) do
        :missing ->
          {:error, :not_found}

        :present ->
          {:ok,
           %{
             hash: hash,
             size: Keyword.fetch!(opts, :size),
             node_id: node.node_id,
             node_generation: node.generation,
             verified_at: 1,
             fencing_or_request_id: Keyword.fetch!(opts, :request_id)
           }}
      end
    end

    def compose_blob(_context, node, descriptor, manifest, opts) do
      send(opts[:test_pid], {:compose, manifest, opts[:request_id]})

      case opts[:compose_result] do
        :ok -> {:ok, ack(node, descriptor, opts, node.generation)}
        :wrong_generation -> {:ok, ack(node, descriptor, opts, node.generation + 1)}
        error -> {:error, error}
      end
    end

    def put_blob(_context, node, _source, descriptor, opts) do
      send(
        Keyword.fetch!(opts, :test_pid),
        {:put, node.node_id, descriptor.hash, Keyword.fetch!(opts, :request_id)}
      )

      case Keyword.get(opts, :put_result, :ok) do
        :fail ->
          {:error, :unavailable}

        :wrong_generation ->
          {:ok, ack(node, descriptor, opts, node.generation + 1)}

        :ok ->
          {:ok, ack(node, descriptor, opts, node.generation)}
      end
    end

    def open_blob(_context, _node, _hash, _range, _opts), do: {:error, :unsupported}
    def delete_blob(_context, _node, _hash, _opts), do: {:error, :unsupported}
    def health(_context, _node, _opts), do: :ok

    defp ack(node, descriptor, opts, generation) do
      %ReplicaAck{
        node_id: node.node_id,
        node_generation: generation,
        hash: descriptor.hash,
        size: descriptor.size,
        verified_at: 1,
        fencing_or_request_id: Keyword.fetch!(opts, :request_id)
      }
    end
  end

  @tag :tmp_dir
  test "strict RF=2/W=2 returns two verified acknowledgements", %{tmp_dir: tmp_dir} do
    context = context(tmp_dir)
    body = "quorum-write"
    {:ok, staged} = LocalCAS.stage(body, Context.blob_store_options(context))

    assert {:ok,
            %{
              durability: :strict,
              configured_write_quorum: 2,
              required_write_quorum: 2,
              achieved_replica_count: 2,
              missing_node_ids: [],
              acknowledgements: acknowledgements,
              ready_blob: %{hash: hash}
            }} =
             WriteCoordinator.ensure_blob(context, staged,
               placement_records: records(),
               transport: Transport,
               operation_id: "strict-op",
               transport_opts: [test_pid: self(), size: byte_size(body)]
             )

    assert Enum.map(acknowledgements, & &1.node_id) == ["node-a", "node-b"]
    assert File.read!(LocalCAS.blob_path(hash, Context.blob_store_options(context))) == body
    assert_received {:put, "node-b", ^hash, _request_id}
  end

  @tag :tmp_dir
  test "emits one low-cardinality quorum result event", %{tmp_dir: tmp_dir} do
    context = context(tmp_dir)
    body = "quorum-telemetry"
    {:ok, staged} = LocalCAS.stage(body, Context.blob_store_options(context))
    handler_id = "write-coordinator-test-#{System.unique_integer([:positive])}"

    :ok =
      :telemetry.attach(
        handler_id,
        [:ex_storage_service, :cluster, :quorum, :stop],
        fn event, measurements, metadata, test_pid ->
          send(test_pid, {event, measurements, metadata})
        end,
        self()
      )

    on_exit(fn -> :telemetry.detach(handler_id) end)

    assert {:ok, _evidence} =
             WriteCoordinator.ensure_blob(context, staged,
               placement_records: records(),
               transport: Transport,
               operation_id: "telemetry-op",
               transport_opts: [test_pid: self(), size: byte_size(body)]
             )

    assert_received {[:ex_storage_service, :cluster, :quorum, :stop],
                     %{
                       duration: duration,
                       configured_write_quorum: 2,
                       achieved_replica_count: 2
                     }, %{result: :ok}}

    assert is_integer(duration)
    assert duration >= 0
  end

  @tag :tmp_dir
  test "strict W=2 never succeeds with one durable replica", %{tmp_dir: tmp_dir} do
    context = context(tmp_dir)
    body = "strict-failure"
    {:ok, staged} = LocalCAS.stage(body, Context.blob_store_options(context))

    assert {:error, :blob_write_quorum_unavailable} =
             WriteCoordinator.ensure_blob(context, staged,
               placement_records: records(),
               transport: Transport,
               operation_id: "strict-failure-op",
               transport_opts: [test_pid: self(), size: byte_size(body), put_result: :fail]
             )

    assert File.exists?(LocalCAS.blob_path(staged.hash, Context.blob_store_options(context)))
  end

  @tag :tmp_dir
  test "verified HEAD deduplicates content without a body transfer", %{tmp_dir: tmp_dir} do
    context = context(tmp_dir)
    body = "deduplicated"
    {:ok, staged} = LocalCAS.stage(body, Context.blob_store_options(context))

    assert {:ok, %{achieved_replica_count: 2}} =
             WriteCoordinator.ensure_blob(context, staged,
               placement_records: records(),
               transport: Transport,
               operation_id: "dedupe-op",
               transport_opts: [
                 test_pid: self(),
                 size: byte_size(body),
                 head_result: :present
               ]
             )

    assert_received {:head, "node-b", _hash, _request_id}
    refute_received {:put, "node-b", _hash, _request_id}
  end

  @tag :tmp_dir
  test "probe and upload use distinct authentication-safe request ids", %{tmp_dir: tmp_dir} do
    context = context(tmp_dir)
    body = "request-id-contract"
    {:ok, staged} = LocalCAS.stage(body, Context.blob_store_options(context))

    assert {:ok, %{achieved_replica_count: 2}} =
             WriteCoordinator.ensure_blob(context, staged,
               placement_records: records(),
               transport: Transport,
               operation_id: "caller:id/with unsafe characters",
               transport_opts: [test_pid: self(), size: byte_size(body)]
             )

    assert_received {:head, "node-b", _hash, head_request_id}
    assert_received {:put, "node-b", _hash, put_request_id}
    assert head_request_id != put_request_id
    assert ExStorageService.Cluster.RequestId.valid?(head_request_id)
    assert ExStorageService.Cluster.RequestId.valid?(put_request_id)
  end

  @tag :tmp_dir
  test "degraded writes are explicit and retain mandatory repair evidence", %{tmp_dir: tmp_dir} do
    context = context(tmp_dir, true)
    body = "degraded"
    {:ok, staged} = LocalCAS.stage(body, Context.blob_store_options(context))

    assert {:ok,
            %{
              durability: :degraded,
              configured_write_quorum: 2,
              required_write_quorum: 1,
              achieved_replica_count: 1,
              missing_node_ids: ["node-b"]
            }} =
             WriteCoordinator.ensure_blob(context, staged,
               placement_records: records(),
               transport: Transport,
               operation_id: "degraded-op",
               transport_opts: [test_pid: self(), size: byte_size(body), put_result: :fail]
             )
  end

  @tag :tmp_dir
  test "mirror composes a prepared multipart replica with verified acknowledgement and bounded PUT fallback",
       %{tmp_dir: tmp_dir} do
    context = mirror_context(tmp_dir)
    manifest = String.duplicate("a", 64)

    ensure = fn result ->
      {:ok, staged} = LocalCAS.stage("multipart-#{result}", Context.blob_store_options(context))

      WriteCoordinator.ensure_blob(context, staged,
        placement_records: records(),
        transport: Transport,
        transport_opts: [test_pid: self(), multipart_manifest: manifest, compose_result: result],
        mirror_status: fn ->
          {:ok, %{leader: node(), armed: true, peer_armed: true, state: :mirrored}}
        end
      )
    end

    assert {:ok, %{achieved_replica_count: 2}} = ensure.(:ok)
    assert_received {:compose, ^manifest, _}
    refute_received {:put, _, _, _}

    for unavailable <- [:not_found, :checksum_mismatch] do
      assert {:ok, %{achieved_replica_count: 2}} = ensure.(unavailable)
      assert_received {:compose, ^manifest, compose_id}
      assert_received {:put, "node-b", _, put_id}
      refute compose_id == put_id
    end

    for invalid <- [:unauthorized, :wrong_generation] do
      assert {:error, _} = ensure.(invalid)
      assert_received {:compose, ^manifest, _}
      refute_received {:put, _, _, _}
    end
  end

  @tag :tmp_dir
  test "a healthy mirror still requires both acknowledgements when the blob listener fails",
       %{tmp_dir: tmp_dir} do
    context = mirror_context(tmp_dir)
    {:ok, staged} = LocalCAS.stage("healthy mirror", Context.blob_store_options(context))

    assert {:error, :blob_write_quorum_unavailable} =
             WriteCoordinator.ensure_blob(context, staged,
               placement_records: records(),
               transport: Transport,
               transport_opts: [test_pid: self(), put_result: :fail],
               mirror_status: fn ->
                 {:ok, %{leader: node(), armed: true, peer_armed: true, state: :mirrored}}
               end,
               replication_factor: 1,
               write_quorum: 1,
               allow_degraded_writes: true
             )

    assert_received {:put, "node-b", _hash, _request_id}
  end

  @tag :tmp_dir
  test "only the metadata owner can make a degraded mirror write", %{tmp_dir: tmp_dir} do
    context = mirror_context(tmp_dir)
    {:ok, staged} = LocalCAS.stage("owner copy", Context.blob_store_options(context))

    assert {:ok, %{durability: :degraded, missing_node_ids: ["node-b"]}} =
             WriteCoordinator.ensure_blob(context, staged,
               placement_records: records(),
               transport: Transport,
               transport_opts: [test_pid: self()],
               mirror_status: fn ->
                 {:ok, %{leader: node(), armed: true, peer_armed: false, state: :degraded}}
               end,
               allow_degraded_writes: false
             )

    refute_received {:head, _id, _hash, _request_id}

    {:ok, staged} = LocalCAS.stage("follower copy", Context.blob_store_options(context))

    assert {:error, :blob_write_quorum_unavailable} =
             WriteCoordinator.ensure_blob(context, staged,
               placement_records: records(),
               transport: Transport,
               transport_opts: [test_pid: self(), put_result: :fail],
               mirror_status: fn ->
                 {:ok, %{leader: :other_node, armed: false, peer_armed: true, state: :recovering}}
               end
             )
  end

  @tag :tmp_dir
  test "stale node generations cannot satisfy quorum", %{tmp_dir: tmp_dir} do
    context = context(tmp_dir)
    body = "stale-generation"
    {:ok, staged} = LocalCAS.stage(body, Context.blob_store_options(context))

    assert {:error, :invalid_replica_ack} =
             WriteCoordinator.ensure_blob(context, staged,
               placement_records: records(),
               transport: Transport,
               operation_id: "stale-op",
               transport_opts: [
                 test_pid: self(),
                 size: byte_size(body),
                 put_result: :wrong_generation
               ]
             )
  end

  @tag :tmp_dir
  test "concurrent writers wait for bounded replica supervisor capacity", %{tmp_dir: tmp_dir} do
    supervisor = start_supervised!({Task.Supervisor, max_children: 2})
    context = %{context(tmp_dir) | replica_task_supervisor: supervisor}
    parent = self()

    results =
      1..32
      |> Task.async_stream(
        fn n ->
          {:ok, staged} = LocalCAS.stage("writer-#{n}", Context.blob_store_options(context))

          WriteCoordinator.ensure_blob(context, staged,
            placement_records: records(),
            transport: Transport,
            operation_id: "bounded-writer-#{n}",
            transport_opts: [test_pid: parent, size: staged.size, delay_ms: 10]
          )
        end,
        max_concurrency: 32,
        timeout: 10_000
      )
      |> Enum.to_list()

    assert length(results) == 32
    assert Enum.all?(results, &match?({:ok, {:ok, %{achieved_replica_count: 2}}}, &1))
    assert Task.Supervisor.children(supervisor) == []
  end

  @tag :tmp_dir
  test "cancelled writer terminates its admitted transfer", %{tmp_dir: tmp_dir} do
    supervisor = start_supervised!({Task.Supervisor, max_children: 1})
    context = %{context(tmp_dir) | replica_task_supervisor: supervisor}
    {:ok, staged} = LocalCAS.stage("cancelled", Context.blob_store_options(context))
    parent = self()

    writer =
      Task.async(fn ->
        WriteCoordinator.ensure_blob(context, staged,
          placement_records: records(),
          transport: Transport,
          operation_id: "cancelled-op",
          transport_opts: [test_pid: parent, size: staged.size, block: true]
        )
      end)

    assert_receive {:blocked_transfer, transfer}, 1_000
    monitor = Process.monitor(transfer)
    Task.shutdown(writer, :brutal_kill)
    assert_receive {:DOWN, ^monitor, :process, ^transfer, :killed}, 1_000
    refute Process.alive?(transfer)
  end

  defp context(tmp_dir, allow_degraded \\ false) do
    members = [
      %{id: "node-a", endpoint: :"node-a@127.0.0.1"},
      %{id: "node-b", endpoint: :"node-b@127.0.0.1"},
      %{id: "node-c", endpoint: :"node-c@127.0.0.1"}
    ]

    {:ok, config} =
      InstanceConfig.new(
        mode: :cluster,
        node_role: :data,
        node_id: "node-a",
        node_generation: 7,
        cluster_name: "write-test",
        cluster_topology: :static,
        cluster_members: members,
        cluster_seeds: [:"node-b@127.0.0.1", :"node-c@127.0.0.1"],
        erlang_node: :"node-a@127.0.0.1",
        erlang_cookie: :write_test_cookie,
        internal_advertised_url: "http://node-a.internal:9100",
        public_s3_enabled: true,
        web_enabled: false,
        cluster_data_plane_enabled: true,
        replication_factor: 2,
        write_quorum: 2,
        allow_degraded_writes: allow_degraded,
        data_root: Path.join(tmp_dir, "data"),
        blob_root: Path.join(tmp_dir, "blob"),
        tmp_root: Path.join(tmp_dir, "tmp")
      )

    Context.new(config)
  end

  defp mirror_context(tmp_dir) do
    context = context(tmp_dir, true)
    %{context | config: %{context.config | mode: :mirror}}
  end

  defp records do
    [
      %{node: node("node-a", 7, :data, "http://node-a.internal:9100"), mod_revision: 11},
      %{node: node("node-b", 9, :data, "http://node-b.internal:9100"), mod_revision: 12},
      %{node: node("node-c", 4, :metadata, nil), mod_revision: 13}
    ]
  end

  defp node(id, generation, role, endpoint) do
    %Node{
      schema: 2,
      node_id: id,
      generation: generation,
      role: role,
      erlang_endpoint: String.to_atom("#{id}@127.0.0.1"),
      internal_endpoint: endpoint,
      enabled: true,
      draining: false,
      zone: nil,
      capacity: nil,
      updated_at: "2026-07-27T00:00:00Z"
    }
  end
end
