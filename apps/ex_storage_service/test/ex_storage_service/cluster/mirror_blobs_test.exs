defmodule ExStorageService.Cluster.MirrorBlobsTest do
  use ExUnit.Case, async: true

  alias ExStorageService.BlobStore.LocalCAS
  alias ExStorageService.Cluster.{BlobDescriptor, MirrorBlobs, MirrorInventory, Node}
  alias ExStorageService.Context
  alias ExStorageService.Metadata.Keys

  defmodule PeerStore do
    def head_blob(_context, peer, hash, []) do
      opts = [root: peer.internal_endpoint, pack_module: nil]

      with :ok <- LocalCAS.verify(hash, opts),
           {:ok, %{size: size}} <- LocalCAS.stat(hash, opts) do
        {:ok, %{node_id: peer.node_id, node_generation: peer.generation, hash: hash, size: size}}
      end
    end

    def open_blob(_context, peer, hash, nil, _opts),
      do: LocalCAS.open(hash, nil, root: peer.internal_endpoint, pack_module: nil)
  end

  defmodule BatchPeer do
    def verify_inventory(_context, peer, descriptors, []) do
      send(peer.internal_endpoint, {:verify, self(), Enum.map(descriptors, & &1.hash)})

      receive do
        {:reply, result} -> result
      after
        2_000 -> {:error, :timeout}
      end
    end

    def head_blob(_context, peer, hash, []) do
      send(peer.internal_endpoint, {:head, hash})
      {:ok, %{node_id: peer.node_id, node_generation: peer.generation, hash: hash, size: 1}}
    end
  end

  @tag :tmp_dir
  test "inventory checks remain bounded and cover the final partial batch", %{tmp_dir: root} do
    {context, peer, records} = batch_fixture(root, 67)

    task =
      Task.async(fn -> MirrorBlobs.recover_records(context, peer, records, BatchPeer, :batch) end)

    assert_receive {:verify, first, a}, 2_000
    assert_receive {:verify, second, b}, 2_000
    refute_receive {:verify, _, _}, 75
    send(first, {:reply, :ok})
    send(second, {:reply, :ok})
    assert_receive {:verify, last, c}, 2_000
    send(last, {:reply, :ok})
    assert :ok = Task.await(task)
    assert Enum.sort(a ++ b ++ c) == Enum.sort(Enum.map(records, & &1.descriptor.hash))
    assert Enum.sort(Enum.map([a, b, c], &length/1)) == [3, 32, 32]
    refute_receive {:head, _}
  end

  def record_inventory(_event, measurements, metadata, pid),
    do: send(pid, {:inventory, measurements, metadata})

  @tag :tmp_dir
  test "a lone small record still uses negotiated verification and reports bounded metrics", %{
    tmp_dir: root
  } do
    {context, peer, records} = batch_fixture(root, 1)
    handler = make_ref()
    event = [:ex_storage_service, :cluster, :mirror_inventory, :stop]
    :ok = :telemetry.attach(handler, event, &__MODULE__.record_inventory/4, self())
    on_exit(fn -> :telemetry.detach(handler) end)

    task =
      Task.async(fn -> MirrorBlobs.recover_records(context, peer, records, BatchPeer, :batch) end)

    assert_receive {:verify, worker, [_]}, 2_000
    send(worker, {:reply, :ok})
    assert :ok = Task.await(task)
    assert_receive {:inventory, %{objects: 1, workers: 2, duration: duration}, metadata}
    assert duration >= 0
    assert metadata == %{protocol: :batch, outcome: :ok}
    refute_received {:head, _}
  end

  @tag :tmp_dir
  test "failed authentication cannot downgrade to individual checks", %{tmp_dir: root} do
    {context, peer, records} = batch_fixture(root, 2)

    task =
      Task.async(fn -> MirrorBlobs.recover_records(context, peer, records, BatchPeer, :batch) end)

    assert_receive {:verify, worker, _}, 2_000
    send(worker, {:reply, {:error, :unauthorized}})
    assert {:error, :mirror_blob_recovery_failed} = Task.await(task)
    refute_receive {:head, _}
  end

  @tag :tmp_dir
  test "legacy peers and explicit mismatches verify every object individually", %{tmp_dir: root} do
    {context, peer, records} = batch_fixture(root, 2)
    assert :ok = MirrorBlobs.recover_records(context, peer, records, BatchPeer, :individual)
    for %{descriptor: %{hash: hash}} <- records, do: assert_receive({:head, ^hash})

    task =
      Task.async(fn -> MirrorBlobs.recover_records(context, peer, records, BatchPeer, :batch) end)

    assert_receive {:verify, worker, _}, 2_000
    send(worker, {:reply, {:error, :inventory_mismatch}})
    assert :ok = Task.await(task)
    for %{descriptor: %{hash: hash}} <- records, do: assert_receive({:head, ^hash})
  end

  test "large blobs stay on the single-object streaming path" do
    small = %{size: 65_536}
    large = %{size: 65_537}

    assert [[^small, ^small], [^large], [^large], [^small]] =
             MirrorInventory.groups([small, small, large, large, small], :batch)
  end

  @tag :tmp_dir
  test "a corrupt local batch is repaired and the loss of both copies fails closed", %{
    tmp_dir: root
  } do
    {context, peer, records} = batch_fixture(root, 3)
    peer = %{peer | internal_endpoint: Path.join(root, "other")}
    opts = Context.direct_blob_store_options(context)
    remote = [root: peer.internal_endpoint, pack_module: nil]

    for %{descriptor: %{hash: hash}} <- records do
      dest = LocalCAS.blob_path(hash, remote)
      File.mkdir_p!(Path.dirname(dest))
      File.cp!(LocalCAS.blob_path(hash, opts), dest)
    end

    hash = List.last(records).descriptor.hash
    File.write!(LocalCAS.blob_path(hash, opts), <<99>>)
    assert :ok = MirrorBlobs.recover_records(context, peer, records, PeerStore, :batch)
    assert :ok = LocalCAS.verify(hash, opts)

    File.rm!(LocalCAS.blob_path(hash, opts))
    File.rm!(LocalCAS.blob_path(hash, remote))

    assert {:error, :mirror_blob_recovery_failed} =
             MirrorBlobs.recover_records(context, peer, records, PeerStore, :batch)
  end

  defp batch_fixture(root, count) do
    {:ok, context} = Context.default()
    config = %{context.config | repair_concurrency: 2}
    context = %{context | config: config, blob_root: root, tmp_root: Path.join(root, "tmp")}
    peer = %{Node.from_config(config) | node_id: "peer", internal_endpoint: self()}
    opts = Context.direct_blob_store_options(context)

    records =
      for index <- 1..count do
        hash = Base.encode16(:crypto.hash(:sha256, <<index>>), case: :lower)
        path = LocalCAS.blob_path(hash, opts)
        File.mkdir_p!(Path.dirname(path))
        File.write!(path, <<index>>)

        %{
          descriptor: %BlobDescriptor{
            schema: 2,
            hash: hash,
            size: 1,
            algorithm: :sha256,
            desired_replication_factor: 2,
            created_at: DateTime.utc_now()
          }
        }
      end

    {context, peer, records}
  end

  test "a metadata replica requires the published local CAS file" do
    {:ok, context} = Context.default()
    opts = Context.direct_blob_store_options(context)
    {:ok, staged} = LocalCAS.stage(:crypto.strong_rand_bytes(32), opts)

    on_exit(fn ->
      _ = LocalCAS.discard(staged, opts)
      _ = LocalCAS.delete(staged.hash, opts)
    end)

    key = Keys.blob(staged.hash)
    records = [{key, %{hash: staged.hash, size: staged.size}}]

    assert MirrorBlobs.tracks_key?(key)
    refute MirrorBlobs.tracks_key?(Keys.blob_location(staged.hash, "node-a"))
    assert :ok = MirrorBlobs.before_commit([], node())

    assert {:error, :blob_write_quorum_unavailable} =
             MirrorBlobs.before_replicate(records, :peer)

    assert {:ok, _ready} = LocalCAS.commit(staged, opts)
    assert :ok = MirrorBlobs.before_commit(records, node())
    assert :ok = MirrorBlobs.before_replicate(records, :peer)

    assert {:error, :blob_write_quorum_unavailable} =
             MirrorBlobs.before_commit([{key, %{hash: staged.hash, size: 0}}], node())
  end

  @tag :tmp_dir
  test "rejoin repairs a corrupt owner copy and fails when both copies are gone", %{tmp_dir: root} do
    {:ok, context} = Context.default()
    context = %{context | blob_root: Path.join(root, "owner"), tmp_root: Path.join(root, "tmp")}
    local_opts = Context.direct_blob_store_options(context)

    peer = %{
      Node.from_config(context.config)
      | node_id: "remote-peer",
        internal_endpoint: Path.join(root, "peer")
    }

    peer_opts = [
      root: peer.internal_endpoint,
      tmp_dir: Path.join(root, "peer-stage"),
      pack_module: nil
    ]

    body = "both copies must verify before promotion"
    {:ok, peer_staged} = LocalCAS.stage(body, peer_opts)
    assert {:ok, _} = LocalCAS.commit(peer_staged, peer_opts)

    descriptor = %BlobDescriptor{
      schema: 2,
      hash: peer_staged.hash,
      algorithm: :sha256,
      size: peer_staged.size,
      desired_replication_factor: 2,
      created_at: DateTime.utc_now()
    }

    local_path = LocalCAS.blob_path(descriptor.hash, local_opts)
    File.mkdir_p!(Path.dirname(local_path))
    File.write!(local_path, :binary.copy("x", descriptor.size))

    assert :ok = MirrorBlobs.recover_blob(context, peer, descriptor, PeerStore)
    assert :ok = LocalCAS.verify(descriptor.hash, local_opts)
    assert File.read!(local_path) == body
    assert :ok = LocalCAS.delete(descriptor.hash, local_opts)
    assert :ok = LocalCAS.delete(descriptor.hash, peer_opts)

    assert {:error, :mirror_blob_recovery_failed} =
             MirrorBlobs.recover_blob(context, peer, descriptor, PeerStore)
  end
end
