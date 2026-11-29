defmodule ExStorageService.Cluster.MirrorBlobsTest do
  use ExUnit.Case, async: true

  alias ExStorageService.BlobStore.LocalCAS
  alias ExStorageService.Cluster.{BlobDescriptor, MirrorBlobs, Node}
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
