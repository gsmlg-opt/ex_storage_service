defmodule ExStorageService.Cluster.MirrorBlobs do
  @moduledoc """
  Keeps Concord mirror eligibility tied to durable local object bytes.

  Hosted object versions and multipart parts publish a CAS descriptor in
  their metadata transaction. Both commit hooks check that the local copy
  still exists. WriteCoordinator or the recovery stream verifies and syncs
  the bytes before either hook can admit a descriptor.

  Concord calls recovery in a task and fences it against the metadata
  journal head. A moving head causes another recovery pass before the peer
  can assume ownership.
  """

  alias ExStorageService.BlobStore.{LocalCAS, Source}
  alias ExStorageService.Cluster.{BlobDescriptor, Node, ReplicaAck}
  alias ExStorageService.{Context, InstanceConfig}
  alias ExStorageService.Metadata.{BlobCatalog, Keys}

  @page_size 100
  @blob_prefix Keys.blob_prefix()

  def tracks_key?(key) when is_binary(key), do: String.starts_with?(key, @blob_prefix)

  def before_commit(records, _source_node), do: verify_publication(records)
  def before_replicate(records, _source_node), do: verify_publication(records)

  def recover_peer(peer_endpoint) do
    with {:ok, context} <- Context.default(),
         {:ok, page} <- BlobCatalog.list_page(nil, nil, @page_size) do
      # An empty pair can establish its first metadata session before either
      # node has registered its transport address.
      case page do
        %{records: [], next_cursor: nil} ->
          :ok

        _ ->
          with :ok <- transport_ready(),
               {:ok, peer} <- recovery_peer(context, peer_endpoint) do
            recover_page(context, peer, page)
          end
      end
    end
  end

  # Recovery precedes the paired registration that publishes a returning
  # node's generation. Read its configured identity over the fixed Concord
  # peer connection without transferring the full runtime configuration.
  @doc false
  def transport_identity do
    with {:ok, %InstanceConfig{mode: :mirror} = config} <- InstanceConfig.from_application_env() do
      {:ok, Node.from_config(config)}
    else
      _other -> {:error, :mirror_blob_peer_unavailable}
    end
  end

  defp recovery_peer(context, peer_endpoint) do
    with %{id: id} <- Enum.find(context.config.cluster_members, &(&1.endpoint == peer_endpoint)),
         {:ok, %Node{node_id: ^id, erlang_endpoint: ^peer_endpoint} = peer} <-
           :erpc.call(peer_endpoint, __MODULE__, :transport_identity, [], 1_500),
         true <- Node.eligible?(peer) do
      {:ok, peer}
    else
      _ -> {:error, :mirror_blob_peer_unavailable}
    end
  catch
    :error, {:erpc, reason} when reason in [:noconnection, :timeout] ->
      {:error, :mirror_blob_peer_unavailable}
  end

  defp transport_ready do
    if Process.whereis(:http_fetch_task_supervisor),
      do: :ok,
      else: {:error, :mirror_blob_transport_unavailable}
  end

  defp recover_page(context, peer, %{records: records, next_cursor: next_cursor}) do
    with :ok <- recover_records(context, peer, records) do
      next_page(context, peer, next_cursor)
    end
  end

  defp next_page(_context, _peer, nil), do: :ok

  defp next_page(context, peer, cursor) do
    with {:ok, page} <- BlobCatalog.list_page(nil, cursor, @page_size) do
      recover_page(context, peer, page)
    end
  end

  defp recover_records(context, peer, records) do
    transport = Application.fetch_env!(:ex_storage_service, :cluster_transport)

    Enum.reduce_while(records, :ok, fn %{descriptor: descriptor}, :ok ->
      descriptor = struct!(BlobDescriptor, Map.from_struct(descriptor))

      case recover_blob(context, peer, descriptor, transport) do
        :ok -> {:cont, :ok}
        {:error, _reason} = error -> {:halt, error}
      end
    end)
  end

  @doc false
  def recover_blob(context, peer, descriptor, transport) do
    opts = Context.direct_blob_store_options(context)
    %BlobDescriptor{hash: hash, size: size} = descriptor
    %Node{node_id: peer_id, generation: generation} = peer
    local_result = verified_local_source(hash, size, opts)

    case transport.head_blob(context, peer, hash, []) do
      {:ok, %{node_id: ^peer_id, node_generation: ^generation, hash: ^hash, size: ^size}} ->
        case local_result do
          {:ok, _source} -> :ok
          {:error, _reason} -> restore_local_blob(context, peer, descriptor, transport, opts)
        end

      {:error, reason} when reason in [:not_found, :blob_not_found, :checksum_mismatch] ->
        with {:ok, source} <- local_result,
             {:ok,
              %ReplicaAck{
                node_id: ^peer_id,
                node_generation: ^generation,
                hash: ^hash,
                size: ^size
              }} <-
               transport.put_blob(context, peer, source, descriptor, []) do
          :ok
        else
          _ -> {:error, :mirror_blob_recovery_failed}
        end

      _other ->
        {:error, :mirror_blob_recovery_failed}
    end
  end

  defp verified_local_source(hash, size, opts) do
    with {:ok, %{source: source, size: ^size}} <- LocalCAS.stat(hash, opts),
         :ok <- LocalCAS.verify(hash, opts) do
      {:ok, source}
    else
      _other -> {:error, :mirror_blob_unavailable}
    end
  end

  defp restore_local_blob(context, peer, descriptor, transport, opts) do
    %{hash: hash, size: size} = descriptor

    with {:ok, source} <-
           transport.open_blob(context, peer, hash, nil,
             expected_size: size,
             expected_node_id: peer.node_id,
             expected_node_generation: peer.generation,
             verified_head: true,
             timeout: :infinity,
             connect_timeout: 30_000,
             read_idle_timeout: 60_000,
             write_idle_timeout: 60_000
           ),
         {:ok, staged} <-
           LocalCAS.stage(Source.request_body(source), Keyword.put(opts, :max_size, size)) do
      with %{hash: ^hash, size: ^size} <- staged,
           {:ok, _ready} <- LocalCAS.commit_repair(staged, opts) do
        :ok
      else
        _other ->
          _ = LocalCAS.discard(staged, opts)
          {:error, :mirror_blob_recovery_failed}
      end
    else
      _other -> {:error, :mirror_blob_recovery_failed}
    end
  end

  defp verify_publication(records) do
    Enum.reduce_while(records, :ok, fn {key, value}, :ok ->
      case verify_put(key, value) do
        :ok -> {:cont, :ok}
        {:error, _reason} = error -> {:halt, error}
      end
    end)
  end

  defp verify_put(<<@blob_prefix, hash::binary>>, %{hash: hash, size: size})
       when is_integer(size) and size >= 0 do
    with {:ok, context} <- Context.default(),
         {:ok, %{size: ^size}} <- LocalCAS.stat(hash, Context.direct_blob_store_options(context)) do
      :ok
    else
      _ -> {:error, :blob_write_quorum_unavailable}
    end
  end

  defp verify_put(<<@blob_prefix, _hash::binary>>, _descriptor),
    do: {:error, :invalid_blob_descriptor}

  defp verify_put(_key, _value), do: :ok
end
