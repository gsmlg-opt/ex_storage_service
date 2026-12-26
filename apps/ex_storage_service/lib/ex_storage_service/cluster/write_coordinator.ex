defmodule ExStorageService.Cluster.WriteCoordinator do
  @moduledoc """
  Establishes durable blob quorum before object metadata becomes visible.

  Placement and acknowledgement validation are pure request-time decisions.
  Transfers run under a bounded `Task.Supervisor`; this module deliberately
  owns no process or mutable coordination state.
  """

  alias ExStorageService.BlobStore.{ReadyBlob, Source, StagedBlob}

  alias ExStorageService.Cluster.{
    BlobDescriptor,
    Membership,
    Placement,
    ReplicaAck,
    RequestId
  }

  alias ExStorageService.{Context, Telemetry}

  @default_timeout 60_000

  @type evidence :: %{
          descriptor: BlobDescriptor.t(),
          placement: [map()],
          acknowledgements: [ReplicaAck.t()],
          missing_node_ids: [String.t()],
          configured_write_quorum: pos_integer(),
          required_write_quorum: pos_integer(),
          achieved_replica_count: pos_integer(),
          durability: :strict | :degraded,
          ready_blob: ReadyBlob.t() | map() | nil
        }

  @spec ensure_blob(Context.t(), StagedBlob.t() | ReadyBlob.t() | Source.t() | map(), keyword()) ::
          {:ok, evidence()} | {:error, term()}
  def ensure_blob(%Context{} = context, source, opts \\ []) do
    started_at = System.monotonic_time()
    result = do_ensure_blob(context, source, opts)
    emit_quorum_telemetry(started_at, context, result, opts)
    result
  end

  defp do_ensure_blob(context, source, opts) do
    with {:ok, descriptor} <- descriptor(source, context, opts),
         {:ok, records} <- member_records(context, opts),
         {:ok, selected_nodes} <- select_nodes(context, descriptor, records, opts),
         selected_records <- select_records(records, selected_nodes),
         {:ok, remote_ack_pairs} <-
           transfer_remote(context, source, descriptor, selected_records, opts),
         {:ok, local_ack, ready_blob, local_request_id} <-
           commit_local(context, source, descriptor, selected_records, opts),
         ack_pairs <-
           maybe_add_local_ack(remote_ack_pairs, local_ack, local_request_id),
         acks <- Enum.map(ack_pairs, &elem(&1, 0)),
         {:ok, valid_acks} <-
           validate_acknowledgements(
             acks,
             selected_records,
             descriptor,
             expected_ack_opts(ack_pairs, opts)
           ),
         {:ok, policy} <- quorum_policy(valid_acks, selected_records, context, opts) do
      maybe_discard_unselected(context, source, selected_records, opts)

      {:ok,
       Map.merge(policy, %{
         descriptor: descriptor,
         placement: selected_records,
         acknowledgements: valid_acks,
         ready_blob: ready_blob
       })}
    else
      {:error, _reason} = error ->
        error
    end
  end

  defp emit_quorum_telemetry(started_at, context, result, opts) do
    {result_name, achieved} =
      case result do
        {:ok, evidence} -> {:ok, evidence.achieved_replica_count}
        {:error, reason} -> {normalize_result(reason), 0}
      end

    Telemetry.quorum_stop(
      System.monotonic_time() - started_at,
      %{
        configured_write_quorum: write_quorum(context, opts),
        achieved_replica_count: achieved
      },
      %{result: result_name}
    )
  end

  defp normalize_result(reason) when is_atom(reason), do: reason
  defp normalize_result(_reason), do: :error

  @doc false
  @spec validate_acknowledgements([ReplicaAck.t()], [map()], BlobDescriptor.t(), keyword()) ::
          {:ok, [ReplicaAck.t()]} | {:error, term()}
  def validate_acknowledgements(acks, selected_records, descriptor, opts \\ []) do
    selected = Map.new(selected_records, &{&1.node.node_id, &1.node})
    expected_request_ids = Keyword.get(opts, :expected_request_ids, %{})

    acks
    |> Enum.reduce_while({:ok, %{}}, fn ack, {:ok, unique} ->
      case validate_ack(ack, selected, descriptor, expected_request_ids) do
        :ok -> {:cont, {:ok, Map.put(unique, ack.node_id, ack)}}
        {:error, reason} -> {:halt, {:error, reason}}
      end
    end)
    |> case do
      {:ok, unique} -> {:ok, unique |> Map.values() |> Enum.sort_by(& &1.node_id)}
      error -> error
    end
  end

  defp descriptor(source, context, opts) do
    with {:ok, %{hash: hash, size: size} = identity} <- source_identity(source) do
      {:ok,
       %BlobDescriptor{
         schema: 2,
         hash: hash,
         algorithm: :sha256,
         size: size,
         desired_replication_factor: replication_factor(context, opts),
         created_at:
           Keyword.get_lazy(opts, :timestamp, fn ->
             DateTime.utc_now() |> DateTime.to_iso8601()
           end)
       }
       |> maybe_descriptor_etag(identity)}
    end
  end

  defp maybe_descriptor_etag(descriptor, _identity), do: descriptor

  defp source_identity(%_{} = source), do: source |> Map.from_struct() |> source_identity()

  defp source_identity(source) when is_map(source) do
    hash = Map.get(source, :hash, Map.get(source, :content_hash))
    size = Map.get(source, :size)

    if is_binary(hash) and is_integer(size) and size >= 0,
      do: {:ok, %{hash: hash, size: size, etag: Map.get(source, :etag)}},
      else: {:error, :invalid_ready_blob}
  end

  defp source_identity(_source), do: {:error, :invalid_ready_blob}

  defp member_records(context, opts) do
    case Keyword.get(opts, :placement_records) do
      records when is_list(records) ->
        {:ok, records}

      nil ->
        membership(opts).members(context.config, membership_opts(opts))
    end
  end

  defp select_records(records, nodes) do
    revisions = Map.new(records, &{&1.node.node_id, &1})
    Enum.map(nodes, &Map.fetch!(revisions, &1.node_id))
  end

  defp select_nodes(context, descriptor, records, opts) do
    nodes = Enum.map(records, & &1.node)

    case placement(opts).select(descriptor.hash, nodes, descriptor.desired_replication_factor) do
      {:error, :insufficient_eligible_nodes} = error ->
        if mirror_state(context, opts) in [:degraded, :recovering] do
          placement(opts).select(
            descriptor.hash,
            Enum.filter(nodes, &local_node?(&1, context)),
            1
          )
        else
          error
        end

      result ->
        result
    end
  end

  defp transfer_remote(context, source, descriptor, records, opts) do
    remote =
      if mirror_state(context, opts) == :degraded,
        do: [],
        else: Enum.reject(records, &local_node?(&1.node, context))

    results =
      run_bounded(
        context,
        remote,
        fn record ->
          ensure_remote(context, record.node, source, descriptor, opts)
        end,
        opts
      )

    {:ok,
     Enum.flat_map(results, fn
       {:ok, {:ok, {%ReplicaAck{} = ack, request_id}}} -> [{ack, request_id}]
       _failed -> []
     end)}
  end

  defp ensure_remote(context, node, source, descriptor, opts) do
    request_id = RequestId.generate()

    case transport(opts).head_blob(
           context,
           node,
           descriptor.hash,
           transport_opts(opts, request_id)
         ) do
      {:ok, info} ->
        with {:ok, ack} <- head_ack(info, node, descriptor, request_id) do
          {:ok, {ack, request_id}}
        end

      {:error, reason} when reason in [:not_found, :blob_not_found] ->
        put_remote(context, node, source, descriptor, opts)

      {:error, _reason} ->
        put_remote(context, node, source, descriptor, opts)
    end
  end

  defp put_remote(context, node, source, descriptor, opts) do
    transport = transport(opts)
    manifest = get_in(opts, [:transport_opts, :multipart_manifest])

    if context.config.mode == :mirror and is_binary(manifest) and
         function_exported?(transport, :compose_blob, 5) do
      id = RequestId.generate()

      case transport.compose_blob(context, node, descriptor, manifest, transport_opts(opts, id)) do
        {:ok, %ReplicaAck{} = ack} ->
          {:ok, {ack, id}}

        {:error, reason} when reason in [:not_found, :checksum_mismatch] ->
          # Older listeners and peers missing a part still accept a bounded
          # transfer of the verified whole object, with a fresh request ID.
          stream_remote(context, node, source, descriptor, opts)

        {:error, _} = error ->
          error
      end
    else
      stream_remote(context, node, source, descriptor, opts)
    end
  end

  defp stream_remote(context, node, source, descriptor, opts) do
    request_id = RequestId.generate()

    with {:ok, %ReplicaAck{} = ack} <-
           transport(opts).put_blob(
             context,
             node,
             source_for_transport(source),
             descriptor,
             transport_opts(opts, request_id)
           ) do
      {:ok, {ack, request_id}}
    end
  end

  defp head_ack(info, node, _descriptor, request_id) do
    ack = %ReplicaAck{
      node_id: Map.get(info, :node_id, node.node_id),
      node_generation: Map.get(info, :node_generation, node.generation),
      hash: Map.get(info, :hash),
      size: Map.get(info, :size),
      verified_at: Map.get(info, :verified_at, System.system_time(:second)),
      fencing_or_request_id: Map.get(info, :fencing_or_request_id, request_id)
    }

    {:ok, ack}
  end

  defp commit_local(context, source, descriptor, records, opts) do
    case Enum.find(records, &local_node?(&1.node, context)) do
      nil ->
        {:ok, nil, nil, nil}

      %{node: node} ->
        with {:ok, ready} <- ensure_local_ready(context, source, descriptor, opts),
             :ok <- blob_store(opts).verify(descriptor.hash, blob_opts(context, opts)) do
          request_id = RequestId.generate()

          ack = %ReplicaAck{
            node_id: node.node_id,
            node_generation: node.generation,
            hash: descriptor.hash,
            size: descriptor.size,
            verified_at: System.system_time(:second),
            fencing_or_request_id: request_id
          }

          {:ok, ack, ready, request_id}
        end
    end
  end

  defp maybe_add_local_ack(ack_pairs, nil, nil), do: ack_pairs

  defp maybe_add_local_ack(ack_pairs, %ReplicaAck{} = ack, request_id),
    do: [{ack, request_id} | ack_pairs]

  defp ensure_local_ready(context, %StagedBlob{} = staged, _descriptor, opts),
    do: blob_store(opts).commit(staged, blob_opts(context, opts))

  defp ensure_local_ready(_context, %ReadyBlob{} = ready, _descriptor, _opts),
    do: {:ok, ready}

  defp ensure_local_ready(context, ready, descriptor, opts) when is_map(ready) do
    with {:ok, stat} <- blob_store(opts).stat(descriptor.hash, blob_opts(context, opts)) do
      {:ok, Map.merge(Map.new(ready), stat)}
    end
  end

  defp ensure_local_ready(context, {:file, _path, _offset, _length}, descriptor, opts) do
    blob_store(opts).stat(descriptor.hash, blob_opts(context, opts))
  end

  defp ensure_local_ready(_context, _source, _descriptor, _opts),
    do: {:error, :unsupported_source}

  defp source_for_transport(%ReadyBlob{source: source}), do: source
  defp source_for_transport(%{source: source}), do: source
  defp source_for_transport(source), do: source

  defp validate_ack(%ReplicaAck{} = ack, selected, descriptor, request_ids) do
    with %{generation: generation} <- Map.get(selected, ack.node_id),
         true <- ack.node_generation == generation,
         true <- ack.hash == descriptor.hash,
         true <- ack.size == descriptor.size,
         true <- valid_request_id?(ack, request_ids) do
      :ok
    else
      _invalid -> {:error, :invalid_replica_ack}
    end
  end

  defp validate_ack(_ack, _selected, _descriptor, _request_ids),
    do: {:error, :invalid_replica_ack}

  defp valid_request_id?(ack, request_ids) when map_size(request_ids) == 0,
    do: is_binary(ack.fencing_or_request_id) and ack.fencing_or_request_id != ""

  defp valid_request_id?(ack, request_ids),
    do: Map.get(request_ids, ack.node_id) == ack.fencing_or_request_id

  defp quorum_policy(acks, records, context, opts) do
    configured = write_quorum(context, opts)

    acknowledged_ids = MapSet.new(acks, & &1.node_id)

    missing_ids =
      records
      |> Enum.map(& &1.node.node_id)
      |> Enum.reject(&MapSet.member?(acknowledged_ids, &1))
      |> Enum.sort()

    count = length(acks)

    cond do
      count >= configured ->
        {:ok,
         %{
           missing_node_ids: missing_ids,
           configured_write_quorum: configured,
           required_write_quorum: configured,
           achieved_replica_count: count,
           durability: :strict
         }}

      count >= 1 and degraded_allowed?(context, acks, opts) ->
        {:ok,
         %{
           missing_node_ids: missing_ids,
           configured_write_quorum: configured,
           required_write_quorum: count,
           achieved_replica_count: count,
           durability: :degraded
         }}

      true ->
        {:error, :blob_write_quorum_unavailable}
    end
  end

  # The metadata owner is the only node allowed to publish a single copy.
  # Concord rechecks the CAS on the committing nodes before changing metadata.
  defp degraded_allowed?(%{config: %{mode: :mirror, node_id: local_id}} = context, acks, opts) do
    match?([%ReplicaAck{node_id: ^local_id}], acks) and
      mirror_state(context, opts) in [:degraded, :recovering]
  end

  defp degraded_allowed?(context, _acks, opts),
    do: Keyword.get(opts, :allow_degraded_writes, context.config.allow_degraded_writes)

  defp write_quorum(%{config: %{mode: :mirror, write_quorum: quorum}}, _opts), do: quorum

  defp write_quorum(context, opts),
    do: Keyword.get(opts, :write_quorum, context.config.write_quorum)

  defp replication_factor(%{config: %{mode: :mirror, replication_factor: factor}}, _opts),
    do: factor

  defp replication_factor(context, opts),
    do: Keyword.get(opts, :replication_factor, context.config.replication_factor)

  defp mirror_state(%{config: %{mode: :mirror}}, opts) do
    local = node()
    status = Keyword.get(opts, :mirror_status, &concord_mirror_status/0)

    case status.() do
      {:ok, %{leader: ^local, armed: true, peer_armed: false, state: state}}
      when state in [:degraded, :recovering] ->
        state

      _other ->
        :paired
    end
  end

  defp mirror_state(_context, _opts), do: :paired

  defp concord_mirror_status, do: Concord.Engine.Mirror.routing_status()

  defp run_bounded(_context, [], _fun, _opts), do: []

  defp run_bounded(context, records, fun, opts) do
    concurrency =
      min(
        length(records),
        Keyword.get(opts, :replica_concurrency, context.config.replica_concurrency)
      )

    stream_opts = [
      ordered: false,
      max_concurrency: concurrency,
      timeout: Keyword.get(opts, :transfer_timeout, default_transfer_timeout(context)),
      on_timeout: :kill_task
    ]

    supervisor =
      Keyword.get(opts, :task_supervisor, context.replica_task_supervisor)

    if process_alive?(supervisor) do
      # Admission belongs to the shared supervisor, not to each request's
      # async_stream. Waiting workers count against the request deadline; only
      # admitted transfers consume the configured replica task slots.
      Task.async_stream(records, &run_admitted(supervisor, fun, &1), stream_opts)
      |> Enum.to_list()
    else
      Task.async_stream(records, fun, stream_opts)
      |> Enum.to_list()
    end
  end

  defp default_transfer_timeout(%{config: %{mode: :mirror}}), do: :infinity
  defp default_transfer_timeout(_context), do: @default_timeout

  defp run_admitted(supervisor, fun, record) do
    owner = self()
    ref = make_ref()

    case Task.Supervisor.start_child(supervisor, fn ->
           # A killed/timed-out stream worker must cancel its transfer too.
           # Linking inside the child also closes the owner-died-before-start race.
           Process.link(owner)
           send(owner, {ref, fun.(record)})
         end) do
      {:ok, pid} ->
        monitor = Process.monitor(pid)

        receive do
          {^ref, result} ->
            Process.demonitor(monitor, [:flush])
            result

          {:DOWN, ^monitor, :process, ^pid, reason} ->
            exit(reason)
        end

      {:error, :max_children} ->
        Process.sleep(5)
        run_admitted(supervisor, fun, record)

      {:error, reason} ->
        exit({:replica_task_start_failed, reason})
    end
  end

  defp maybe_discard_unselected(context, %StagedBlob{} = staged, records, opts) do
    unless Enum.any?(records, &local_node?(&1.node, context)) do
      _ = blob_store(opts).discard(staged, blob_opts(context, opts))
    end

    :ok
  end

  defp maybe_discard_unselected(_context, _source, _records, _opts), do: :ok

  defp local_node?(node, context), do: node.node_id == context.config.node_id

  defp expected_ack_opts(ack_pairs, opts) do
    expected =
      Map.new(ack_pairs, fn {ack, request_id} ->
        {ack.node_id, request_id}
      end)

    Keyword.put(opts, :expected_request_ids, expected)
  end

  defp transport_opts(opts, request_id) do
    opts
    |> Keyword.get(:transport_opts, [])
    |> Keyword.put(:request_id, request_id)
  end

  defp membership_opts(opts),
    do: Keyword.take(opts, [:backend, :consistency, :timeout, :engine, :barrier])

  defp blob_opts(context, opts),
    do:
      Keyword.merge(Context.blob_store_options(context), Keyword.get(opts, :blob_store_opts, []))

  defp process_alive?(pid) when is_pid(pid), do: Process.alive?(pid)

  defp process_alive?(name) when is_atom(name), do: Process.whereis(name) != nil

  defp process_alive?({:via, module, term}) do
    case module.whereis_name(term) do
      pid when is_pid(pid) -> Process.alive?(pid)
      _ -> false
    end
  end

  defp process_alive?(_name), do: false

  defp placement(opts), do: Keyword.get(opts, :placement, Placement)
  defp membership(opts), do: Keyword.get(opts, :membership, Membership)
  defp transport(opts), do: Keyword.get(opts, :transport, configured_transport())
  defp blob_store(opts), do: Keyword.get(opts, :blob_store, ExStorageService.BlobStore.LocalCAS)

  defp configured_transport do
    Application.fetch_env!(:ex_storage_service, :cluster_transport)
  end
end
