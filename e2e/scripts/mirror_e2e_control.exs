target = System.fetch_env!("ESS_MIRROR_E2E_TARGET") |> String.to_atom()
timeout = 30_000

case System.argv() do
  ["seed"] ->
    source = """
    alias ExStorageService.IAM.{AccessKey, Policy, User}

    with {:ok, user} <- User.create_user("mirror-e2e"),
         {:ok, policy} <- Policy.create_policy("mirror-e2e", Policy.full_access_statements()),
         :ok <- Policy.attach_policy(user.id, policy.id),
         {:ok, _key} <- AccessKey.create_fixed_access_key(user.id, access_key_id, secret_access_key) do
      :ok
    else
      _other -> :seed_failed
    end
    """

    bindings = [
      access_key_id: System.fetch_env!("ESS_MIRROR_E2E_ACCESS_KEY"),
      secret_access_key: System.fetch_env!("ESS_MIRROR_E2E_SECRET_KEY")
    ]

    case :rpc.call(target, Code, :eval_string, [source, bindings], timeout) do
      {:ok, _bindings} -> :ok
      _other -> raise "could not seed the disposable mirror IAM credential"
    end

  ["status", state, peer, leader] ->
    matches? =
      case :rpc.call(target, Concord.Engine.Mirror, :status, [[]], 5_000) do
        {:ok, %{state: actual, peer: configured_peer, leader: current_leader}} ->
          Atom.to_string(actual) == state and Atom.to_string(configured_peer) == peer and
            (leader == "" or Atom.to_string(current_leader) == leader)

        _other ->
          false
      end

    unless matches?, do: System.halt(1)

  ["index"] ->
    {:ok, %{index: index}} =
      :rpc.call(target, Concord.Engine.Mirror, :routing_status, [[]], 5_000)

    IO.puts(index)

  ["recovery"] ->
    # Only expose state flags, the committed index and the presence of
    # external artifact work. No process state or object keys leave the VM.
    routing =
      case :rpc.call(target, Concord.Engine.Mirror, :routing_status, [[]], 5_000) do
        {:ok, status} -> Map.take(status, [:index, :state, :armed, :peer_armed])
        _other -> %{state: :unavailable}
      end

    hooks =
      case :rpc.call(
             target,
             Task.Supervisor,
             :children,
             [Concord.Engine.Mirror.RecoverySupervisor],
             5_000
           ) do
        children when is_list(children) -> length(children)
        _other -> nil
      end

    routing |> Map.put(:recovery_tasks, hooks) |> JSON.encode!() |> IO.puts()

  ["routing", operation] when operation in ["attach", "report"] ->
    # Only the disposable test VM receives this handler. The one coordinator
    # writes fixed-size counters without logging or copying any request.
    source = """
    event = [:concord, :mirror, :routing_status]
    id = :ess_mirror_catalog_probe
    fields = [:duration, :queue_duration, :local_duration, :peer_duration]

    if operation == "attach" do
      counters = :atomics.new(6, [])
      handler = fn _, times, meta, ref ->
        :atomics.add(ref, 1, 1)
        if meta.outcome == :timeout, do: :atomics.add(ref, 2, 1)
        Enum.each(Enum.with_index(fields, 3), fn {name, index} ->
          value = Map.fetch!(times, name)
          if value > :atomics.get(ref, index), do: :atomics.put(ref, index, value)
        end)
      end

      :ok = :telemetry.attach(id, event, handler, counters)
      %{}
    else
      [%{config: ref}] = Enum.filter(:telemetry.list_handlers(event), &(&1.id == id))
      maximum = Map.new(Enum.with_index(fields, 3), fn {name, index} ->
        {name, System.convert_time_unit(:atomics.get(ref, index), :native, :microsecond)}
      end)
      %{probes: :atomics.get(ref, 1), timeouts: :atomics.get(ref, 2), max_us: maximum}
    end
    """

    {result, _} =
      :erpc.call(target, Code, :eval_string, [source, [operation: operation]], timeout)

    IO.puts(JSON.encode!(result))

  ["catalog"] ->
    %{checkpoint: %{catalog: catalog, last_error: nil} = checkpoint} =
      :erpc.call(target, Concord.Engine.Mirror, :checkpoint_status, [], 5_000)

    checkpoint
    |> Map.take([
      :active,
      :generation,
      :base_op_number,
      :history_count,
      :journal_entries,
      :wal_bytes,
      :checkpoint_bytes,
      :interval_ms,
      :in_progress
    ])
    |> Map.merge(Map.take(catalog, [:backend, :rows, :bytes, :live_bytes, :pinned]))
    |> JSON.encode!()
    |> IO.puts()

  ["admission"] ->
    listeners = [
      {:s3, ExStorageServiceS3.Supervisor, :http},
      {:peer, ExStorageServiceCluster.Supervisor, ExStorageServiceCluster.Router}
    ]

    for {label, supervisor, id} <- listeners, into: %{} do
      child = {Gaoxy.HTTP, id}
      children = :erpc.call(target, Supervisor, :which_children, [supervisor], 5_000)
      {^child, pid, _, _} = List.keyfind(children, child, 0)
      %{rejections: counts} = :erpc.call(target, Gaoxy, :resource_budget, [pid], 6_000)

      {label,
       %{
         pressure: Map.get(counts, :system_memory_pressure, 0),
         hard_limit: Map.get(counts, :memory_hard_limit, 0),
         rejections: Enum.sum(Map.values(counts))
       }}
    end
    |> JSON.encode!()
    |> IO.puts()

  ["checkpoint", minimum] ->
    mirror = Concord.Engine.Mirror
    target_index = String.to_integer(minimum)
    deadline = System.monotonic_time(:millisecond) + timeout

    wait = fn wait ->
      %{checkpoint: %{active: true, last_error: nil} = status} =
        :erpc.call(target, mirror, :checkpoint_status, [], 5_000)

      cond do
        status.base_op_number >= target_index ->
          :ok

        System.monotonic_time(:millisecond) >= deadline ->
          raise "mirror checkpoint did not reach the committed head"

        true ->
          unless status.in_progress, do: :ok = :erpc.call(target, mirror, :checkpoint, [], 5_000)
          Process.sleep(100)
          wait.(wait)
      end
    end

    wait.(wait)

  [action, _ | _] = args when action in ["age-scrub", "scrubbed"] ->
    probe = File.read!(Path.join(__DIR__, "mirror_scrub_probe.exs"))
    source = "probe = #{probe}\nEnum.all?(hashes, &probe.(action, &1, nodes))"
    bindings = [action: action, hashes: tl(args), nodes: ["a", "b"]]
    {result, _} = :erpc.call(target, Code, :eval_string, [source, bindings], timeout)
    unless result == true, do: System.halt(1)

  ["scrub-progress" | hashes] when hashes != [] ->
    # Scan the job queue once per poll. Retain only assignment states in the
    # controller so the replica never has to construct a whole-queue result.
    wanted = MapSet.new(hashes)
    true = MapSet.size(wanted) == length(hashes)

    assignments =
      Stream.unfold(nil, fn
        :done ->
          nil

        cursor ->
          {:ok, %{jobs: jobs, next_cursor: next}} =
            :erpc.call(
              target,
              ExStorageService.Metadata.JobStore,
              :list_page,
              [cursor, 100, [consistency: :strong]],
              5_000
            )

          if next && next == cursor, do: raise("scrub job cursor did not advance")
          {jobs, next || :done}
      end)
      |> Stream.flat_map(& &1)
      |> Stream.filter(&(&1.kind == :scrub and MapSet.member?(wanted, &1.payload.hash)))
      |> Enum.reduce(%{}, fn job, acc ->
        node = job.payload.target_node_id
        key = {job.payload.hash, node}
        true = node in ["a", "b"] and job.payload.target_node_generation == 1
        if Map.has_key?(acc, key), do: raise("duplicate scrub assignment")

        if job.state == :completed do
          true = job.owner_node == node and job.owner_generation == 1

          true =
            is_integer(job.fencing_token) and job.fencing_token > 0 and job.lease_until_ms == 0
        end

        Map.put(acc, key, job.state)
      end)

    counts = Enum.frequencies(Map.values(assignments))

    %{
      expected: 2 * MapSet.size(wanted),
      seen: map_size(assignments),
      completed: Map.get(counts, :completed, 0),
      failed: Map.get(counts, :failed, 0)
    }
    |> JSON.encode!()
    |> IO.puts()

  ["peer_cookie", peer, action] ->
    cookie =
      case action do
        "cut" -> :crypto.strong_rand_bytes(16) |> Base.encode16() |> String.to_atom()
        "restore" -> Node.get_cookie()
      end

    true = :rpc.call(target, :erlang, :set_cookie, [String.to_atom(peer), cookie], 5_000)

  ["disconnect", peer] ->
    result = :rpc.call(target, Node, :disconnect, [String.to_atom(peer)], 5_000)
    unless is_boolean(result), do: System.halt(1)

  ["sweep"] ->
    # Run exactly the scheduled GC callback with a disposable upload eligible at age > 0.
    state = %{max_age: 0, interval: :timer.hours(1)}

    {:noreply, ^state} =
      :rpc.call(
        target,
        ExStorageService.Storage.MultipartGC,
        :handle_info,
        [:sweep, state],
        10_000
      )

  ["prepare", bucket, upload | etags] ->
    parts =
      etags
      |> Enum.with_index(1)
      |> Enum.map(fn {etag, index} -> {index, String.trim(etag, "\"")} end)

    case :rpc.call(
           target,
           ExStorageService.Storage.Multipart,
           :prepare_complete_upload,
           [bucket, upload, parts],
           timeout
         ) do
      {:ok, _prepared} -> :ok
      _other -> raise "could not prepare the multipart completion before the crash"
    end

  ["copies" | hashes] ->
    ready? =
      Enum.all?(hashes, fn hash ->
        case :rpc.call(target, ExStorageService.Metadata.BlobLocations, :list, [hash], 5_000) do
          {:ok, locations} ->
            locations
            |> Enum.filter(&(&1.location.state == :ready and &1.location.node_generation == 1))
            |> Enum.map(& &1.location.node_id)
            |> Enum.sort()
            |> Kernel.==(["a", "b"])

          _other ->
            false
        end
      end)

    unless ready?, do: System.halt(1)
end
