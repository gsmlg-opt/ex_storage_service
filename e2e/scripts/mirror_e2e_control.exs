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

  ["age-scrub", hash] ->
    source = """
    alias ExStorageService.Metadata.Backend.Concord, as: Backend
    alias ExStorageService.Metadata.Keys
    aged = DateTime.utc_now() |> DateTime.add(-25, :hour) |> DateTime.to_iso8601()

    Concord.Engine.Mirror.with_paired_writes(fn ->
      {:ok, %{entries: [_, _] = entries, next_cursor: nil}} =
        Backend.list_page(Keys.blob_location_prefix(hash), nil, 3, consistency: :strong)

      ["a", "b"] = Enum.sort(Enum.map(entries, & &1.value.node_id))
      compare = Enum.map(entries, &{:mod_revision, &1.key, :==, &1.mod_revision})
      writes = Enum.map(entries, &{:put, &1.key, %{&1.value | verified_at: aged}, %{}})
      {:ok, %{succeeded: true}} = Backend.transaction(%{compare: compare, success: writes, failure: []})
      :ok
    end)
    """

    {:ok, _bindings} = :erpc.call(target, Code, :eval_string, [source, [hash: hash]], timeout)

  ["scrubbed", hash] ->
    {:ok, %{jobs: jobs, next_cursor: nil}} =
      :erpc.call(target, ExStorageService.Metadata.JobStore, :list_page, [nil, 100], 5_000)

    targets =
      for job <- jobs,
          job.kind == :scrub and job.payload.hash == hash and job.state == :completed,
          job.owner_node == job.payload.target_node_id and job.owner_generation == 1,
          job.fencing_token > 0 and job.lease_until_ms == 0,
          do: job.owner_node

    unless Enum.sort(targets) == ["a", "b"], do: System.halt(1)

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
