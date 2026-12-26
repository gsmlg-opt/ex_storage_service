defmodule ExStorageService.Metadata.DurableJobsTest do
  use ExUnit.Case, async: true

  alias ExStorageService.Metadata.{JobStore, Keys, Outbox}
  alias ExStorageService.Metadata.Models.Job

  defmodule ReplicaConfig do
    def get_bucket_replicas("bucket"), do: {:ok, [%{endpoint: "https://dr.example"}]}
  end

  defmodule Barrier do
    use GenServer

    def start_link(participants), do: GenServer.start_link(__MODULE__, participants)
    def wait(server), do: GenServer.call(server, :wait, :infinity)

    @impl true
    def init(participants), do: {:ok, %{remaining: participants, waiting: []}}

    @impl true
    def handle_call(:wait, _from, %{remaining: 0} = state), do: {:reply, :ok, state}

    def handle_call(:wait, _from, %{remaining: 1, waiting: waiting} = state) do
      Enum.each(waiting, &GenServer.reply(&1, :ok))
      {:reply, :ok, %{state | remaining: 0, waiting: []}}
    end

    def handle_call(:wait, from, state) do
      {:noreply, %{state | remaining: state.remaining - 1, waiting: [from | state.waiting]}}
    end
  end

  defmodule Backend do
    @behaviour ExStorageService.Metadata.Backend

    def start_link(opts \\ []) do
      Agent.start_link(fn ->
        %{
          records: %{},
          revision: 0,
          results: %{},
          transactions: [],
          reads: [],
          hide_receipts: Keyword.get(opts, :hide_receipts, false),
          timeout_after_commit: Keyword.get(opts, :timeout_after_commit, 0)
        }
      end)
    end

    def seed(engine, key, value) do
      Agent.update(engine, &put_record(&1, key, value))
    end

    def timeout_next(engine) do
      Agent.update(engine, &%{&1 | timeout_after_commit: &1.timeout_after_commit + 1})
    end

    def records(engine), do: Agent.get(engine, & &1.records)
    def transactions(engine), do: Agent.get(engine, &Enum.reverse(&1.transactions))
    def reads(engine), do: Agent.get(engine, &Enum.reverse(&1.reads))

    @impl true
    def get(key, opts) do
      result =
        Agent.get_and_update(engine(opts), fn state ->
          {read(state, key), %{state | reads: [key | state.reads]}}
        end)

      if barrier = Keyword.get(opts, :barrier) do
        Barrier.wait(barrier)
      end

      result
    end

    @impl true
    def put(key, value, opts) do
      Agent.update(engine(opts), &put_record(&1, key, value))
    end

    @impl true
    def delete(key, opts) do
      Agent.update(engine(opts), fn state ->
        %{state | records: Map.delete(state.records, key), revision: state.revision + 1}
      end)
    end

    @impl true
    def get_all(opts) do
      entries =
        Agent.get(engine(opts), fn state ->
          Enum.map(state.records, fn {key, %{value: value}} -> {key, value} end)
        end)

      {:ok, entries}
    end

    @impl true
    def prefix_scan(prefix, opts) do
      with {:ok, entries} <- get_all(opts) do
        {:ok,
         entries
         |> Enum.filter(fn {key, _value} -> String.starts_with?(key, prefix) end)
         |> Enum.sort()}
      end
    end

    @impl true
    def scan(prefix, opts), do: prefix_scan(prefix, opts)

    @impl true
    def list_page(prefix, cursor, limit, opts) do
      records =
        Agent.get(engine(opts), fn state ->
          state.records
          |> Enum.filter(fn {key, _record} ->
            String.starts_with?(key, prefix) and (is_nil(cursor) or key > cursor)
          end)
          |> Enum.sort_by(&elem(&1, 0))
          |> Enum.take(limit + 1)
        end)

      page_records = Enum.take(records, limit)
      has_more = length(records) > limit

      entries =
        Enum.map(page_records, fn {key, record} ->
          %{key: key, value: record.value, mod_revision: record.mod_revision}
        end)

      next_cursor =
        if has_more do
          page_records |> List.last() |> elem(0)
        end

      {:ok, %{entries: entries, next_cursor: next_cursor}}
    end

    @impl true
    def transaction(spec, opts) do
      Agent.get_and_update(engine(opts), fn state ->
        idempotency_key = Keyword.get(opts, :idempotency_key)
        state = %{state | transactions: [spec | state.transactions]}

        case Map.get(state.results, idempotency_key) do
          %{spec: ^spec, result: result} ->
            {{:ok, result}, state}

          %{spec: _other} ->
            {{:error, :idempotency_conflict}, state}

          nil ->
            execute_transaction(state, idempotency_key, spec)
        end
      end)
    end

    @impl true
    def resolve_transaction(idempotency_key, opts) do
      Agent.get(engine(opts), fn state ->
        case Map.get(state.results, idempotency_key) do
          %{result: _} when state.hide_receipts -> {:error, :not_found}
          %{result: result} -> {:ok, result}
          nil -> {:error, :not_found}
        end
      end)
    end

    @impl true
    def resolve_operation(key, opts), do: get(key, opts)

    defp execute_transaction(state, idempotency_key, spec) do
      succeeded = Enum.all?(spec.compare, &compare?(&1, state.records))
      result = %{succeeded: succeeded}

      state =
        if succeeded do
          Enum.reduce(spec.success, state, &apply_operation/2)
        else
          Enum.reduce(spec.failure, state, &apply_operation/2)
        end

      state = %{
        state
        | results: Map.put(state.results, idempotency_key, %{spec: spec, result: result})
      }

      if succeeded and state.timeout_after_commit > 0 do
        {{:error, :timeout}, %{state | timeout_after_commit: state.timeout_after_commit - 1}}
      else
        {{:ok, result}, state}
      end
    end

    defp compare?({:exists, key, op, expected}, records),
      do: compare(Map.has_key?(records, key), op, expected)

    defp compare?({:mod_revision, key, op, expected}, records) do
      actual = records |> Map.get(key, %{mod_revision: 0}) |> Map.fetch!(:mod_revision)
      compare(actual, op, expected)
    end

    defp compare?({:field, key, path, op, expected}, records) do
      case Map.get(records, key) do
        %{value: value} -> compare(get_in(value, path), op, expected)
        nil -> false
      end
    end

    defp compare(actual, :==, expected), do: actual == expected
    defp compare(actual, :!=, expected), do: actual != expected
    defp compare(actual, :>, expected), do: actual > expected
    defp compare(actual, :>=, expected), do: actual >= expected
    defp compare(actual, :<, expected), do: actual < expected
    defp compare(actual, :<=, expected), do: actual <= expected

    defp apply_operation({:put, key, value, _opts}, state), do: put_record(state, key, value)
    defp apply_operation({:get, _selector, _opts}, state), do: state

    defp put_record(state, key, value) do
      revision = state.revision + 1

      %{
        state
        | revision: revision,
          records: Map.put(state.records, key, %{value: value, mod_revision: revision})
      }
    end

    defp read(state, key) do
      case Map.get(state.records, key) do
        nil -> {:ok, nil}
        record -> {:ok, record}
      end
    end

    defp engine(opts), do: Keyword.fetch!(opts, :engine)
  end

  test "materializes an outbox event exactly once" do
    {:ok, backend} = Backend.start_link()
    operation = operation("op-1", [event("event-1", :repair_blob)])
    Backend.seed(backend, Keys.outbox("op-1"), operation)

    assert {:ok, [%Job{job_id: "event-1", state: :pending}]} =
             Outbox.materialize("op-1", backend: Backend, engine: backend, now_ms: 100)

    assert {:ok, [%Job{job_id: "event-1"}]} =
             Outbox.materialize("op-1", backend: Backend, engine: backend, now_ms: 200)

    records = Backend.records(backend)
    assert Map.has_key?(records, Keys.job("event-1"))

    assert %{value: %{events: [%{state: :dispatched, job_id: "event-1"}]}} =
             records[Keys.outbox("op-1")]

    assert 1 ==
             Backend.transactions(backend)
             |> Enum.count(fn transaction ->
               Enum.any?(transaction.success, fn
                 {:put, key, _value, _opts} -> key == Keys.job("event-1")
                 _other -> false
               end)
             end)
  end

  test "outbox pages advance past empty receipts without rereading them" do
    {:ok, backend} = Backend.start_link()
    empty_key = Keys.outbox("a-empty-receipt")
    active_key = Keys.outbox("b-active-operation")
    opts = [backend: Backend, engine: backend, now_ms: 100, consistency: :strong]

    Backend.seed(backend, empty_key, operation("a-empty-receipt", []))
    Backend.seed(backend, active_key, operation("b-active-operation", [event("job-1")]))

    assert {:ok, %{jobs: [], next_cursor: ^empty_key}} = Outbox.materialize_page(nil, 1, opts)
    assert Backend.reads(backend) == []

    assert {:ok, %{jobs: [%Job{job_id: "job-1", state: :pending}], next_cursor: nil}} =
             Outbox.materialize_page(empty_key, 1, opts)

    assert {:ok, %{jobs: [%Job{job_id: "job-1"}], next_cursor: nil}} =
             Outbox.materialize_page(nil, 2, opts)

    assert length(Backend.transactions(backend)) == 1
    refute empty_key in Backend.reads(backend)

    :ok = Backend.delete(Keys.job("job-1"), opts)
    assert {:error, {:missing_materialized_job, "job-1"}} = Outbox.materialize_page(nil, 2, opts)
  end

  test "ambiguous materialization timeout resolves by the transaction id" do
    {:ok, backend} = Backend.start_link(timeout_after_commit: 1)
    Backend.seed(backend, Keys.outbox("op-timeout"), operation("op-timeout", [event("job-t")]))

    assert {:ok, [%Job{job_id: "job-t"}]} =
             Outbox.materialize("op-timeout",
               backend: Backend,
               engine: backend,
               now_ms: 10
             )
  end

  test "legacy enqueue creates one operation and materializes its event immediately" do
    {:ok, backend} = Backend.start_link()

    assert :ok =
             Outbox.enqueue_legacy([event("legacy-event")],
               backend: Backend,
               engine: backend,
               operation_id: "legacy-operation",
               now_ms: 10
             )

    assert {:ok, %Job{job_id: "legacy-event", operation_id: "legacy-operation"}} =
             JobStore.get("legacy-event", backend: Backend, engine: backend)

    assert :ok =
             Outbox.enqueue_legacy([event("legacy-event")],
               backend: Backend,
               engine: backend,
               operation_id: "legacy-operation",
               now_ms: 10
             )

    assert 1 ==
             Backend.records(backend)
             |> Map.keys()
             |> Enum.count(&String.starts_with?(&1, Keys.job_prefix()))
  end

  test "a later legacy retry preserves the first receipt and live lease after ambiguous commits" do
    {:ok, backend} = Backend.start_link(timeout_after_commit: 2)
    opts = [backend: Backend, engine: backend, operation_id: "legacy-retry"]
    scrub = event("same-job", :scrub)

    assert :ok = Outbox.enqueue_legacy([scrub], [now_ms: 100] ++ opts)
    assert {:ok, %Job{fencing_token: 1}} = JobStore.claim("same-job", "a", 101, 500, opts)
    committed = Backend.records(backend)
    writes = Backend.transactions(backend)

    assert :ok = Outbox.enqueue_legacy([scrub], [now_ms: 102] ++ opts)

    for other <- [
          %{scrub | payload: %{hash: "changed"}},
          %{scrub | kind: :cleanup},
          %{scrub | id: "different-job"}
        ] do
      assert {:error, :operation_id_conflict} =
               Outbox.enqueue_legacy([other], [now_ms: 103] ++ opts)
    end

    assert Backend.records(backend) == committed
    assert Backend.transactions(backend) == writes
  end

  test "ambiguous writes can resolve from the durable operation after transaction receipts expire" do
    {:ok, backend} = Backend.start_link(timeout_after_commit: 2, hide_receipts: true)
    opts = [backend: Backend, engine: backend, operation_id: "expired-receipts"]
    assert :ok = Outbox.enqueue_legacy([event("job")], [now_ms: 100] ++ opts)
    assert :ok = Outbox.enqueue_legacy([event("job")], [now_ms: 101] ++ opts)
    assert {:ok, %Job{created_at_ms: 100}} = JobStore.get("job", opts)
    assert length(Backend.transactions(backend)) == 2
  end

  test "concurrent legacy enqueues at different clocks converge on one operation" do
    {:ok, backend} = Backend.start_link()
    {:ok, barrier} = Barrier.start_link(2)
    opts = [backend: Backend, engine: backend, operation_id: "racing-enqueue", barrier: barrier]

    tasks =
      for now <- [100, 101] do
        Task.async(fn -> Outbox.enqueue_legacy([event("race")], [now_ms: now] ++ opts) end)
      end

    assert [:ok, :ok] = Task.await_many(tasks)
    assert map_size(Backend.records(backend)) == 2

    assert {:ok, [%Job{job_id: "race", operation_id: "racing-enqueue"}]} =
             Outbox.materialize("racing-enqueue", opts)
  end

  test "dispatchers reading the same pending revision at different times return the same job" do
    {:ok, backend} = Backend.start_link(timeout_after_commit: 1)
    {:ok, barrier} = Barrier.start_link(2)
    key = Keys.outbox("racing-dispatch")
    Backend.seed(backend, key, operation("racing-dispatch", [event("race", :scrub)]))

    tasks =
      for now <- [100, 101] do
        Task.async(fn ->
          Outbox.materialize("racing-dispatch",
            backend: Backend,
            engine: backend,
            barrier: barrier,
            now_ms: now
          )
        end)
      end

    assert [{:ok, [job]}, {:ok, [job]}] = Task.await_many(tasks)
    assert job.created_at_ms in [100, 101]
    assert job.fencing_token == 0
    assert map_size(Backend.records(backend)) == 2

    assert [%{state: :dispatched, dispatched_at_ms: time}] =
             Backend.records(backend)[key].value.events

    assert time == job.created_at_ms
  end

  test "legacy events with the same ID and different payloads cannot share one job" do
    {:ok, backend} = Backend.start_link()
    opts = [backend: Backend, engine: backend, operation_id: "duplicate"]
    first = event("collision")
    second = %{first | payload: %{hash: "different"}}

    assert {:error, :job_id_conflict} = Outbox.enqueue_legacy([first, second], opts)
    assert Backend.records(backend) == %{}
  end

  test "overlapping repair plans reuse only the identical scrub occurrence without resetting its lease" do
    {:ok, backend} = Backend.start_link()
    opts = [backend: Backend, engine: backend, now_ms: 100]
    first = event("scrub-a", :scrub)
    other = event("scrub-b", :scrub)

    assert :ok = Outbox.enqueue_legacy([first, other], [operation_id: "repair-plan-both"] ++ opts)

    assert {:ok, running} =
             JobStore.claim("scrub-b", "b", 101, 500, [owner_generation: 2] ++ opts)

    # Once the first target has been verified, the next scan plans only the
    # second target. Its event ID still identifies the same verification.
    assert :ok = Outbox.enqueue_legacy([other], [operation_id: "repair-plan-b"] ++ opts)
    assert {:ok, [^running]} = Outbox.materialize("repair-plan-b", opts)
    assert {:ok, ^running} = JobStore.get("scrub-b", opts)

    assert {:ok, %{state: :completed}} =
             JobStore.complete(
               "scrub-b",
               "b",
               running.fencing_token,
               102,
               [owner_generation: 2] ++ opts
             )

    for {id, conflicting} <- [
          {"repair-plan-changed", %{other | payload: %{hash: "new"}}},
          {"repair-plan-kind", %{other | kind: :repair_blob}},
          {"unrelated", other}
        ] do
      assert {:error, :job_id_conflict} =
               Outbox.enqueue_legacy([conflicting], [operation_id: id] ++ opts)

      assert [%{state: :pending}] = Backend.records(backend)[Keys.outbox(id)].value.events
    end
  end

  test "a dispatched record cannot return an unrelated job with the same key" do
    {:ok, backend} = Backend.start_link()
    opts = [backend: Backend, engine: backend, operation_id: "legacy", now_ms: 100]
    assert :ok = Outbox.enqueue_legacy([event("job")], opts)
    original = Backend.records(backend)[Keys.job("job")].value

    for invalid <- [
          %{original | kind: :cleanup},
          %{original | payload: %{}},
          %{original | job_id: "other"},
          %{original | operation_id: "different"}
        ] do
      Backend.seed(backend, Keys.job("job"), invalid)
      assert {:error, :job_id_conflict} = Outbox.materialize("legacy", opts)
    end
  end

  test "dispatch polling advances past dispatched receipts without reading their jobs again" do
    {:ok, backend} = Backend.start_link()
    opts = [backend: Backend, engine: backend, now_ms: 100, pending_only: true]
    done = Map.merge(event("finished"), %{state: :dispatched, job_id: "finished"})
    key = Keys.outbox("a")
    Backend.seed(backend, key, operation("a", [done]))
    Backend.seed(backend, Keys.outbox("b"), operation("b", [event("pending")]))

    assert {:ok, %{jobs: [], next_cursor: ^key}} = Outbox.materialize_page(nil, 1, opts)
    assert Backend.reads(backend) == []

    assert {:ok, %{jobs: [%Job{job_id: "pending"}], next_cursor: nil}} =
             Outbox.materialize_page(key, 1, opts)

    assert {:error, {:missing_materialized_job, "finished"}} =
             Outbox.materialize_page(nil, 1, Keyword.delete(opts, :pending_only))
  end

  test "two workers racing at a deterministic read barrier claim one live lease" do
    {:ok, backend} = Backend.start_link()
    {:ok, barrier} = Barrier.start_link(2)
    seed_job(backend, "race-job", 0)

    tasks =
      for owner <- ["worker-a", "worker-b"] do
        Task.async(fn ->
          JobStore.claim("race-job", owner, 1_000, 100,
            backend: Backend,
            engine: backend,
            barrier: barrier
          )
        end)
      end

    results = Task.await_many(tasks)

    assert 1 == Enum.count(results, &match?({:ok, %Job{state: :running}}, &1))
    assert 1 == Enum.count(results, &match?({:error, {:not_claimable, _job}}, &1))

    assert {:ok, %Job{state: :running, fencing_token: 1, lease_until_ms: 1_100}} =
             JobStore.get("race-job", backend: Backend, engine: backend)
  end

  test "expired lease takeover fences the stale owner" do
    {:ok, backend} = Backend.start_link()
    seed_job(backend, "takeover", 0)

    assert {:ok, first} =
             JobStore.claim("takeover", "worker-a", 100, 20,
               backend: Backend,
               engine: backend
             )

    assert first.fencing_token == 1

    assert {:ok, second} =
             JobStore.claim("takeover", "worker-b", 121, 20,
               backend: Backend,
               engine: backend
             )

    assert second.fencing_token == 2

    assert {:error, {:stale_lease, %Job{owner_node: "worker-b", fencing_token: 2}}} =
             JobStore.complete("takeover", "worker-a", 1, 122,
               backend: Backend,
               engine: backend
             )

    assert {:ok, %Job{state: :completed, fencing_token: 2}} =
             JobStore.complete("takeover", "worker-b", 2, 122,
               backend: Backend,
               engine: backend
             )
  end

  test "renewal and completion require the live fence and resolve ambiguous outcomes" do
    {:ok, backend} = Backend.start_link()
    seed_job(backend, "renew-job", 0)

    assert {:ok, claimed} =
             JobStore.claim("renew-job", "worker", 10, 20,
               backend: Backend,
               engine: backend
             )

    assert claimed.fencing_token == 1

    Backend.timeout_next(backend)

    assert {:ok, renewed} =
             JobStore.renew("renew-job", "worker", 1, 20, 30,
               backend: Backend,
               engine: backend
             )

    assert renewed.lease_until_ms == 50

    assert {:error, {:stale_lease, _current}} =
             JobStore.complete("renew-job", "worker", 0, 21,
               backend: Backend,
               engine: backend
             )
  end

  test "failure persists retry backoff and eventually reaches terminal failure" do
    {:ok, backend} = Backend.start_link()
    seed_job(backend, "retry-job", 0, max_attempts: 2)

    assert {:ok, first} =
             JobStore.claim("retry-job", "worker", 0, 100,
               backend: Backend,
               engine: backend
             )

    assert {:ok, pending} =
             JobStore.fail("retry-job", "worker", first.fencing_token, :unavailable, 10,
               backend: Backend,
               engine: backend,
               retry_base_ms: 50
             )

    assert pending.state == :pending
    assert pending.next_attempt_at_ms == 60

    assert {:error, {:not_claimable, _job}} =
             JobStore.claim("retry-job", "worker", 59, 100,
               backend: Backend,
               engine: backend
             )

    assert {:ok, second} =
             JobStore.claim("retry-job", "worker", 60, 100,
               backend: Backend,
               engine: backend
             )

    assert {:ok, failed} =
             JobStore.fail("retry-job", "worker", second.fencing_token, :still_unavailable, 70,
               backend: Backend,
               engine: backend
             )

    assert failed.state == :failed
    assert failed.last_error == ":still_unavailable"
  end

  test "job pagination is bounded and cursor based" do
    {:ok, backend} = Backend.start_link()
    Enum.each(["a", "b", "c"], &seed_job(backend, &1, 0))

    assert {:ok, %{jobs: [%Job{job_id: "a"}, %Job{job_id: "b"}], next_cursor: cursor}} =
             JobStore.list_page(nil, 2, backend: Backend, engine: backend)

    assert is_binary(cursor)

    assert {:ok, %{jobs: [%Job{job_id: "c"}], next_cursor: nil}} =
             JobStore.list_page(cursor, 2, backend: Backend, engine: backend)
  end

  test "replication convergence survives the ordinary retry limit and resolves uncertain requeues" do
    {:ok, backend} = Backend.start_link()

    {:ok, job} =
      Job.new("replication-operation", event("convergence", :cross_cluster_put), 0,
        max_attempts: 1
      )

    Backend.seed(backend, Keys.job(job.job_id), Job.to_map(job))
    opts = [backend: Backend, engine: backend, retry_base_ms: 1]

    assert {:ok, original} = JobStore.claim(job.job_id, "worker-a", 0, 100, opts)
    Backend.timeout_next(backend)

    assert {:ok, pending} =
             JobStore.fail(
               job.job_id,
               "worker-a",
               original.fencing_token,
               {:replication_reconciliation_required, :head_changed},
               1,
               opts
             )

    assert pending.state == :pending
    assert pending.attempts == 0
    assert pending.next_attempt_at_ms == 2
    assert pending.owner_node == nil

    assert {:ok, recovered} = JobStore.claim(job.job_id, "worker-b", 2, 100, opts)

    assert {:error, {:stale_lease, _}} =
             JobStore.complete(job.job_id, "worker-a", original.fencing_token, 3, opts)

    assert {:ok, still_pending} =
             JobStore.fail(
               job.job_id,
               "worker-b",
               recovered.fencing_token,
               {:replication_reconciliation_required, {:head_unavailable, :timeout}},
               3,
               opts
             )

    assert still_pending.state == :pending
    assert still_pending.attempts == 0

    assert {:ok, final} = JobStore.claim(job.job_id, "worker-c", 4, 100, opts)

    assert {:ok, failed} =
             JobStore.fail(
               job.job_id,
               "worker-c",
               final.fencing_token,
               {:http_error, 403},
               5,
               opts
             )

    assert failed.state == :failed
    assert failed.attempts == 1
  end

  test "maintenance failures retain their terminal limit for replication-shaped reasons" do
    {:ok, backend} = Backend.start_link()
    seed_job(backend, "maintenance", 0, max_attempts: 1)
    opts = [backend: Backend, engine: backend]
    assert {:ok, claimed} = JobStore.claim("maintenance", "worker", 0, 100, opts)

    assert {:ok, failed} =
             JobStore.fail(
               claimed.job_id,
               "worker",
               claimed.fencing_token,
               {:replication_reconciliation_required, :head_changed},
               1,
               opts
             )

    assert failed.state == :failed
  end

  test "a reclaimed replication job repairs current bytes after a transfer process crash" do
    alias ExStorageService.CrossClusterReplication.Handler
    alias ExStorageService.{Context, InstanceConfig}

    {:ok, backend} = Backend.start_link()
    old = %{content_hash: "old-hash", version_id: "old"}
    latest = %{content_hash: "new-hash", version_id: "new"}
    {:ok, replica} = Agent.start_link(fn -> %{head: old, remote: nil} end)

    {:ok, job} =
      Job.new(
        "crashed-operation",
        %{
          id: "crashed-replication",
          kind: :cross_cluster_put,
          payload: %{
            bucket: "bucket",
            key: "key",
            object: old,
            replica: %{endpoint: "https://dr.example"}
          }
        },
        0,
        max_attempts: 1
      )

    Backend.seed(backend, Keys.job(job.job_id), Job.to_map(job))
    metadata_opts = [backend: Backend, engine: backend]
    {:ok, config} = InstanceConfig.new(auto_start: false)
    context = Context.new(config)

    head = fn _, _, _ ->
      {:ok, %{delete_marker: false, metadata: Agent.get(replica, & &1.head)}}
    end

    assert {:ok, claimed} = JobStore.claim(job.job_id, "original-node", 0, 10, metadata_opts)

    {_pid, monitor} =
      spawn_monitor(fn ->
        Handler.perform(claimed, context,
          head: head,
          config: ReplicaConfig,
          put: fn _, _, _, current, _ ->
            Agent.update(replica, &Map.put(&1, :remote, current))
            exit(:kill)
          end
        )
      end)

    assert_receive {:DOWN, ^monitor, :process, _, :kill}
    assert Agent.get(replica, & &1.remote) == old
    Agent.update(replica, &Map.put(&1, :head, latest))

    assert {:ok, recovered} = JobStore.claim(job.job_id, "recovery-node", 11, 100, metadata_opts)
    assert recovered.attempts > recovered.max_attempts

    put = fn _, _, _, current, _ -> Agent.update(replica, &Map.put(&1, :remote, current)) end

    assert :ok = Handler.perform(recovered, context, head: head, put: put, config: ReplicaConfig)
    assert Agent.get(replica, & &1.remote) == latest

    assert {:ok, completed} =
             JobStore.complete(
               recovered.job_id,
               "recovery-node",
               recovered.fencing_token,
               12,
               metadata_opts
             )

    assert completed.state == :completed
  end

  test "job keys encode arbitrary identifiers" do
    job_id = "repair:/雪:"
    encoded = String.replace_prefix(Keys.job(job_id), Keys.job_prefix(), "")
    assert {:ok, ^job_id} = Keys.decode_component(encoded)
  end

  defp seed_job(backend, job_id, now_ms, opts \\ []) do
    {:ok, job} =
      Job.new(
        "operation-#{job_id}",
        event(job_id),
        now_ms,
        max_attempts: Keyword.get(opts, :max_attempts, 3)
      )

    Backend.seed(backend, Keys.job(job_id), Job.to_map(job))
  end

  defp operation(operation_id, events) do
    %{
      schema: 2,
      operation_id: operation_id,
      request_fingerprint: "request",
      result: %{operation_id: operation_id},
      events: events
    }
  end

  defp event(id, kind \\ :repair_blob) do
    %{
      id: id,
      kind: kind,
      state: :pending,
      payload: %{hash: "hash", source_node_ids: ["data-a"]}
    }
  end
end
