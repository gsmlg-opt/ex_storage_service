# Evaluated on a disposable mirror by the local controller and the release image check.
fn action, hash, nodes ->
  alias ExStorageService.Metadata.Backend.Concord, as: Backend
  alias ExStorageService.Metadata.{JobStore, Keys}

  case action do
    "age-scrub" ->
      aged = DateTime.utc_now() |> DateTime.add(-25, :hour) |> DateTime.to_iso8601()

      Concord.Engine.Mirror.with_paired_writes(fn ->
        {:ok, %{entries: [_, _] = entries, next_cursor: nil}} =
          Backend.list_page(Keys.blob_location_prefix(hash), nil, 3, consistency: :strong)

        ^nodes = Enum.sort(Enum.map(entries, & &1.value.node_id))
        compare = Enum.map(entries, &{:mod_revision, &1.key, :==, &1.mod_revision})
        writes = Enum.map(entries, &{:put, &1.key, %{&1.value | verified_at: aged}, %{}})

        {:ok, %{succeeded: true}} =
          Backend.transaction(%{compare: compare, success: writes, failure: []})

        true
      end)

    "scrubbed" ->
      {:ok, %{jobs: jobs, next_cursor: nil}} = JobStore.list_page(nil, 100, consistency: :strong)
      matching = Enum.filter(jobs, &(&1.kind == :scrub and &1.payload.hash == hash))

      Enum.sort(Enum.map(matching, & &1.owner_node)) == nodes and
        Enum.all?(matching, fn job ->
          job.state == :completed and job.owner_node == job.payload.target_node_id and
            job.owner_generation == 1 and
            job.owner_generation == job.payload.target_node_generation and
            job.fencing_token > 0 and job.lease_until_ms == 0
        end)
  end
end
