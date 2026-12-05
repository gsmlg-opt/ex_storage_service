defmodule ExStorageService.Metadata.FilesystemNamespaceTest do
  use ExUnit.Case, async: false

  alias ExStorageService.CloudCache.Config, as: Gateway
  alias ExStorageService.Metadata.{BucketConfig, FilesystemNamespace, Keys, ObjectCommit}
  alias ExStorageService.Metadata.Backend.Concord, as: Backend
  alias ExStorageService.Storage.{Versioning, VersionListing}
  alias ExStorageService.{Metadata, ObjectService}

  # Pause independently prepared transactions immediately before the real
  # Concord commit so tests can release competing plans in a controlled order.
  defmodule BarrierBackend do
    defdelegate get(key, opts), to: Backend
    defdelegate resolve_operation(key, opts), to: Backend
    defdelegate resolve_transaction(key, opts), to: Backend

    def list_page(prefix, cursor, _limit, opts), do: Backend.list_page(prefix, cursor, 1, opts)

    def transaction(spec, opts) do
      if coordinator = Process.delete(:namespace_commit_barrier) do
        send(coordinator, {:namespace_prepared, self()})

        receive do
          :publish -> :ok
        after
          10_000 -> raise "namespace commit barrier timed out"
        end
      end

      Backend.transaction(spec, opts)
    end
  end

  defmodule PointBackend do
    defdelegate get(key, opts), to: Backend
    defdelegate resolve_operation(key, opts), to: Backend
    defdelegate resolve_transaction(key, opts), to: Backend
    defdelegate transaction(spec, opts), to: Backend
  end

  setup do
    bucket = "filesystem-#{System.unique_integer([:positive, :monotonic])}"
    assert :ok = Metadata.create_bucket(bucket)
    %{bucket: bucket}
  end

  test "flat buckets retain S3 keys while activated buckets reject ancestors and descendants",
       ctx do
    assert {:ok, _} = put(ctx.bucket, "a")
    assert {:ok, _} = put(ctx.bucket, "a/b")

    assert {:error, {:filesystem_namespace_conflicts, diagnostics}} =
             FilesystemNamespace.enable(ctx.bucket)

    assert Enum.any?(diagnostics, &(&1.code == :filesystem_collision))
    assert {:ok, %{state: :pending}} = FilesystemNamespace.status(ctx.bucket)
    assert {:error, :filesystem_namespace_not_active} = put(ctx.bucket, "new")
    assert {:ok, _} = ObjectCommit.delete_version(ctx.bucket, "a", "null")
    assert :ok = FilesystemNamespace.enable(ctx.bucket)
    assert {:error, {:filesystem_namespace_conflicts, _}} = put(ctx.bucket, "a")
    assert {:ok, _} = put(ctx.bucket, "a/b")
    assert {:error, {:filesystem_namespace_conflicts, _}} = put(ctx.bucket, "a/b/c")
    assert {:ok, _} = put(ctx.bucket, "a.md")
    assert {:ok, _} = put(ctx.bucket, "a/image.png")
    assert {:ok, _} = put(ctx.bucket, "ab/c")
    assert :ok = FilesystemNamespace.validate(ctx.bucket)
  end

  test "activation protects a future bucket and survives deletion and recreation", ctx do
    assert :ok = Metadata.delete_bucket(ctx.bucket)
    assert :ok = FilesystemNamespace.enable(ctx.bucket)
    assert :ok = Metadata.create_bucket(ctx.bucket)
    assert {:ok, _} = put(ctx.bucket, "knowledge")
    assert {:error, {:filesystem_namespace_conflicts, _}} = put(ctx.bucket, "knowledge/a.md")
    assert {:ok, _} = ObjectCommit.delete_version(ctx.bucket, "knowledge", "null")
    assert :ok = Metadata.delete_bucket(ctx.bucket)
    assert :ok = Metadata.create_bucket(ctx.bucket)
    assert {:ok, %{state: :active, scope: :bucket}} = FilesystemNamespace.status(ctx.bucket)
    assert {:ok, _} = put(ctx.bucket, "knowledge/a.md")
    assert {:error, {:filesystem_namespace_conflicts, _}} = put(ctx.bucket, "knowledge")
  end

  test "configured roots and their ancestors are durable directory reservations", ctx do
    assert :ok = FilesystemNamespace.enable(ctx.bucket, directories: ["knowledge", "outer/inner"])

    for path <- ["knowledge", "outer", "outer/inner", "KNOWLEDGE"] do
      assert {:error, {:filesystem_namespace_conflicts, _}} = put(ctx.bucket, path)
    end

    assert {:ok, _} = put(ctx.bucket, "knowledge/index.md")
    assert {:ok, _} = put(ctx.bucket, "outer/inner/a")
    assert :ok = FilesystemNamespace.enable(ctx.bucket, directories: ["another"])
    assert :ok = FilesystemNamespace.enable(ctx.bucket)
    assert {:error, {:filesystem_namespace_conflicts, _}} = put(ctx.bucket, "knowledge")

    assert {:ok, %{directories: ["another", "knowledge", "outer/inner"]}} =
             FilesystemNamespace.status(ctx.bucket)
  end

  test "a new directory alias is rejected before changing an active policy", ctx do
    assert :ok = FilesystemNamespace.enable(ctx.bucket, directories: ["Docs"])

    assert {:error, {:filesystem_namespace_conflicts, _}} =
             FilesystemNamespace.enable(ctx.bucket, directories: ["docs"])

    assert {:ok, %{state: :active, directories: ["Docs"]}} =
             FilesystemNamespace.status(ctx.bucket)
  end

  test "filesystem policy and upstream-authoritative gateway mode are mutually exclusive", ctx do
    assert :ok = Gateway.set_config(ctx.bucket, enabled: true)

    assert {:error, :filesystem_namespace_gateway_unsupported} =
             FilesystemNamespace.enable(ctx.bucket)

    assert {:ok, :disabled} = FilesystemNamespace.status(ctx.bucket)

    assert :ok = Gateway.set_config(ctx.bucket, enabled: false)
    assert :ok = FilesystemNamespace.enable(ctx.bucket)

    assert {:error, :filesystem_namespace_gateway_unsupported} =
             Gateway.set_config(ctx.bucket, enabled: true)

    assert {:error, :filesystem_namespace_gateway_unsupported} =
             BucketConfig.put(ctx.bucket, "cloud_cache", %{"enabled" => true})

    assert {:ok, %{enabled: false}} = Gateway.get_config(ctx.bucket)

    stale_gateway_head = %{gateway_operation_id: "in-flight", version_id: "gateway-version"}

    spec = %{
      compare: [],
      success: [{:put, Keys.object_head(ctx.bucket, "path"), stale_gateway_head, %{}}],
      failure: []
    }

    assert {:error, :filesystem_namespace_gateway_unsupported} =
             FilesystemNamespace.augment(Backend, ctx.bucket, spec, [])
  end

  test "independently prepared gateway and namespace transitions share the bucket fence", ctx do
    coordinator = self()

    gateway =
      Task.async(fn ->
        Process.put(:namespace_commit_barrier, coordinator)
        Gateway.set_config(ctx.bucket, %{enabled: true}, backend: BarrierBackend)
      end)

    assert_receive {:namespace_prepared, writer}, 10_000
    assert :ok = FilesystemNamespace.enable(ctx.bucket)
    send(writer, :publish)
    assert {:error, :filesystem_namespace_gateway_unsupported} = Task.await(gateway, 30_000)
    assert {:error, :not_found} = Gateway.get_config(ctx.bucket)
  end

  test "an opt-in fences an older independently prepared flat-key publication", ctx do
    coordinator = self()

    task =
      Task.async(fn ->
        Process.put(:namespace_commit_barrier, coordinator)
        put(ctx.bucket, "knowledge", backend: BarrierBackend)
      end)

    assert_receive {:namespace_prepared, writer}, 10_000
    assert :ok = FilesystemNamespace.enable(ctx.bucket, directories: ["knowledge"])
    send(writer, :publish)
    assert {:error, {:filesystem_namespace_conflicts, _}} = Task.await(task, 30_000)
    assert {:error, :not_found} = ObjectCommit.get_head(ctx.bucket, "knowledge")
    assert :ok = FilesystemNamespace.validate(ctx.bucket)
  end

  test "markers, portable names and folded aliases are explicit conflicts", ctx do
    assert :ok = FilesystemNamespace.enable(ctx.bucket)

    for key <- ["empty/", "nonempty/", "../escape", "bad\\name", "CON.txt", "bad?.txt"] do
      assert {:error, {:filesystem_namespace_conflicts, _}} = put(ctx.bucket, key)
      assert {:error, :not_found} = ObjectCommit.get_head(ctx.bucket, key)
    end

    assert {:ok, _} = put(ctx.bucket, "Docs/a.md")
    assert {:error, {:filesystem_namespace_conflicts, _}} = put(ctx.bucket, "docs/b.md")
    assert {:ok, _} = put(ctx.bucket, "caf\u00e9.md")
    assert {:error, {:filesystem_namespace_conflicts, _}} = put(ctx.bucket, "cafe\u0301.md")
    assert {:ok, _} = put(ctx.bucket, "literal%2Fname")
    assert {:ok, _} = put(ctx.bucket, "literal/name")
  end

  test "publication checks every head page while an exact overwrite needs no head listing", ctx do
    assert :ok = FilesystemNamespace.enable(ctx.bucket)
    assert {:ok, _} = put(ctx.bucket, "a")
    assert {:ok, _} = put(ctx.bucket, "z")

    assert {:error, {:filesystem_namespace_conflicts, [%{other: "z"}]}} =
             put(ctx.bucket, "z/child", backend: BarrierBackend)

    assert {:ok, _} = put(ctx.bucket, "z", backend: PointBackend)
  end

  test "a delete-marker removal cannot re-expose a conflicting historical file", ctx do
    assert :ok = FilesystemNamespace.enable(ctx.bucket)
    assert :ok = ExStorageService.Storage.Versioning.set_versioning(ctx.bucket, :enabled)
    opts = [bucket_versioning: true]
    assert {:ok, %{version_id: old}} = put(ctx.bucket, "a", opts)
    assert {:ok, %{version_id: marker}} = ObjectCommit.delete_marker(ctx.bucket, "a", opts)
    assert {:ok, _} = put(ctx.bucket, "a/b", opts)

    assert {:error, {:filesystem_namespace_conflicts, _}} =
             ObjectCommit.delete_version(ctx.bucket, "a", marker, opts)

    assert {:ok, %{is_delete_marker: true}} = ObjectCommit.get_head(ctx.bucket, "a")
    assert {:ok, %{version_id: ^old}} = ObjectCommit.get_version(ctx.bucket, "a", old)
    assert {:ok, _} = ObjectCommit.delete_marker(ctx.bucket, "a/b", opts)
    assert {:ok, _} = ObjectCommit.delete_version(ctx.bucket, "a", marker, opts)
    assert {:ok, %{version_id: ^old}} = ObjectCommit.get_head(ctx.bucket, "a")
  end

  test "independent prepared ancestor and descendant publications share the bucket CAS", ctx do
    assert :ok = FilesystemNamespace.enable(ctx.bucket)
    coordinator = self()

    tasks =
      for key <- ["a", "a/b"] do
        Task.async(fn ->
          Process.put(:namespace_commit_barrier, coordinator)
          {key, put(ctx.bucket, key, backend: BarrierBackend)}
        end)
      end

    assert_receive {:namespace_prepared, first}, 10_000
    assert_receive {:namespace_prepared, second}, 10_000
    send(first, :publish)
    send(second, :publish)
    results = Task.await_many(tasks, 30_000)
    assert [{winner, {:ok, _}}] = Enum.filter(results, &match?({_, {:ok, _}}, &1))

    assert [{loser, {:error, {:filesystem_namespace_conflicts, _}}}] =
             Enum.filter(results, &match?({_, {:error, _}}, &1))

    assert {:ok, _} = ObjectCommit.get_head(ctx.bucket, winner)
    assert {:error, :not_found} = ObjectCommit.get_head(ctx.bucket, loser)
    assert {:ok, %{keys: [{^winner, _}]}} = Metadata.list_objects(ctx.bucket)
    assert :ok = FilesystemNamespace.validate(ctx.bucket)
    assert {:ok, nil} = Backend.get(Keys.object_head(ctx.bucket, loser))
  end

  test "deep shared prefixes allow concurrent object publication with complete listings", %{
    bucket: bucket
  } do
    assert :ok = FilesystemNamespace.enable(bucket)
    assert :ok = Versioning.set_versioning(bucket, :enabled)

    keys = for length <- 1..37, do: "files/" <> String.duplicate("_", length) <> "x.jpg"
    {created, keys} = List.pop_at(keys, -1)
    updated = List.last(keys)

    initial_versions =
      Map.new(keys, fn key ->
        assert {:ok, %{version_id: id}} = ObjectService.put(bucket, key, key, "text/plain", %{})
        {key, id}
      end)

    coordinator = self()

    [overwrite, insert] =
      for {key, body} <- [{updated, "updated"}, {created, "created"}] do
        Task.async(fn ->
          ObjectService.put(bucket, key, body, "text/plain", %{},
            metadata_opts: [backend: BarrierBackend],
            faults: [
              metadata_commit: fn ->
                Process.put(:namespace_commit_barrier, coordinator)
                :ok
              end
            ]
          )
        end)
      end

    overwrite_pid = overwrite.pid
    insert_pid = insert.pid
    assert_receive {:namespace_prepared, ^overwrite_pid}, 10_000
    assert_receive {:namespace_prepared, ^insert_pid}, 10_000
    assert {:error, :object_not_found} = ObjectService.head(bucket, created)

    send(overwrite_pid, :publish)
    assert {:ok, %{version_id: updated_id}} = Task.await(overwrite, 30_000)
    send(insert_pid, :publish)
    assert {:ok, %{version_id: created_id}} = Task.await(insert, 30_000)

    child = created <> "/child.txt"

    assert {:error, {:filesystem_namespace_conflicts, _}} =
             ObjectService.put(bucket, child, "blocked", "text/plain", %{})

    assert {:error, :object_not_found} = ObjectService.head(bucket, child)
    assert :ok = FilesystemNamespace.validate(bucket)

    current = initial_versions |> Map.put(updated, updated_id) |> Map.put(created, created_id)
    assert {:ok, %{keys: listed, is_truncated: false}} = Metadata.list_objects(bucket)

    assert Enum.map(listed, fn {key, version} -> {key, version.version_id} end) ==
             Enum.sort(current)

    assert {:ok, %{entries: history, is_truncated: false}} = VersionListing.list(bucket)

    expected =
      [
        {updated, Map.fetch!(initial_versions, updated), false}
        | Enum.map(current, fn {key, id} -> {key, id, true} end)
      ]

    assert Enum.sort(Enum.map(history, &{&1.key, &1.version_id, &1.is_latest})) ==
             Enum.sort(expected)
  end

  defp put(bucket, key, opts \\ []) do
    ObjectCommit.put(
      bucket,
      key,
      %{content_hash: String.duplicate("a", 64), size: 1},
      Keyword.put_new(opts, :bucket_versioning, true)
    )
  end
end
