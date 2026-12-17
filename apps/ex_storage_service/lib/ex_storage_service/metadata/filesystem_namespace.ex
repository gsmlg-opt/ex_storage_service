defmodule ExStorageService.Metadata.FilesystemNamespace do
  @moduledoc """
  Explicit, durable filesystem namespaces for dedicated buckets.

  `enable/2` fences publication before validating populated storage. Conflicts
  leave the policy pending so operators can delete individual conflicting
  versions and retry activation. Policies survive bucket deletion and recreation.
  Ordinary buckets retain flat S3 keys. Enabled buckets reject trailing-slash objects.
  The policy requires a hosted bucket, where ESS owns all namespace mutations.
  Existing buckets require a ready listing index before a new pending fence is
  installed. Offline index backfill can recover a previously pending bucket while
  keeping ordinary publications fenced; activation still validates every path.

  Optional `directories: ["knowledge", "outer/inner"]` reserves directory
  roots even while empty, including their ancestors. Reservations are a durable
  union across activations and bucket generations. Inspect `status/2` before
  changing a host's bundle-prefix configuration.

  Every head transition compares the policy record and the bucket revision in
  the same transaction. Namespace reads are linearizable and bracketed by the
  bucket revision. A failed transaction must rebuild the namespace validation.

  Activation and publication of a newly visible path use ordered, bounded
  head pages and sort the bucket's visible paths. This costs O(H + F log F)
  bucket-local work and O(F) memory for H head records and F visible files.
  Overwrites of existing visible paths read just the policy and existing head.
  Flat S3 buckets only read and compare the policy key.
  """

  alias ExStorageService.Metadata.{BucketLifecycle, Keys, ListIndex}
  alias ExStorageService.Metadata.Backend.Concord, as: Backend
  alias ExStorageService.Metadata.ListIndex.Backfill

  @attempts 16
  @head_page_size 100
  @incompatible ~r/[\x00-\x1f\x7f<>:"|?*]/
  @device_name ~r/\A(?:CON|PRN|AUX|NUL|COM[1-9¹²³]|LPT[1-9¹²³])(?:\.|\z)/iu

  @doc "Returns the authoritative bucket-name policy, including pending activation."
  def status(bucket, opts \\ []) do
    with {:ok, record} <- backend(opts).get(policy_key(bucket), reads(opts)) do
      case record do
        nil ->
          {:ok, :disabled}

        %{value: %{schema: 1, scope: :bucket, state: state} = value}
        when state in [:pending, :active] ->
          {:ok, value}

        _ ->
          {:error, :filesystem_namespace_policy_invalid}
      end
    end
  end

  @doc "Fences, validates and activates a bucket, including a not-yet-created bucket."
  def enable(bucket, opts \\ []) when is_binary(bucket) do
    with :ok <- validate_directories(Keyword.get(opts, :directories, [])),
         :ok <- protect(bucket, opts, @attempts) do
      activate(bucket, opts, @attempts)
    end
  end

  @doc "Checks current visible paths without changing policy state or object data."
  def validate(bucket, opts \\ []), do: inspect_namespace(bucket, opts, @attempts)

  @doc false
  def guard_gateway_config(backend, bucket, config, opts) do
    if gateway_enabled?(config) do
      case status(bucket, Keyword.put(opts, :backend, backend)) do
        {:ok, :disabled} -> :ok
        {:ok, _policy} -> {:error, :filesystem_namespace_gateway_unsupported}
        error -> error
      end
    else
      :ok
    end
  end

  @doc false
  def augment(backend, bucket, spec, opts) do
    changes = head_changes(bucket, spec.success)

    if map_size(changes) == 0 do
      {:ok, spec}
    else
      with {:ok, policy} <- backend.get(policy_key(bucket), reads(opts)),
           {:ok, spec} <- guard_publication(backend, bucket, spec, policy, changes, opts) do
        {:ok, %{spec | compare: [comparison(policy_key(bucket), policy) | spec.compare]}}
      end
    end
  end

  defp protect(_bucket, _opts, 0), do: {:error, :compare_retry_exhausted}

  defp protect(bucket, opts, attempts) do
    backend = backend(opts)
    key = policy_key(bucket)
    bucket_key = "bucket:#{bucket}"

    with {:ok, record} <- backend.get(key, reads(opts)),
         {:ok, current_bucket} <- backend.get(bucket_key, reads(opts)),
         {:ok, gateway} <- backend.get("cloud_cache:#{bucket}", reads(opts)),
         :ok <- require_hosted(gateway),
         {:ok, index_compare} <- ready_index(backend, bucket, current_bucket, opts),
         {:ok, value} <- protected_policy(record, Keyword.get(opts, :directories, [])) do
      if record == nil or record.value != value do
        # Gateway configuration also compares and touches the bucket revision.
        # A concurrent config change or bucket creation invalidates this plan.
        spec = %{
          compare: [
            comparison(key, record),
            comparison(bucket_key, current_bucket) | index_compare
          ],
          success: [{:put, key, value, %{}}] ++ bucket_touch(bucket, current_bucket),
          failure: []
        }

        case backend.transaction(spec, transaction_opts(opts)) do
          {:ok, %{succeeded: true}} -> :ok
          {:ok, %{succeeded: false}} -> protect(bucket, opts, attempts - 1)
          error -> error
        end
      else
        :ok
      end
    end
  end

  defp ready_index(_backend, _bucket, nil, _opts), do: {:ok, []}

  defp ready_index(backend, bucket, %{value: value}, opts) do
    generation = BucketLifecycle.generation(value)
    key = ListIndex.root_key(bucket, generation)

    with {:ok, record} <- backend.get(key, reads(opts)),
         :ok <- ListIndex.ready(record, generation) do
      {:ok, [comparison(key, record)]}
    end
  end

  defp require_hosted(%{value: config}) do
    if gateway_enabled?(config),
      do: {:error, :filesystem_namespace_gateway_unsupported},
      else: :ok
  end

  defp require_hosted(_gateway), do: :ok

  defp gateway_enabled?(%{enabled: true}), do: true
  defp gateway_enabled?(%{"enabled" => true}), do: true
  defp gateway_enabled?(_config), do: false

  defp protected_policy(nil, directories),
    do:
      {:ok,
       %{
         schema: 1,
         scope: :bucket,
         state: :pending,
         directories: Enum.sort(Enum.uniq(directories))
       }}

  defp protected_policy(%{value: %{schema: 1, scope: :bucket, state: state} = value}, directories)
       when state in [:pending, :active] do
    stored = Map.get(value, :directories, [])
    combined = Enum.sort(Enum.uniq(stored ++ directories))

    with :ok <- validate_directories(combined) do
      {:ok,
       value
       |> Map.put(:directories, combined)
       |> Map.put(:state, if(combined == stored, do: state, else: :pending))}
    end
  end

  defp protected_policy(_record, _directories), do: {:error, :filesystem_namespace_policy_invalid}

  defp activate(_bucket, _opts, 0), do: {:error, :compare_retry_exhausted}

  defp activate(bucket, opts, attempts) do
    backend = backend(opts)

    with {:ok, policy} <- backend.get(policy_key(bucket), reads(opts)),
         {:ok, observed} <- snapshot(backend, bucket, opts),
         result = check_paths(observed.paths, Map.get(policy.value, :directories, [])),
         :ok <- unchanged_bucket(backend, bucket, observed.bucket, opts),
         :ok <- result do
      spec = %{
        compare: [
          comparison(policy_key(bucket), policy),
          comparison("bucket:#{bucket}", observed.bucket)
          | observed.index_compare
        ],
        success:
          [{:put, policy_key(bucket), Map.put(policy.value, :state, :active), %{}}] ++
            bucket_touch(bucket, observed.bucket),
        failure: []
      }

      case backend.transaction(spec, transaction_opts(opts)) do
        {:ok, %{succeeded: true}} -> :ok
        {:ok, %{succeeded: false}} -> activate(bucket, opts, attempts - 1)
        error -> error
      end
    else
      {:error, :conflict} -> activate(bucket, opts, attempts - 1)
      error -> error
    end
  end

  defp guard_publication(backend, bucket, spec, policy, changes, opts) do
    case policy_allows(policy, changes) do
      :ok -> validate_publication(backend, bucket, spec, policy, changes, opts)
      {:error, :filesystem_namespace_not_active} -> backfill_head(backend, bucket, spec, opts)
      error -> error
    end
  end

  # Only the sealed offline manifest's single-head replay receives this option.
  # Its owner, root and build must still match when the transaction commits.
  # The pending policy remains installed until a later full namespace validation.
  defp backfill_head(
         backend,
         bucket,
         %{success: [{:put, key, %{bucket: bucket, key: path}, _}]} = spec,
         opts
       ) do
    with true <- Keyword.get(opts, :namespace_backfill_head) == true,
         true <- key == Keys.object_head(bucket, path),
         token when is_binary(token) <- Keyword.get(opts, :index_build_token),
         {:ok, %{value: value} = bucket_record} <- backend.get("bucket:#{bucket}", reads(opts)),
         generation = BucketLifecycle.generation(value),
         root_key = ListIndex.root_key(bucket, generation),
         build_key = Backfill.build_key(bucket, generation),
         {:ok,
          %{
            value: %{
              schema: 1,
              state: :building,
              bucket_generation: ^generation,
              build_token: ^token,
              epoch: epoch,
              source_manifest_digest: digest
            }
          } = root}
         when is_binary(digest) and byte_size(digest) == 64 <- backend.get(root_key, reads(opts)),
         {:ok,
          %{
            value: %{
              schema: 1,
              phase: :building,
              bucket_generation: ^generation,
              owner_token: ^token,
              epoch: ^epoch,
              source_manifest_digest: ^digest
            }
          } = build} <-
           backend.get(build_key, reads(opts)) do
      compare = [
        comparison("bucket:#{bucket}", bucket_record),
        comparison(root_key, root),
        comparison(build_key, build)
      ]

      {:ok, %{spec | compare: Enum.uniq(compare ++ spec.compare)}}
    else
      {:error, _} = error -> error
      _ -> {:error, :filesystem_namespace_not_active}
    end
  end

  defp backfill_head(_backend, _bucket, _spec, _opts),
    do: {:error, :filesystem_namespace_not_active}

  defp inspect_namespace(_bucket, _opts, 0), do: {:error, :compare_retry_exhausted}

  defp inspect_namespace(bucket, opts, attempts) do
    backend = backend(opts)

    with {:ok, policy} <- backend.get(policy_key(bucket), reads(opts)),
         {:ok, observed} <- snapshot(backend, bucket, opts),
         directories = if(policy, do: Map.get(policy.value, :directories, []), else: []),
         result = check_paths(observed.paths, directories),
         :ok <- unchanged_bucket(backend, bucket, observed.bucket, opts),
         {:ok, ^policy} <- backend.get(policy_key(bucket), reads(opts)) do
      result
    else
      {:error, :conflict} -> inspect_namespace(bucket, opts, attempts - 1)
      {:ok, _changed} -> inspect_namespace(bucket, opts, attempts - 1)
      error -> error
    end
  end

  defp validate_publication(_backend, _bucket, spec, nil, _changes, _opts), do: {:ok, spec}

  defp validate_publication(backend, bucket, spec, policy, changes, opts) do
    visible = for {key, head} <- changes, visible?(head), do: key

    case existing_visible(backend, bucket, visible, opts, []) do
      {:ok, comparisons} ->
        {:ok, %{spec | compare: Enum.uniq(comparisons ++ spec.compare)}}

      :new_path ->
        validate_new_paths(backend, bucket, spec, policy, changes, opts)

      error ->
        error
    end
  end

  defp existing_visible(_backend, _bucket, [], _opts, compare), do: {:ok, compare}

  defp existing_visible(backend, bucket, [key | remaining], opts, compare) do
    head_key = Keys.object_head(bucket, key)

    case backend.get(head_key, reads(opts)) do
      {:ok, %{value: head} = record} ->
        if visible?(head),
          do:
            existing_visible(backend, bucket, remaining, opts, [
              comparison(head_key, record) | compare
            ]),
          else: :new_path

      {:ok, nil} ->
        :new_path

      error ->
        error
    end
  end

  defp validate_new_paths(backend, bucket, spec, policy, changes, opts) do
    with {:ok, guard} <- BucketLifecycle.guard(backend, bucket, opts),
         {:ok, observed} <- snapshot(backend, bucket, opts),
         paths = Enum.reduce(changes, observed.paths, &apply_head/2),
         result = check_paths(paths, Map.get(policy.value, :directories, [])),
         :ok <- unchanged_bucket(backend, bucket, observed.bucket, opts),
         :ok <- result do
      comparisons =
        guard.compare ++
          observed.index_compare ++
          [comparison("bucket:#{bucket}", observed.bucket) | spec.compare]

      {:ok,
       %{
         spec
         | compare: Enum.uniq(comparisons),
           success: Enum.reject(guard.success, &(&1 in spec.success)) ++ spec.success
       }}
    end
  end

  defp policy_allows(nil, _changes), do: :ok

  defp policy_allows(%{value: %{schema: 1, scope: :bucket, state: state}}, changes)
       when state in [:pending, :active] do
    cond do
      # A gateway request prepared before config was disabled can still try
      # to publish its local head. The hosted policy also fences that request.
      Enum.any?(changes, fn {_key, head} -> match?(%{gateway_operation_id: _}, head) end) ->
        {:error, :filesystem_namespace_gateway_unsupported}

      state == :pending and Enum.any?(changes, fn {_key, head} -> visible?(head) end) ->
        {:error, :filesystem_namespace_not_active}

      true ->
        :ok
    end
  end

  defp policy_allows(_policy, _changes), do: {:error, :filesystem_namespace_policy_invalid}

  defp snapshot(backend, bucket, opts) do
    with {:ok, record} <- backend.get("bucket:#{bucket}", reads(opts)) do
      case record do
        nil ->
          {:ok, %{bucket: nil, paths: %{}, index_compare: []}}

        %{value: value} ->
          index_key = ListIndex.root_key(bucket, BucketLifecycle.generation(value))

          with {:ok, index} <- backend.get(index_key, reads(opts)),
               :ok <-
                 ListIndex.mutation_ready(
                   backend,
                   bucket,
                   BucketLifecycle.generation(value),
                   opts
                 ),
               {:ok, paths} <- current_paths(backend, bucket, head_prefix(bucket), nil, %{}, opts) do
            {:ok, %{bucket: record, paths: paths, index_compare: [comparison(index_key, index)]}}
          end
      end
    end
  end

  defp current_paths(backend, bucket, prefix, cursor, paths, opts) do
    with {:ok, page} <- backend.list_page(prefix, cursor, @head_page_size, reads(opts)),
         {:ok, paths} <- collect_paths(page.entries, bucket, prefix, paths) do
      case page.next_cursor do
        nil -> {:ok, paths}
        cursor -> current_paths(backend, bucket, prefix, cursor, paths, opts)
      end
    end
  end

  defp collect_paths(heads, bucket, prefix, paths) do
    Enum.reduce_while(heads, {:ok, paths}, fn entry, {:ok, paths} ->
      with %{key: record_key, value: %{bucket: ^bucket, key: key} = head} <- entry,
           {:ok, ^key} <- Keys.decode_component(String.replace_prefix(record_key, prefix, "")) do
        {:cont, {:ok, apply_head({key, head}, paths)}}
      else
        _ -> {:halt, {:error, :invalid_object_metadata}}
      end
    end)
  end

  defp head_changes(bucket, operations) do
    Map.new(
      Enum.flat_map(operations, fn
        {:put, record_key, head, _opts} ->
          if String.starts_with?(record_key, head_prefix(bucket)) do
            {:ok, key} =
              Keys.decode_component(String.replace_prefix(record_key, head_prefix(bucket), ""))

            [{key, head}]
          else
            []
          end

        _ ->
          []
      end)
    )
  end

  defp apply_head({key, head}, paths) do
    if visible?(head), do: Map.put(paths, key, true), else: Map.delete(paths, key)
  end

  defp visible?(head),
    do:
      is_map(head) and is_binary(Map.get(head, :version_id)) and
        not Map.get(head, :delete_marker, false) and not Map.get(head, :deleted, false)

  defp check_paths(paths, directories) do
    namespace =
      Enum.reduce(directories, %{}, fn path, namespace ->
        {:ok, namespace} =
          insert_segments(String.split(path, "/"), namespace, "", "", path, :directory)

        namespace
      end)

    {_namespace, diagnostics} =
      paths
      |> Map.keys()
      |> Enum.sort()
      |> Enum.reduce({namespace, []}, fn path, {namespace, diagnostics} ->
        case insert_path(path, namespace) do
          {:ok, namespace} -> {namespace, diagnostics}
          {:error, diagnostic} -> {namespace, [diagnostic | diagnostics]}
        end
      end)

    case diagnostics do
      [] -> :ok
      _ -> {:error, {:filesystem_namespace_conflicts, Enum.reverse(diagnostics)}}
    end
  end

  defp insert_path(path, namespace) do
    segments = String.split(path, "/")

    cond do
      String.ends_with?(path, "/") ->
        {:error, %{code: :directory_marker_unsupported, path: path}}

      not String.valid?(path) or path == "" or String.contains?(path, "\\") or
          Enum.any?(segments, &(&1 in ["", ".", ".."])) ->
        {:error, %{code: :unsupported_path, path: path}}

      Enum.any?(segments, &incompatible?/1) ->
        {:error, %{code: :incompatible_filesystem_path, path: path}}

      true ->
        insert_segments(segments, namespace, "", "", path, :regular)
    end
  end

  defp insert_segments([part | rest], namespace, exact_prefix, folded_prefix, target, final_type) do
    exact = exact_prefix <> part
    folded = folded_prefix <> (part |> :string.casefold() |> String.normalize(:nfc))
    type = if rest == [], do: final_type, else: :directory

    case Map.fetch(namespace, folded) do
      {:ok, {^exact, :directory}} when type == :directory ->
        insert_segments(rest, namespace, exact <> "/", folded <> "/", target, final_type)

      :error ->
        namespace = Map.put(namespace, folded, {exact, type})
        insert_segments(rest, namespace, exact <> "/", folded <> "/", target, final_type)

      {:ok, {other, _type}} ->
        {:error, %{code: :filesystem_collision, path: target, other: other}}
    end
  end

  defp insert_segments([], namespace, _exact, _folded, _target, _final_type), do: {:ok, namespace}

  defp validate_directories(directories) when is_list(directories) do
    Enum.reduce_while(directories, {:ok, %{}}, fn path, {:ok, namespace} ->
      if is_binary(path) do
        with {:ok, _} <- insert_path(path, %{}),
             {:ok, namespace} <-
               insert_segments(String.split(path, "/"), namespace, "", "", path, :directory) do
          {:cont, {:ok, namespace}}
        else
          {:error, diagnostic} ->
            {:halt, {:error, {:filesystem_namespace_conflicts, [diagnostic]}}}
        end
      else
        {:halt, {:error, :invalid_argument}}
      end
    end)
    |> case do
      {:ok, _namespace} -> :ok
      error -> error
    end
  end

  defp validate_directories(_directories), do: {:error, :invalid_argument}

  defp incompatible?(part),
    do:
      byte_size(part) > 255 or Regex.match?(@incompatible, part) or
        Regex.match?(@device_name, part) or String.ends_with?(part, [" ", "."])

  defp unchanged_bucket(backend, bucket, before, opts) do
    case backend.get("bucket:#{bucket}", reads(opts)) do
      {:ok, ^before} -> :ok
      {:ok, _} -> {:error, :conflict}
      error -> error
    end
  end

  defp bucket_touch(_bucket, nil), do: []
  defp bucket_touch(bucket, record), do: [{:put, "bucket:#{bucket}", record.value, %{}}]
  defp comparison(key, nil), do: {:exists, key, :==, false}
  defp comparison(key, record), do: {:mod_revision, key, :==, record.mod_revision}
  defp policy_key(bucket), do: "ess:v2:filesystem_namespace:" <> Keys.encode_component(bucket)
  defp head_prefix(bucket), do: Keys.object_head_prefix() <> Keys.encode_component(bucket) <> ":"

  defp reads(opts),
    do:
      Keyword.put(Keyword.take(opts, [:engine, :timeout, :barrier]), :consistency, :linearizable)

  defp transaction_opts(opts), do: Keyword.take(opts, [:engine, :timeout, :barrier])
  defp backend(opts), do: Keyword.get(opts, :backend, Backend)
end
