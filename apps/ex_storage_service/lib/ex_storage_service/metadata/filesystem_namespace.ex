defmodule ExStorageService.Metadata.FilesystemNamespace do
  @moduledoc """
  Explicit, durable filesystem namespaces for dedicated buckets.

  `enable/2` fences publication before validating populated storage. Conflicts
  leave the policy pending so operators can delete individual conflicting
  versions and retry activation. Policies survive bucket deletion and recreation.
  Ordinary buckets retain flat S3 keys. Trailing-slash objects are unsupported.

  Optional `directories: ["knowledge", "outer/inner"]` reserves directory
  roots even while empty, including their ancestors. Reservations are a durable
  union across activations and bucket generations. Inspect `status/2` before
  changing a host's bundle-prefix configuration.

  Every head transition compares the policy record and the bucket revision in
  the same transaction. Namespace reads are linearizable and bracketed by the
  bucket revision. A failed transaction must rebuild the namespace validation.

  Activation and visible head publication scan the bucket's current heads and
  sort visible paths, costing O(H + F log F) work and O(H + F) memory for H head
  records and F visible files. This opt-in policy targets bounded dedicated
  filesystem buckets. Flat S3 buckets only read and compare the policy key.
  """

  alias ExStorageService.Metadata.{BucketLifecycle, Keys, ListIndex}
  alias ExStorageService.Metadata.Backend.Concord, as: Backend

  @attempts 16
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
  def augment(backend, bucket, spec, opts) do
    changes = head_changes(bucket, spec.success)

    if map_size(changes) == 0 do
      {:ok, spec}
    else
      with {:ok, policy} <- backend.get(policy_key(bucket), reads(opts)),
           :ok <- policy_allows(policy, changes),
           {:ok, spec} <- validate_publication(backend, bucket, spec, policy, changes, opts) do
        {:ok, %{spec | compare: [comparison(policy_key(bucket), policy) | spec.compare]}}
      end
    end
  end

  defp protect(_bucket, _opts, 0), do: {:error, :compare_retry_exhausted}

  defp protect(bucket, opts, attempts) do
    backend = backend(opts)
    key = policy_key(bucket)

    with {:ok, record} <- backend.get(key, reads(opts)) do
      with {:ok, value} <- protected_policy(record, Keyword.get(opts, :directories, [])) do
        if record == nil or record.value != value do
          spec = %{
            compare: [comparison(key, record)],
            success: [{:put, key, value, %{}}],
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
  end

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
    if Enum.any?(changes, fn {_key, head} -> visible?(head) end) do
      with {:ok, guard} <- BucketLifecycle.guard(backend, bucket, opts),
           {:ok, observed} <- snapshot(backend, bucket, opts),
           paths = Enum.reduce(changes, observed.paths, &apply_head/2),
           result = check_paths(paths, Map.get(policy.value, :directories, [])),
           :ok <- unchanged_bucket(backend, bucket, observed.bucket, opts),
           :ok <- result do
        {:ok,
         %{
           spec
           | compare:
               guard.compare ++ [comparison("bucket:#{bucket}", observed.bucket) | spec.compare],
             success: guard.success ++ spec.success
         }}
      end
    else
      {:ok, spec}
    end
  end

  defp policy_allows(nil, _changes), do: :ok
  defp policy_allows(%{value: %{schema: 1, scope: :bucket, state: :active}}, _changes), do: :ok

  defp policy_allows(%{value: %{schema: 1, scope: :bucket, state: :pending}}, changes) do
    if Enum.any?(changes, fn {_key, head} -> visible?(head) end),
      do: {:error, :filesystem_namespace_not_active},
      else: :ok
  end

  defp policy_allows(_policy, _changes), do: {:error, :filesystem_namespace_policy_invalid}

  defp snapshot(backend, bucket, opts) do
    with {:ok, record} <- backend.get("bucket:#{bucket}", reads(opts)) do
      case record do
        nil ->
          {:ok, %{bucket: nil, paths: %{}}}

        %{value: value} ->
          with :ok <-
                 ListIndex.mutation_ready(
                   backend,
                   bucket,
                   BucketLifecycle.generation(value),
                   opts
                 ),
               {:ok, heads} <- backend.prefix_scan(head_prefix(bucket), reads(opts)),
               {:ok, paths} <- current_paths(bucket, heads) do
            {:ok, %{bucket: record, paths: paths}}
          end
      end
    end
  end

  defp current_paths(bucket, heads) do
    Enum.reduce_while(heads, {:ok, %{}}, fn {record_key, head}, {:ok, paths} ->
      encoded = String.replace_prefix(record_key, head_prefix(bucket), "")

      case Keys.decode_component(encoded) do
        {:ok, key} ->
          if Map.get(head, :bucket) == bucket and Map.get(head, :key) == key do
            {:cont, {:ok, apply_head({key, head}, paths)}}
          else
            {:halt, {:error, :invalid_object_metadata}}
          end

        :error ->
          {:halt, {:error, :invalid_object_metadata}}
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
