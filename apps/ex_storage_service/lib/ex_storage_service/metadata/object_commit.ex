defmodule ExStorageService.Metadata.ObjectCommit do
  @moduledoc """
  Atomic v2 object metadata commits.

  Each logical operation writes an operation record in the same Concord
  transaction as the immutable version and mutable head. That record is the
  source of truth when the transaction result is ambiguous.
  """

  alias ExStorageService.Metadata.Backend.Concord, as: ConcordBackend
  alias ExStorageService.Metadata.BucketLifecycle
  alias ExStorageService.Metadata.Keys
  alias ExStorageService.Metadata.OperationIntents

  @default_max_attempts 16

  @type commit_result :: %{
          operation_id: String.t(),
          version_id: String.t(),
          kind: :put | :delete_marker | :deleted
        }

  @spec put(String.t(), String.t(), map(), keyword()) ::
          {:ok, commit_result()} | {:error, term()}
  def put(bucket, key, metadata, opts \\ []) do
    with :ok <- ensure_v2_writes(opts),
         :ok <- ExStorageService.Metadata.LegacyObject.prepare(backend(opts), bucket, key, opts) do
      operation_id = Keyword.get_lazy(opts, :operation_id, &generate_operation_id/0)
      version_id = Keyword.get_lazy(opts, :version_id, &generate_version_id/0)

      commit_new_version(
        bucket,
        key,
        metadata,
        operation_id,
        version_id,
        :put,
        opts
      )
    end
  end

  @spec delete_marker(String.t(), String.t(), keyword()) ::
          {:ok, commit_result()} | {:error, term()}
  def delete_marker(bucket, key, opts \\ []) do
    with :ok <- ensure_v2_writes(opts),
         :ok <- ExStorageService.Metadata.LegacyObject.prepare(backend(opts), bucket, key, opts) do
      operation_id = Keyword.get_lazy(opts, :operation_id, &generate_operation_id/0)
      version_id = Keyword.get_lazy(opts, :version_id, &generate_version_id/0)
      now = Keyword.get_lazy(opts, :timestamp, &timestamp/0)

      metadata = %{
        is_delete_marker: true,
        delete_marker: true,
        object_type: :blob,
        created_at: now,
        updated_at: now
      }

      commit_new_version(
        bucket,
        key,
        metadata,
        operation_id,
        version_id,
        :delete_marker,
        opts
      )
    end
  end

  @doc """
  Permanently removes one metadata version and atomically repairs the head.

  Blob bytes are intentionally untouched.
  """
  @spec delete_version(String.t(), String.t(), String.t(), keyword()) ::
          {:ok, commit_result()} | {:error, term()}
  def delete_version(bucket, key, version_id, opts \\ []) do
    with :ok <- ensure_v2_writes(opts),
         :ok <- ExStorageService.Metadata.LegacyObject.prepare(backend(opts), bucket, key, opts) do
      operation_id = Keyword.get_lazy(opts, :operation_id, &generate_operation_id/0)
      backend = backend(opts)
      operation_key = Keys.outbox(operation_id)

      request_fingerprint =
        request_fingerprint(bucket, key, :deleted, %{version_id: version_id}, opts)

      case resolve(backend, operation_key, request_fingerprint, opts) do
        {:ok, result} ->
          {:ok, result}

        :not_found ->
          do_delete_version(
            backend,
            bucket,
            key,
            version_id,
            operation_id,
            operation_key,
            request_fingerprint,
            opts,
            max_attempts(opts)
          )

        {:error, reason} ->
          {:error, reason}
      end
    end
  end

  @spec get_head(String.t(), String.t(), keyword()) ::
          {:ok, map()} | {:error, :not_found | term()}
  def get_head(bucket, key, opts \\ []) do
    with {:ok, selected} <- latest_record(backend(opts), bucket, key, opts) do
      case selected.record do
        nil -> {:error, :not_found}
        %{value: version} -> {:ok, version_to_public(version)}
      end
    end
  end

  @doc "Deletes the current object only if the selected head still satisfies the predicate."
  @spec delete_current_if(String.t(), String.t(), (map() -> boolean()), keyword()) ::
          {:ok, :skipped | commit_result()} | {:error, term()}
  def delete_current_if(bucket, key, predicate, opts \\ []) do
    with {:ok, selected} <- latest_record(backend(opts), bucket, key, opts) do
      if selected.record && not Map.get(selected.record.value, :delete_marker, false) &&
           predicate.(version_to_public(selected.record.value)) do
        delete_opts =
          Keyword.merge(opts,
            bucket_versioning: true,
            if_head_revision: selected.head.mod_revision
          )

        case delete_marker(bucket, key, delete_opts) do
          {:error, :precondition_failed} -> {:ok, :skipped}
          result -> result
        end
      else
        {:ok, :skipped}
      end
    end
  end

  # Independent linearizable reads do not form a snapshot. Bracket the selected
  # record with the head revision, including for the replaceable null version.
  # Pin the bucket generation across retries, but not its revision: unrelated
  # object writes touch that revision and must not invalidate this selection.
  defp latest_record(backend, bucket, key, opts) do
    with {:ok, generation} <- read_generation(backend, bucket, opts) do
      latest_record(backend, bucket, key, generation, opts, max_attempts(opts))
    end
  end

  defp latest_record(_backend, _bucket, _key, _generation, _opts, 0),
    do: {:error, :compare_retry_exhausted}

  defp latest_record(backend, bucket, key, generation, opts, attempts) do
    head_key = Keys.object_head(bucket, key)
    reads = selection_read_opts(opts)

    with {:ok, head} <- backend.get(head_key, reads),
         version_id = value_field(head, :version_id),
         version_key =
           if(is_binary(version_id), do: Keys.object_version(bucket, key, version_id)),
         {:ok, record} <- if(version_key, do: backend.get(version_key, reads), else: {:ok, nil}),
         {:ok, after_head} <- backend.get(head_key, reads),
         :ok <- revalidate_generation(backend, bucket, generation, opts) do
      cond do
        head != after_head ->
          latest_record(backend, bucket, key, generation, opts, attempts - 1)

        version_key != nil and record == nil ->
          {:error, :invalid_object_metadata}

        true ->
          {:ok,
           %{
             head: head,
             key: version_key,
             record: record,
             version_id: version_id,
             compare: [head_compare(head_key, head)]
           }}
      end
    end
  end

  defp read_generation(backend, bucket, opts) do
    with {:ok, record} <- backend.get("bucket:#{bucket}", selection_read_opts(opts)) do
      case record do
        nil ->
          {:error, :bucket_not_found}

        %{value: value} ->
          generation = BucketLifecycle.generation(value)

          if Keyword.has_key?(opts, :bucket_generation) and
               opts[:bucket_generation] != generation,
             do: {:error, :bucket_generation_changed},
             else: {:ok, generation}
      end
    end
  end

  defp revalidate_generation(backend, bucket, generation, opts) do
    case read_generation(backend, bucket, opts) do
      {:ok, ^generation} -> :ok
      {:ok, _changed} -> {:error, :bucket_generation_changed}
      {:error, :bucket_not_found} -> {:error, :bucket_generation_changed}
      error -> error
    end
  end

  defp selection_read_opts(opts), do: Keyword.put(read_opts(opts), :consistency, :linearizable)

  @doc false
  def has_state(bucket, key, opts \\ []) do
    case backend(opts).get(Keys.object_head(bucket, key), read_opts(opts)) do
      {:ok, nil} -> ExStorageService.Metadata.ListIndex.authoritative?(bucket, opts)
      {:ok, _} -> {:ok, true}
      error -> error
    end
  end

  @spec get_version(String.t(), String.t(), String.t(), keyword()) ::
          {:ok, map()} | {:error, :not_found | term()}
  def get_version(bucket, key, version_id, opts \\ []) do
    backend = backend(opts)

    with {:ok, generation} <- read_generation(backend, bucket, opts),
         {:ok, record} <-
           backend.get(Keys.object_version(bucket, key, version_id), selection_read_opts(opts)),
         :ok <- revalidate_generation(backend, bucket, generation, opts) do
      case record do
        %{value: version} -> {:ok, version_to_public(version)}
        nil -> {:error, :not_found}
      end
    end
  end

  @spec list_versions(String.t(), String.t(), keyword()) ::
          {:ok, [map()]} | {:error, term()}
  def list_versions(bucket, key, opts \\ []) do
    prefix = Keys.object_version_prefix(bucket, key)

    with {:ok, records} <- backend(opts).prefix_scan(prefix, read_opts(opts)) do
      versions =
        records
        |> Enum.map(fn {_record_key, version} -> version_to_public(version) end)
        |> Enum.sort_by(
          fn version -> {Map.get(version, :created_at, ""), version.version_id} end,
          :desc
        )

      {:ok, versions}
    end
  end

  @doc "Reads tags from the selected current or explicit object version."
  def get_tags(bucket, key, version_id, opts \\ []) do
    with {:ok, selected} <- tag_record(backend(opts), bucket, key, version_id, opts),
         :ok <- taggable(selected.record.value) do
      {:ok, %{tags: Map.get(selected.record.value, :tags, %{}), version_id: selected.version_id}}
    end
  end

  @doc "Changes only tags, fenced by the bucket, version and selected current head."
  def set_tags(bucket, key, version_id, tags, opts \\ []) do
    with :ok <- ensure_v2_writes(opts),
         {:ok, tags} <- ExStorageService.Storage.Tags.validate(tags) do
      update_tags(backend(opts), bucket, key, version_id, tags, opts, max_attempts(opts))
    end
  end

  defp update_tags(_backend, _bucket, _key, _version, _tags, _opts, 0),
    do: {:error, :compare_retry_exhausted}

  defp update_tags(backend, bucket, key, version_id, tags, opts, attempts) do
    with {:ok, guard} <- BucketLifecycle.guard(backend, bucket, opts),
         {:ok, selected} <- tag_record(backend, bucket, key, version_id, opts),
         :ok <- taggable(selected.record.value) do
      spec = %{
        compare:
          guard.compare ++
            selected.compare ++
            [revision_compare(selected.key, selected.record)],
        success:
          guard.success ++
            [{:put, selected.key, Map.put(selected.record.value, :tags, tags), %{}}],
        failure: []
      }

      with {:ok, spec} <- ExStorageService.Metadata.ListIndex.augment(backend, bucket, spec, opts) do
        case backend.transaction(spec, Keyword.take(opts, [:engine, :timeout])) do
          {:ok, %{succeeded: true}} ->
            {:ok, %{version_id: selected.version_id}}

          {:ok, %{succeeded: false}} ->
            update_tags(backend, bucket, key, version_id, tags, opts, attempts - 1)

          {:error, _} = error ->
            error
        end
      else
        {:error, :conflict} ->
          update_tags(backend, bucket, key, version_id, tags, opts, attempts - 1)

        {:error, _} = error ->
          error
      end
    end
  end

  defp taggable(version) do
    if Map.get(version, :delete_marker, Map.get(version, :is_delete_marker, false)),
      do: {:error, :delete_marker},
      else: :ok
  end

  defp tag_record(backend, bucket, key, nil, opts) do
    with {:ok, selected} <- latest_record(backend, bucket, key, opts) do
      cond do
        selected.record != nil -> {:ok, selected}
        selected.head == nil -> legacy_tags_if_unmigrated(backend, bucket, key, nil, opts)
        true -> {:error, :object_not_found}
      end
    end
  end

  defp tag_record(backend, bucket, key, version_id, opts) do
    head_key = Keys.object_head(bucket, key)

    with {:ok, head} <- backend.get(head_key, read_opts(opts)) do
      selected_id = version_id || value_field(head, :version_id)
      selected_key = if selected_id, do: Keys.object_version(bucket, key, selected_id)

      with {:ok, record} <-
             if(selected_key, do: backend.get(selected_key, read_opts(opts)), else: {:ok, nil}) do
        cond do
          record != nil ->
            {:ok,
             %{
               key: selected_key,
               record: record,
               version_id: selected_id,
               compare: if(is_nil(version_id), do: [head_compare(head_key, head)], else: [])
             }}

          head == nil ->
            legacy_tags_if_unmigrated(backend, bucket, key, version_id, opts)

          true ->
            {:error, if(is_nil(version_id), do: :object_not_found, else: :version_not_found)}
        end
      end
    end
  end

  defp legacy_tags_if_unmigrated(backend, bucket, key, version_id, opts) do
    with {:ok, false} <- ExStorageService.Metadata.ListIndex.authoritative?(bucket, opts) do
      legacy_tag_record(backend, bucket, key, version_id, opts)
    else
      {:ok, true} ->
        {:error, if(is_nil(version_id), do: :object_not_found, else: :version_not_found)}

      error ->
        error
    end
  end

  defp legacy_tag_record(backend, bucket, key, version_id, opts) do
    list_key = "obj_ver_list:#{bucket}:#{key}"

    with {:ok, list} <- backend.get(list_key, read_opts(opts)) do
      id =
        version_id ||
          case list do
            %{value: [latest | _]} -> latest
            _ -> "null"
          end

      record_key =
        if id == "null",
          do: "obj:#{bucket}:#{key}",
          else: "obj_ver:#{bucket}:#{key}:#{id}"

      case backend.get(record_key, read_opts(opts)) do
        {:ok, nil} ->
          {:error, if(is_nil(version_id), do: :object_not_found, else: :version_not_found)}

        {:ok, record} ->
          {:ok,
           %{
             key: record_key,
             record: record,
             version_id: id,
             compare: [
               head_compare(Keys.object_head(bucket, key), nil),
               revision_compare(list_key, list)
             ]
           }}

        error ->
          error
      end
    end
  end

  defp commit_new_version(
         bucket,
         key,
         metadata,
         operation_id,
         version_id,
         kind,
         opts
       ) do
    backend = backend(opts)
    operation_key = Keys.outbox(operation_id)
    request_fingerprint = request_fingerprint(bucket, key, kind, metadata, opts)

    case resolve(backend, operation_key, request_fingerprint, opts) do
      {:ok, result} ->
        {:ok, result}

      :not_found ->
        do_commit_new_version(
          backend,
          bucket,
          key,
          metadata,
          operation_id,
          operation_key,
          version_id,
          kind,
          request_fingerprint,
          opts,
          max_attempts(opts)
        )

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp do_commit_new_version(
         _backend,
         _bucket,
         _key,
         _meta,
         _op,
         _op_key,
         _vid,
         _kind,
         _fingerprint,
         _opts,
         0
       ),
       do: {:error, :compare_retry_exhausted}

  defp do_commit_new_version(
         backend,
         bucket,
         key,
         metadata,
         operation_id,
         operation_key,
         candidate_version_id,
         kind,
         request_fingerprint,
         opts,
         attempts_left
       ) do
    head_key = Keys.object_head(bucket, key)

    with {:ok, bucket_guard} <- BucketLifecycle.guard(backend, bucket, opts),
         {:ok, policy} <- version_policy(backend, bucket, candidate_version_id, kind, opts),
         :ok <- check_versioning_state(policy, opts[:expected_versioning_state]),
         version_id = policy.version_id,
         version_key = Keys.object_version(bucket, key, version_id),
         {:ok, previous_version} <- backend.get(version_key, read_opts(opts)),
         {:ok, observed_head} <- backend.get(head_key, read_opts(opts)),
         :ok <- check_head_revision(observed_head, opts[:if_head_revision]),
         :ok <- check_preconditions(backend, bucket, key, observed_head, opts),
         {:ok, parent_version_id} <-
           observed_parent_version_id(backend, bucket, key, observed_head, opts),
         {:ok, cluster_metadata} <-
           cluster_metadata_operations(backend, metadata, opts),
         {:ok, events} <- operation_events(cluster_metadata.repair_events, opts),
         {:ok, intent} <-
           operation_intent_operations(operation_id, metadata, backend, cluster_metadata, opts) do
      now = Map.get(metadata, :created_at, timestamp())
      delete_marker? = kind == :delete_marker

      version =
        metadata
        |> Map.put(:schema, 2)
        |> Map.put(:bucket, bucket)
        |> Map.put(:key, key)
        |> Map.put(:version_id, version_id)
        |> Map.put(
          :parent_version_id,
          if(parent_version_id == version_id,
            do: value_field(previous_version, :parent_version_id),
            else: parent_version_id
          )
        )
        |> Map.put(:delete_marker, delete_marker?)
        |> Map.put(:is_delete_marker, delete_marker?)
        |> Map.put_new(:object_type, :blob)
        |> Map.put_new(:created_at, now)
        |> put_if_present(:durability, cluster_metadata.durability)

      head = %{
        schema: 2,
        bucket: bucket,
        key: key,
        version_id: if(policy.remove?, do: nil, else: version_id),
        delete_marker: delete_marker?,
        deleted: policy.remove?,
        etag: Map.get(version, :etag),
        updated_at: Map.get(metadata, :updated_at, now)
      }

      result = %{
        operation_id: operation_id,
        version_id: version_id,
        kind: if(policy.remove?, do: :deleted, else: kind)
      }

      result =
        if Map.has_key?(policy, :state),
          do: Map.put(result, :versioning_state, policy.state),
          else: result

      operation = %{
        schema: 2,
        operation_id: operation_id,
        request_fingerprint: request_fingerprint,
        result: result,
        events: events,
        committed_at: now
      }

      with {:ok, completion} <-
             ExStorageService.Metadata.MultipartCommit.completion_operations(
               backend,
               bucket,
               key,
               result,
               opts
             ) do
        spec = %{
          compare:
            [
              head_compare(head_key, observed_head),
              {:exists, operation_key, :==, false},
              if(policy.null?,
                do: revision_compare(version_key, previous_version),
                else: {:exists, version_key, :==, false}
              )
            ] ++
              policy.compare ++
              bucket_guard.compare ++
              cluster_metadata.compare ++ intent.compare ++ completion.compare,
          success:
            [
              if(policy.remove?,
                do: {:delete, {:key, version_key}, %{}},
                else: {:put, version_key, version, %{}}
              ),
              {:put, head_key, head, %{}}
            ] ++
              bucket_guard.success ++
              blob_operations(version, now, cluster_metadata) ++
              cluster_metadata.success ++
              intent.success ++ completion.success ++ [{:put, operation_key, operation, %{}}],
          failure: []
        }

        with {:ok, spec} <-
               ExStorageService.Metadata.ListIndex.augment(backend, bucket, spec, opts) do
          attempt_key = attempt_key(operation_id, spec)

          case backend.transaction(spec, transaction_opts(opts, attempt_key)) do
            {:ok, %{succeeded: true}} ->
              {:ok, result}

            {:ok, %{succeeded: false}} ->
              retry_or_resolve(
                backend,
                operation_key,
                request_fingerprint,
                opts,
                fn ->
                  do_commit_new_version(
                    backend,
                    bucket,
                    key,
                    metadata,
                    operation_id,
                    operation_key,
                    candidate_version_id,
                    kind,
                    request_fingerprint,
                    opts,
                    attempts_left - 1
                  )
                end
              )

            {:error, reason}
            when reason in [:timeout, :unknown, :cluster_not_ready, :no_leader] ->
              resolve_ambiguous(
                backend,
                attempt_key,
                operation_key,
                request_fingerprint,
                result,
                spec,
                opts,
                fn ->
                  do_commit_new_version(
                    backend,
                    bucket,
                    key,
                    metadata,
                    operation_id,
                    operation_key,
                    candidate_version_id,
                    kind,
                    request_fingerprint,
                    opts,
                    attempts_left - 1
                  )
                end
              )

            {:error, reason} ->
              {:error, reason}
          end
        else
          {:error, :conflict} ->
            retry_or_resolve(backend, operation_key, request_fingerprint, opts, fn ->
              do_commit_new_version(
                backend,
                bucket,
                key,
                metadata,
                operation_id,
                operation_key,
                candidate_version_id,
                kind,
                request_fingerprint,
                opts,
                attempts_left - 1
              )
            end)

          {:error, _} = error ->
            error
        end
      end
    end
  end

  defp do_delete_version(
         _backend,
         _bucket,
         _key,
         _version_id,
         _operation_id,
         _operation_key,
         _request_fingerprint,
         _opts,
         0
       ),
       do: {:error, :compare_retry_exhausted}

  defp do_delete_version(
         backend,
         bucket,
         key,
         version_id,
         operation_id,
         operation_key,
         request_fingerprint,
         opts,
         attempts_left
       ) do
    head_key = Keys.object_head(bucket, key)
    version_key = Keys.object_version(bucket, key, version_id)

    with {:ok, bucket_guard} <- BucketLifecycle.guard(backend, bucket, opts),
         {:ok, observed_head} <- backend.get(head_key, read_opts(opts)),
         {:ok, observed_version} <- backend.get(version_key, read_opts(opts)),
         {:ok, selected} <-
           replacement_version(backend, bucket, key, observed_head, observed_version, opts),
         {:ok, events} <- operation_events([], opts) do
      if observed_version == nil do
        {:ok, %{operation_id: operation_id, version_id: version_id, kind: :deleted}}
      else
        deleting_head? = value_field(observed_head, :version_id) == version_id
        replacement = selected.version

        result = %{operation_id: operation_id, version_id: version_id, kind: :deleted}

        operation = %{
          schema: 2,
          operation_id: operation_id,
          request_fingerprint: request_fingerprint,
          result: result,
          events: events,
          committed_at: timestamp()
        }

        head_ops =
          if deleting_head? do
            replacement_head_operation(head_key, bucket, key, replacement)
          else
            []
          end

        spec = %{
          compare:
            [
              head_compare(head_key, observed_head),
              {:mod_revision, version_key, :==, observed_version.mod_revision},
              {:exists, operation_key, :==, false}
            ] ++
              bucket_guard.compare ++
              selected.compare ++ replacement_compare(bucket, key, replacement),
          success:
            [{:delete, {:key, version_key}, %{}}] ++
              head_ops ++ bucket_guard.success ++ [{:put, operation_key, operation, %{}}],
          failure: []
        }

        with {:ok, spec} <-
               ExStorageService.Metadata.ListIndex.augment(backend, bucket, spec, opts) do
          attempt_key = attempt_key(operation_id, spec)

          case backend.transaction(spec, transaction_opts(opts, attempt_key)) do
            {:ok, %{succeeded: true}} ->
              {:ok, result}

            {:ok, %{succeeded: false}} ->
              retry_or_resolve(backend, operation_key, request_fingerprint, opts, fn ->
                do_delete_version(
                  backend,
                  bucket,
                  key,
                  version_id,
                  operation_id,
                  operation_key,
                  request_fingerprint,
                  opts,
                  attempts_left - 1
                )
              end)

            {:error, reason}
            when reason in [:timeout, :unknown, :cluster_not_ready, :no_leader] ->
              resolve_ambiguous(
                backend,
                attempt_key,
                operation_key,
                request_fingerprint,
                result,
                spec,
                opts,
                fn ->
                  do_delete_version(
                    backend,
                    bucket,
                    key,
                    version_id,
                    operation_id,
                    operation_key,
                    request_fingerprint,
                    opts,
                    attempts_left - 1
                  )
                end
              )

            {:error, reason} ->
              {:error, reason}
          end
        else
          {:error, :conflict} ->
            retry_or_resolve(backend, operation_key, request_fingerprint, opts, fn ->
              do_delete_version(
                backend,
                bucket,
                key,
                version_id,
                operation_id,
                operation_key,
                request_fingerprint,
                opts,
                attempts_left - 1
              )
            end)

          {:error, _} = error ->
            error
        end
      end
    end
  end

  defp replacement_head_operation(head_key, bucket, key, nil),
    do: [
      {:put, head_key,
       %{
         schema: 2,
         bucket: bucket,
         key: key,
         version_id: nil,
         delete_marker: true,
         deleted: true,
         updated_at: timestamp()
       }, %{}}
    ]

  defp replacement_head_operation(head_key, bucket, key, version) do
    head = %{
      schema: 2,
      bucket: bucket,
      key: key,
      version_id: version.version_id,
      delete_marker: Map.get(version, :delete_marker, false),
      etag: Map.get(version, :etag),
      updated_at: Map.get(version, :created_at)
    }

    [{:put, head_key, head, %{}}]
  end

  defp replacement_compare(_bucket, _key, nil), do: []

  defp replacement_compare(bucket, key, version),
    do: [{:exists, Keys.object_version(bucket, key, version.version_id), :==, true}]

  defp replacement_version(_backend, _bucket, _key, _head, nil, _opts),
    do: {:ok, %{version: nil, compare: []}}

  defp replacement_version(backend, bucket, key, head, observed, opts) do
    if value_field(head, :version_id) == value_field(observed, :version_id) do
      parent = value_field(observed, :parent_version_id)

      if is_binary(parent) and parent != value_field(observed, :version_id) do
        parent_key = Keys.object_version(bucket, key, parent)

        case backend.get(parent_key, Keyword.put(read_opts(opts), :consistency, :linearizable)) do
          {:ok, nil} ->
            indexed_replacement(backend, bucket, key, opts, [{:exists, parent_key, :==, false}])

          {:ok, %{value: version, mod_revision: revision}} ->
            {:ok,
             %{
               version: version_to_public(version),
               compare: [{:mod_revision, parent_key, :==, revision}]
             }}

          error ->
            error
        end
      else
        indexed_replacement(backend, bucket, key, opts, [])
      end
    else
      {:ok, %{version: nil, compare: []}}
    end
  end

  defp indexed_replacement(backend, bucket, key, opts, compare) do
    alias ExStorageService.Metadata.ListIndex
    alias ExStorageService.Metadata.ListIndex.Codec

    select = fn encoded, summary ->
      case Codec.decode_version(encoded) do
        {:ok, %{key: ^key, version_id: id, is_latest: false}} ->
          version_key = Keys.object_version(bucket, key, id)

          if Map.get(summary, :version_id) == id and Map.get(summary, :key) == key do
            case backend.get(
                   version_key,
                   Keyword.put(read_opts(opts), :consistency, :linearizable)
                 ) do
              {:ok, %{value: value, mod_revision: revision}} ->
                {:emit, encoded,
                 %{
                   version: version_to_public(value),
                   compare: [{:mod_revision, version_key, :==, revision}]
                 }}

              {:ok, nil} ->
                {:error, :listing_index_corrupt}

              error ->
                error
            end
          else
            {:error, :listing_index_corrupt}
          end

        {:ok, %{key: other}} when other != key ->
          :stop

        _ ->
          {:error, :listing_index_corrupt}
      end
    end

    page_opts =
      opts
      |> Keyword.put(:backend, backend)
      |> Keyword.put(:limit, 1)
      |> Keyword.put(:select, select)

    with {:ok, page} <-
           ListIndex.page(bucket, :versions, Codec.version_prefix(key) <> <<1>>, page_opts) do
      case page.entries do
        [] -> {:ok, %{version: nil, compare: compare}}
        [{_, selected} | _] -> {:ok, %{selected | compare: compare ++ selected.compare}}
      end
    end
  end

  defp blob_operations(_version, _now, %{descriptor: descriptor})
       when not is_nil(descriptor),
       do: []

  defp blob_operations(%{content_hash: hash, size: size}, now, _cluster_metadata)
       when is_binary(hash) and is_integer(size) do
    blob = %{
      schema: 2,
      hash: hash,
      algorithm: :sha256,
      size: size,
      desired_replication_factor: 1,
      created_at: now
    }

    [{:put, Keys.blob(hash), blob, %{}}]
  end

  defp blob_operations(_version, _now, _cluster_metadata), do: []

  defp cluster_metadata_operations(backend, metadata, opts) do
    case Keyword.fetch(opts, :durability) do
      {:ok, durability} ->
        do_cluster_metadata_operations(backend, metadata, durability, opts)

      :error ->
        empty_cluster_metadata()
    end
  end

  defp empty_cluster_metadata do
    {:ok,
     %{
       compare: [],
       success: [],
       descriptor: nil,
       durability: nil,
       repair_events: []
     }}
  end

  defp operation_events(repair_events, opts) do
    events = repair_events ++ Keyword.get(opts, :events, [])

    if Enum.all?(events, &valid_event?/1),
      do: {:ok, Enum.uniq_by(events, &Map.fetch!(&1, :id))},
      else: {:error, :invalid_outbox_event}
  end

  defp valid_event?(event) when is_map(event) do
    is_binary(Map.get(event, :id)) and Map.get(event, :id) != "" and
      is_atom(Map.get(event, :kind)) and Map.get(event, :state) == :pending and
      is_map(Map.get(event, :payload))
  end

  defp valid_event?(_event), do: false

  defp operation_intent_operations(operation_id, metadata, backend, cluster_metadata, opts) do
    cutoff = Map.get(cluster_metadata, :publication_after_ms)

    case {Keyword.get(opts, :operation_intent, false), Map.get(metadata, :content_hash), cutoff} do
      {false, _hash, cutoff} when is_integer(cutoff) ->
        {:error, :blob_cleanup_in_progress}

      {true, hash, cutoff} when is_binary(hash) ->
        intent_opts = Keyword.put(opts, :backend, backend)

        intent_opts =
          if is_integer(cutoff),
            do: Keyword.put(intent_opts, :created_after_ms, cutoff),
            else: intent_opts

        operation_intents(opts).commit_operations(
          operation_id,
          hash,
          intent_opts
        )

      _other ->
        {:ok, %{compare: [], success: []}}
    end
  end

  defp do_cluster_metadata_operations(backend, metadata, durability, opts) do
    with {:ok, evidence} <- validate_durability(metadata, durability),
         descriptor_key = Keys.blob(evidence.descriptor.hash),
         {:ok, observed_descriptor} <- backend.get(descriptor_key, read_opts(opts)),
         :ok <- validate_blob_descriptor(observed_descriptor, evidence.descriptor),
         {:ok, observed_locations} <-
           read_locations(backend, evidence.acknowledgements, opts),
         {:ok, publication_after_ms} <- publication_after_ms(observed_locations) do
      descriptor =
        merge_blob_descriptor(observed_descriptor, evidence.descriptor)

      {:ok,
       %{
         compare:
           [revision_compare(descriptor_key, observed_descriptor)] ++
             location_compares(observed_locations) ++ node_compares(evidence.placement),
         success:
           [{:put, descriptor_key, descriptor, %{}}] ++
             location_operations(evidence.acknowledgements),
         descriptor: descriptor,
         durability: durability_record(evidence),
         repair_events: repair_events(evidence),
         publication_after_ms: publication_after_ms
       }}
    end
  end

  defp validate_durability(metadata, durability) when is_map(durability) do
    descriptor = plain_map(Map.get(durability, :descriptor))
    acknowledgements = Map.get(durability, :acknowledgements, [])
    placement = Map.get(durability, :placement, [])
    missing_node_ids = Map.get(durability, :missing_node_ids, [])
    configured_write_quorum = Map.get(durability, :configured_write_quorum)
    required_write_quorum = Map.get(durability, :required_write_quorum)
    achieved_replica_count = Map.get(durability, :achieved_replica_count)
    durability_mode = Map.get(durability, :durability)

    evidence = %{
      descriptor: descriptor,
      acknowledgements: acknowledgements,
      placement: placement,
      missing_node_ids: missing_node_ids,
      configured_write_quorum: configured_write_quorum,
      required_write_quorum: required_write_quorum,
      achieved_replica_count: achieved_replica_count,
      durability: durability_mode
    }

    with :ok <- validate_descriptor_identity(metadata, descriptor),
         :ok <- validate_quorum_evidence(evidence),
         :ok <- validate_ack_evidence(evidence) do
      {:ok, evidence}
    end
  end

  defp validate_durability(_metadata, _durability), do: {:error, :invalid_durability_evidence}

  defp validate_descriptor_identity(metadata, descriptor)
       when is_map(descriptor) do
    if Map.get(descriptor, :hash) == Map.get(metadata, :content_hash) and
         Map.get(descriptor, :size) == Map.get(metadata, :size) and
         Map.get(descriptor, :algorithm) == :sha256 and
         is_integer(Map.get(descriptor, :desired_replication_factor)) and
         Map.get(descriptor, :desired_replication_factor) > 0 do
      :ok
    else
      {:error, :invalid_durability_evidence}
    end
  end

  defp validate_descriptor_identity(_metadata, _descriptor),
    do: {:error, :invalid_durability_evidence}

  defp validate_quorum_evidence(evidence) do
    acknowledged = length(evidence.acknowledgements)

    if is_integer(evidence.configured_write_quorum) and
         is_integer(evidence.required_write_quorum) and
         is_integer(evidence.achieved_replica_count) and
         evidence.configured_write_quorum > 0 and evidence.required_write_quorum > 0 and
         evidence.achieved_replica_count == acknowledged and
         acknowledged >= evidence.required_write_quorum and valid_durability_mode?(evidence) do
      :ok
    else
      {:error, :invalid_durability_evidence}
    end
  end

  defp valid_durability_mode?(%{
         durability: :strict,
         required_write_quorum: write_quorum,
         configured_write_quorum: write_quorum
       }),
       do: true

  defp valid_durability_mode?(%{
         durability: :degraded,
         required_write_quorum: effective,
         configured_write_quorum: configured
       })
       when is_integer(effective) and is_integer(configured),
       do: effective < configured

  defp valid_durability_mode?(_evidence), do: false

  defp validate_ack_evidence(evidence) do
    selected_nodes =
      Map.new(evidence.placement, fn %{node: node} ->
        node = plain_map(node)
        {node.node_id, node}
      end)

    acknowledged_ids = Enum.map(evidence.acknowledgements, &Map.get(&1, :node_id))

    valid_acks? =
      Enum.all?(evidence.acknowledgements, fn ack ->
        ack = plain_map(ack)

        case Map.get(selected_nodes, ack.node_id) do
          nil ->
            false

          node ->
            ack.hash == evidence.descriptor.hash and
              ack.size == evidence.descriptor.size and
              ack.node_generation == node.generation
        end
      end)

    missing_ids = evidence.missing_node_ids |> Enum.sort() |> Enum.uniq()

    expected_missing_ids =
      selected_nodes
      |> Map.keys()
      |> Enum.reject(&(&1 in acknowledged_ids))
      |> Enum.sort()

    if valid_acks? and length(acknowledged_ids) == length(Enum.uniq(acknowledged_ids)) and
         missing_ids == expected_missing_ids do
      :ok
    else
      {:error, :invalid_durability_evidence}
    end
  end

  defp validate_blob_descriptor(nil, _descriptor), do: :ok

  defp validate_blob_descriptor(%{value: current}, descriptor) do
    if Map.get(current, :hash) == descriptor.hash and
         Map.get(current, :algorithm) == descriptor.algorithm and
         Map.get(current, :size) == descriptor.size do
      :ok
    else
      {:error, :blob_metadata_conflict}
    end
  end

  defp merge_blob_descriptor(nil, descriptor), do: descriptor

  defp merge_blob_descriptor(%{value: current}, descriptor) do
    Map.put(
      current,
      :desired_replication_factor,
      max(
        Map.get(current, :desired_replication_factor, 1),
        descriptor.desired_replication_factor
      )
    )
  end

  defp read_locations(backend, acknowledgements, opts) do
    Enum.reduce_while(acknowledgements, {:ok, []}, fn ack, {:ok, records} ->
      key = Keys.blob_location(Map.get(ack, :hash), Map.get(ack, :node_id))

      case backend.get(key, read_opts(opts)) do
        {:ok, record} -> {:cont, {:ok, [{key, record} | records]}}
        {:error, reason} -> {:halt, {:error, reason}}
      end
    end)
  end

  defp location_compares(records),
    do: Enum.map(records, fn {key, record} -> revision_compare(key, record) end)

  defp publication_after_ms(records) do
    Enum.reduce_while(records, {:ok, nil}, fn
      {_key, nil}, {:ok, cutoff} ->
        {:cont, {:ok, cutoff}}

      {_key, %{value: value}}, {:ok, cutoff} ->
        case Map.get(value, :state, Map.get(value, "state")) do
          state when state in [:deleting, "deleting"] ->
            {:halt, {:error, :blob_cleanup_in_progress}}

          state when state in [:absent, "absent"] ->
            retired_at_ms = Map.get(value, :retired_at_ms, Map.get(value, "retired_at_ms"))

            if is_integer(retired_at_ms) do
              {:cont, {:ok, max(cutoff || 0, retired_at_ms)}}
            else
              {:halt, {:error, :invalid_blob_location}}
            end

          _state ->
            {:cont, {:ok, cutoff}}
        end
    end)
  end

  defp location_operations(acknowledgements) do
    Enum.map(acknowledgements, fn ack ->
      ack = plain_map(ack)

      location = %{
        schema: 2,
        hash: ack.hash,
        node_id: ack.node_id,
        node_generation: ack.node_generation,
        state: :ready,
        size: ack.size,
        verified_at: ack.verified_at
      }

      {:put, Keys.blob_location(ack.hash, ack.node_id), location, %{}}
    end)
  end

  defp node_compares(placement) do
    Enum.flat_map(placement, fn %{node: node, mod_revision: revision} ->
      node = plain_map(node)
      key = Keys.cluster_node(node.node_id)

      [
        {:mod_revision, key, :==, revision},
        {:field, key, [:generation], :==, node.generation},
        {:field, key, [:role], :==, :data},
        {:field, key, [:enabled], :==, true},
        {:field, key, [:draining], :==, false}
      ]
    end)
  end

  defp durability_record(evidence) do
    %{
      desired_replication_factor: evidence.descriptor.desired_replication_factor,
      configured_write_quorum: evidence.configured_write_quorum,
      effective_write_quorum: evidence.required_write_quorum,
      acknowledged_replica_count: evidence.achieved_replica_count,
      acknowledged_node_ids:
        evidence.acknowledgements |> Enum.map(&Map.get(&1, :node_id)) |> Enum.sort(),
      degraded: evidence.durability == :degraded
    }
  end

  defp repair_events(evidence) do
    source_ids = evidence.acknowledgements |> Enum.map(&Map.get(&1, :node_id)) |> Enum.sort()
    repair_epoch = repair_epoch(evidence.acknowledgements)

    Enum.map(evidence.missing_node_ids, fn node_id ->
      %{
        id: fingerprint({evidence.descriptor.hash, node_id, repair_epoch}),
        kind: :repair_blob,
        state: :pending,
        payload: %{
          hash: evidence.descriptor.hash,
          target_node_id: node_id,
          source_node_ids: source_ids
        }
      }
    end)
  end

  defp repair_epoch(acknowledgements) do
    acknowledgements
    |> Enum.map(fn ack ->
      ack = plain_map(ack)

      {
        Map.get(ack, :node_id),
        Map.get(ack, :node_generation),
        Map.get(ack, :verified_at),
        Map.get(ack, :fencing_or_request_id)
      }
    end)
    |> Enum.sort()
  end

  defp revision_compare(key, nil), do: {:mod_revision, key, :==, 0}
  defp revision_compare(key, %{mod_revision: revision}), do: {:mod_revision, key, :==, revision}

  defp version_policy(backend, bucket, version_id, kind, opts) do
    if Keyword.get(opts, :bucket_versioning, false) do
      config_key = "bucket_versioning:#{bucket}"

      with {:ok, record} <- backend.get(config_key, read_opts(opts)),
           {:ok, state} <- versioning_state(record) do
        {:ok,
         %{
           state: state,
           version_id: if(state == :enabled, do: version_id, else: "null"),
           null?: state != :enabled,
           remove?: state == :disabled and kind == :delete_marker,
           compare: [revision_compare(config_key, record)]
         }}
      end
    else
      {:ok, %{version_id: version_id, null?: false, remove?: false, compare: []}}
    end
  end

  defp versioning_state(nil), do: {:ok, :disabled}

  defp versioning_state(%{value: state}) when state in [:enabled, "enabled", "Enabled"],
    do: {:ok, :enabled}

  defp versioning_state(%{value: state}) when state in [:suspended, "suspended", "Suspended"],
    do: {:ok, :suspended}

  defp versioning_state(_record), do: {:error, :invalid_versioning_state}

  # A slow unversioned multipart request may already be sending S3 progress
  # before publication. The policy's revision compare fences this decision.
  defp check_versioning_state(_policy, nil), do: :ok
  defp check_versioning_state(%{state: state}, state), do: :ok
  defp check_versioning_state(_policy, _expected), do: {:error, :multipart_completion_conflict}

  defp check_head_revision(_head, nil), do: :ok
  defp check_head_revision(%{mod_revision: revision}, revision), do: :ok
  defp check_head_revision(_head, _revision), do: {:error, :precondition_failed}

  # Preconditions are evaluated against the same revision compared by commit.
  # A failed compare retries this evaluation, so two create-only writers cannot
  # both succeed and a stale ETag cannot overwrite a concurrent replacement.
  defp check_preconditions(backend, bucket, key, nil, opts) do
    if opts[:if_match] || opts[:if_none_match] do
      with {:ok, legacy} <- backend.get("obj:#{bucket}:#{key}", read_opts(opts)) do
        check_conditions(legacy, opts)
      end
    else
      :ok
    end
  end

  defp check_preconditions(_backend, _bucket, _key, head, opts),
    do: check_conditions(head, opts)

  defp check_conditions(record, opts) do
    current = if record, do: record.value, else: %{}
    exists = record != nil and not Map.get(current, :delete_marker, false)
    etag = Map.get(current, :etag)

    matches = fn value ->
      is_binary(value) and is_binary(etag) and
        String.trim(value, "\"") == String.trim(etag, "\"")
    end

    cond do
      opts[:if_none_match] == "*" and exists ->
        {:error, :precondition_failed}

      opts[:if_none_match] not in [nil, "*"] ->
        {:error, :invalid_precondition}

      opts[:if_match] && (not exists or not matches.(opts[:if_match])) ->
        {:error, :precondition_failed}

      true ->
        :ok
    end
  end

  defp head_compare(head_key, nil), do: {:mod_revision, head_key, :==, 0}

  defp head_compare(head_key, %{mod_revision: revision}),
    do: {:mod_revision, head_key, :==, revision}

  defp value_field(nil, _field), do: nil
  defp value_field(%{value: value}, field), do: Map.get(value, field)

  defp observed_parent_version_id(_backend, _bucket, _key, observed_head, _opts)
       when not is_nil(observed_head),
       do: {:ok, value_field(observed_head, :version_id)}

  defp observed_parent_version_id(backend, bucket, key, nil, opts) do
    case backend.get("obj_ver_list:#{bucket}:#{key}", read_opts(opts)) do
      {:ok, %{value: [version_id | _]}} when is_binary(version_id) ->
        {:ok, version_id}

      {:ok, _missing_or_invalid_list} ->
        legacy_object_parent_version_id(backend, bucket, key, opts)

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp legacy_object_parent_version_id(backend, bucket, key, opts) do
    case backend.get("obj:#{bucket}:#{key}", read_opts(opts)) do
      {:ok, %{value: metadata}} when is_map(metadata) -> {:ok, Map.get(metadata, :version_id)}
      {:ok, _missing_or_invalid_metadata} -> {:ok, nil}
      {:error, reason} -> {:error, reason}
    end
  end

  defp retry_or_resolve(backend, operation_key, request_fingerprint, opts, retry) do
    case resolve(backend, operation_key, request_fingerprint, opts) do
      {:ok, result} -> {:ok, result}
      :not_found -> retry.()
      {:error, reason} -> {:error, reason}
    end
  end

  defp resolve_ambiguous(
         backend,
         attempt_key,
         operation_key,
         request_fingerprint,
         result,
         spec,
         opts,
         retry
       ) do
    case resolve(backend, operation_key, request_fingerprint, opts) do
      {:ok, prior_result} ->
        {:ok, prior_result}

      :not_found ->
        resolve_transaction_or_replay(
          backend,
          attempt_key,
          operation_key,
          request_fingerprint,
          result,
          spec,
          opts,
          retry
        )

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp resolve_transaction_or_replay(
         backend,
         attempt_key,
         operation_key,
         request_fingerprint,
         result,
         spec,
         opts,
         retry
       ) do
    case backend.resolve_transaction(attempt_key, read_opts(opts)) do
      {:ok, %{succeeded: true}} ->
        {:ok, result}

      {:ok, %{succeeded: false}} ->
        retry.()

      {:error, :not_found} ->
        replay_transaction(
          backend,
          attempt_key,
          operation_key,
          request_fingerprint,
          result,
          spec,
          opts,
          retry
        )

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp replay_transaction(
         backend,
         attempt_key,
         operation_key,
         request_fingerprint,
         result,
         spec,
         opts,
         retry
       ) do
    case backend.transaction(spec, transaction_opts(opts, attempt_key)) do
      {:ok, %{succeeded: true}} ->
        {:ok, result}

      {:ok, %{succeeded: false}} ->
        retry_or_resolve(backend, operation_key, request_fingerprint, opts, retry)

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp resolve(backend, operation_key, request_fingerprint, opts) do
    case backend.resolve_operation(operation_key, read_opts(opts)) do
      {:ok, %{value: %{request_fingerprint: ^request_fingerprint, result: result}}} ->
        {:ok, result}

      {:ok, %{value: %{request_fingerprint: _other}}} ->
        {:error, :operation_id_conflict}

      {:ok, %{value: %{operation_id: _operation_id, version_id: _version_id} = result}} ->
        {:ok, result}

      {:ok, nil} ->
        :not_found

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp request_fingerprint(bucket, key, kind, metadata, opts) do
    stable_metadata =
      Map.drop(metadata, [:created_at, :updated_at, :version_id, :parent_version_id])

    fingerprint(
      {bucket, key, kind, stable_metadata, durability_fingerprint(opts[:durability]),
       Keyword.take(opts, [:if_match, :if_none_match, :if_head_revision, :bucket_versioning])}
    )
  end

  defp durability_fingerprint(nil), do: nil

  defp durability_fingerprint(durability) when is_map(durability) do
    descriptor = plain_map(Map.get(durability, :descriptor)) || %{}

    %{
      hash: Map.get(descriptor, :hash),
      size: Map.get(descriptor, :size),
      desired_replication_factor: Map.get(descriptor, :desired_replication_factor),
      configured_write_quorum: Map.get(durability, :configured_write_quorum)
    }
  end

  defp durability_fingerprint(_other), do: :invalid

  defp attempt_key(operation_id, spec), do: operation_id <> ":" <> fingerprint(spec)

  defp fingerprint(term) do
    term
    |> :erlang.term_to_binary([:deterministic])
    |> then(&:crypto.hash(:sha256, &1))
    |> Base.url_encode64(padding: false)
  end

  defp plain_map(%_{} = struct), do: Map.from_struct(struct)
  defp plain_map(map) when is_map(map), do: map
  defp plain_map(_other), do: nil

  defp put_if_present(map, _key, nil), do: map
  defp put_if_present(map, key, value), do: Map.put(map, key, value)

  defp version_to_public(version) do
    version
    |> Map.put(:is_delete_marker, Map.get(version, :delete_marker, false))
    |> Map.put(:metadata, Map.get(version, :user_metadata, Map.get(version, :metadata, %{})))
  end

  defp backend(opts), do: Keyword.get(opts, :backend, ConcordBackend)
  defp operation_intents(opts), do: Keyword.get(opts, :operation_intents, OperationIntents)
  defp max_attempts(opts), do: Keyword.get(opts, :max_attempts, @default_max_attempts)

  defp read_opts(opts),
    do: Keyword.take(opts, [:consistency, :timeout, :engine, :barrier])

  defp transaction_opts(opts, attempt_key) do
    opts
    |> Keyword.take([:timeout, :engine, :barrier])
    |> Keyword.put(:idempotency_key, attempt_key)
  end

  defp ensure_v2_writes(opts) do
    schema =
      Keyword.get_lazy(opts, :metadata_schema, fn ->
        :ex_storage_service
        |> Application.get_env(:instance_config, [])
        |> Keyword.get(:metadata_schema, :v2)
      end)

    if schema == :v2, do: :ok, else: {:error, :v2_metadata_writes_disabled}
  end

  defp generate_operation_id, do: "object-commit-" <> random_id()

  defp generate_version_id do
    "#{System.system_time(:microsecond)}-#{random_id()}"
  end

  defp random_id, do: :crypto.strong_rand_bytes(8) |> Base.url_encode64(padding: false)
  defp timestamp, do: DateTime.utc_now() |> DateTime.to_iso8601()
end
