defmodule ExStorageService.BlobStore.LocalCAS do
  @moduledoc """
  Durable local content-addressed blob storage.

  Staging and ready files default to directories below the same `cas` root.
  Commit syncs staged bytes, closes the file, atomically renames it, and syncs
  both directories affected by the rename where the platform supports
  directory handles. The configured staging and ready roots must share a
  filesystem; a cross-device rename is rejected without copying or publishing
  partial content.

  Delete unlinks a loose blob and syncs its containing directory where
  supported. A directory-sync error after unlink is ambiguous but safely
  retryable: deleting an already absent blob syncs the directory again.

  Filesystem operations and boundary faults are injectable per call through
  `:fs_module` and `:faults`; no mutable global test state is used.
  """

  @behaviour ExStorageService.BlobStore

  alias ExStorageService.BlobStore.{ReadyBlob, Source, StagedBlob}
  alias ExStorageService.Storage.Pack

  @chunk_size 262_144
  @default_max_size 5 * 1024 * 1024 * 1024

  @type reader_result(state) ::
          {:more, binary(), state}
          | {:ok, binary(), state}
          | {:done, state}
          | {:error, term()}
          | {:error, term(), state}

  defmodule FileSystem do
    @moduledoc false

    def mkdir_p(path), do: File.mkdir_p(path)
    def open(path, modes), do: File.open(path, modes)
    def write(io, data), do: :file.write(io, data)
    def sync(io), do: :file.sync(io)
    def close(io), do: File.close(io)
    def rename(source, destination), do: File.rename(source, destination)
    def rm(path), do: File.rm(path)
    def stat(path), do: File.stat(path)
    def lstat(path), do: File.lstat(path)
    def pread(io, offset, length), do: :file.pread(io, offset, length)

    def open_directory(path) do
      :file.open(String.to_charlist(path), [:read, :raw, :directory])
    end
  end

  @impl true
  @doc """
  Stages bytes with a SHA-256 content address. Set `:compute_etag` to false
  when composing multipart bytes whose ETag comes from the part digests.
  For streamed input, `:stage_sync_bytes` syncs each chunk that crosses the
  specified byte interval before reporting progress. Commit still syncs the file.
  """
  def stage(data, opts \\ []) do
    fs = fs(opts)
    path = staging_path(opts)
    ExStorageService.Telemetry.stage_span(path, fs, fn -> do_stage(data, opts, fs, path) end)
  end

  defp do_stage(data, opts, fs, path) do
    max_size = Keyword.get(opts, :max_size, configured_max_size())

    with :ok <- validate_max_size(max_size),
         :ok <- phase(:stage, opts),
         :ok <- tagged(:stage, fs.mkdir_p(Path.dirname(path))),
         {:ok, io} <- tagged(:stage, fs.open(path, [:write, :raw, :binary, :exclusive])) do
      result = write_staged(io, data, fs, max_size, opts)
      close_result = tagged(:stage, fs.close(io))

      case {result, close_result} do
        {{:ok, {hash, etag, size}}, :ok} ->
          {:ok, %StagedBlob{path: path, hash: hash, etag: etag, size: size}}

        {{:error, _} = error, _} ->
          _ = fs.rm(path)
          error

        {{:ok, _digest}, {:error, _} = error} ->
          _ = fs.rm(path)
          error
      end
    else
      {:error, _} = error ->
        error
    end
  end

  @doc """
  Stages bytes from a state-threaded reader without buffering the full body.

  The reader receives its current state and must return `{:more, chunk, state}`
  while data remains, or `{:ok, final_chunk, state}` / `{:done, state}` when
  complete. The final reader state is returned to callers so adapters retain
  updates such as a consumed `Plug.Conn`.

  `:max_size` defaults to the configured maximum object size. Reader, write,
  and size-limit failures close and remove the partial staging file.
  """
  @spec stage_from_reader((state -> reader_result(state)), state, keyword()) ::
          {:ok, StagedBlob.t(), state} | {:error, term(), state}
        when state: term()
  def stage_from_reader(reader, initial_state, opts \\ []) when is_function(reader, 1) do
    fs = fs(opts)
    path = staging_path(opts)

    ExStorageService.Telemetry.stage_span(path, fs, fn ->
      do_stage_from_reader(reader, initial_state, opts, fs, path)
    end)
  end

  defp do_stage_from_reader(reader, initial_state, opts, fs, path) do
    max_size = Keyword.get(opts, :max_size, configured_max_size())

    with :ok <- validate_max_size(max_size),
         :ok <- phase(:stage, opts),
         :ok <- tagged(:stage, fs.mkdir_p(Path.dirname(path))),
         {:ok, io} <- tagged(:stage, fs.open(path, [:write, :raw, :binary, :exclusive])) do
      result = read_staged(io, reader, initial_state, initial_digests(), max_size, fs)
      close_result = tagged(:stage, fs.close(io))
      finish_reader_stage(result, close_result, path, fs)
    else
      {:error, reason} ->
        {:error, reason, initial_state}
    end
  end

  @doc """
  Recovers a completed caller-owned staging file without copying it.

  The path must name a regular file on the same filesystem as the destination
  CAS root. Its size and SHA-256 digest are checked against the caller's durable
  metadata before a `StagedBlob` is returned. Symlinks, non-regular files,
  changed files, mismatches, and cross-filesystem publication fail closed.

  The recovered value may be passed to `commit/2`, which performs the normal
  file sync, atomic rename, and directory sync. The caller must retain exclusive
  ownership of the path until commit or discard completes.
  """
  @spec recover_stage(Path.t(), String.t(), non_neg_integer(), keyword()) ::
          {:ok, StagedBlob.t()} | {:error, term()}
  def recover_stage(path, expected_hash, expected_size, opts \\ [])

  def recover_stage(path, expected_hash, expected_size, opts) when is_binary(path) do
    fs = fs(opts)
    path = Path.expand(path)

    with :ok <- validate_hash(expected_hash),
         :ok <- validate_expected_size(expected_size),
         :ok <- phase(:recover, opts),
         destination = blob_path(expected_hash, opts),
         :ok <- ensure_distinct_paths(path, destination),
         {:ok, source_stat} <- recoverable_file_stat(path, expected_size, fs),
         :ok <- tagged(:recover, fs.mkdir_p(Path.dirname(destination))),
         {:ok, destination_stat} <- tagged(:recover, fs.stat(Path.dirname(destination))),
         :ok <- ensure_same_filesystem(source_stat, destination_stat),
         :ok <- verify_source(Source.file(path, 0, expected_size), expected_hash, opts),
         {:ok, final_stat} <- recoverable_file_stat(path, expected_size, fs),
         :ok <- ensure_same_file(source_stat, final_stat) do
      {:ok, %StagedBlob{path: path, hash: expected_hash, etag: nil, size: expected_size}}
    end
  end

  def recover_stage(_path, _expected_hash, _expected_size, _opts),
    do: {:error, :invalid_stage_path}

  @impl true
  def commit(%StagedBlob{} = staged, opts \\ []) do
    fs = fs(opts)

    with :ok <- validate_staged(staged),
         destination = blob_path(staged.hash, opts),
         :ok <- tagged(:rename, fs.mkdir_p(Path.dirname(destination))) do
      case fs.stat(destination) do
        {:ok, %File.Stat{type: :regular, size: size}} when size == staged.size ->
          with :ok <- verify_source(Source.file(destination, 0, size), staged.hash, opts),
               :ok <- discard(staged, opts) do
            {:ok, ready(staged, destination)}
          end

        {:ok, %File.Stat{}} ->
          {:error, {:commit, :existing_blob_mismatch}}

        {:error, :enoent} ->
          publish(staged, destination, opts)

        {:error, reason} ->
          {:error, {:stat, reason}}
      end
    end
  end

  @doc """
  Publishes a checksum-verified repair, atomically replacing a corrupt path.

  The staged source is independently verified before the final same-filesystem
  rename. POSIX rename replacement keeps readers on either the old inode or the
  complete repaired inode; no partial destination is exposed.
  """
  @spec commit_repair(StagedBlob.t(), keyword()) ::
          {:ok, ReadyBlob.t()} | {:error, term()}
  def commit_repair(%StagedBlob{} = staged, opts \\ []) do
    fs = fs(opts)
    source = Source.file(staged.path, 0, staged.size)

    with :ok <- validate_staged(staged),
         :ok <- verify_source(source, staged.hash, opts),
         destination = blob_path(staged.hash, opts),
         :ok <- tagged(:rename, fs.mkdir_p(Path.dirname(destination))) do
      case fs.stat(destination) do
        {:ok, %File.Stat{type: :regular, size: size}} when size == staged.size ->
          case verify_source(Source.file(destination, 0, size), staged.hash, opts) do
            :ok ->
              with :ok <- discard(staged, opts), do: {:ok, ready(staged, destination)}

            {:error, _corrupt_or_unreadable} ->
              publish(staged, destination, opts)
          end

        {:ok, %File.Stat{type: :regular}} ->
          publish(staged, destination, opts)

        {:ok, %File.Stat{}} ->
          {:error, {:commit, :existing_blob_mismatch}}

        {:error, :enoent} ->
          publish(staged, destination, opts)

        {:error, reason} ->
          {:error, {:stat, reason}}
      end
    end
  end

  @impl true
  def discard(%StagedBlob{path: path}, opts \\ []) do
    result =
      case fs(opts).rm(path) do
        :ok -> :ok
        {:error, :enoent} -> :ok
        {:error, reason} -> {:error, {:discard, reason}}
      end

    ExStorageService.Telemetry.observe_stage(path, fs(opts))
    result
  end

  @impl true
  def stat(hash, opts \\ []) do
    with {:ok, {storage, source}} <- resolve(hash, opts) do
      {:file, _path, _offset, size} = source
      {:ok, %{hash: hash, size: size, source: source, storage: storage}}
    end
  end

  @impl true
  def open(hash, range \\ nil, opts \\ []) do
    with {:ok, {_storage, source}} <- resolve(hash, opts),
         {:ok, ranged_source} <- apply_range(source, range) do
      {:ok, ranged_source}
    end
  end

  @doc """
  Durably deletes a loose CAS blob.

  After unlinking, the containing directory is synced where supported. If that
  sync fails, the blob is already absent but an error is returned; retrying is
  safe and syncs the directory again. Packed content is not modified.
  """
  @impl true
  def delete(hash, opts \\ []) do
    fs = fs(opts)

    with :ok <- validate_hash(hash),
         :ok <- phase(:delete, opts) do
      path = blob_path(hash, opts)

      case tagged(:delete, fs.rm(path)) do
        :ok -> sync_delete_directory(fs, Path.dirname(path), opts)
        {:error, {:delete, :enoent}} -> sync_delete_directory(fs, Path.dirname(path), opts)
        {:error, _} = error -> error
      end
    end
  end

  @impl true
  def verify(hash, opts \\ []) do
    with {:ok, source} <- open(hash, nil, opts),
         :ok <- verify_source(source, hash, opts) do
      :ok
    end
  end

  @doc """
  Verifies the declared length and SHA-256 against one resolved source.
  A mismatched length is rejected before reading any file bytes.
  """
  @spec verify_sized(String.t(), non_neg_integer(), keyword()) :: :ok | {:error, term()}
  def verify_sized(hash, size, opts) do
    case open(hash, nil, opts) do
      {:ok, {:file, _, _, ^size} = source} -> verify_source(source, hash, opts)
      {:ok, _} -> {:error, :size_mismatch}
      {:error, _} = error -> error
    end
  end

  @doc """
  Ensures a hash is ready in the global CAS.

  Existing loose or packed blobs are returned unchanged. With `:bucket`,
  legacy content is streamed for checksum verification, synced, and renamed
  into the CAS using the normal durable commit path.
  """
  @spec ensure_ready(String.t(), keyword()) :: {:ok, map()} | {:error, term()}
  def ensure_ready(hash, opts \\ []) do
    case stat(hash, Keyword.delete(opts, :bucket)) do
      {:ok, ready_stat} ->
        {:ok, ready_stat}

      {:error, :not_found} ->
        promote_legacy(hash, opts)

      {:error, _} = error ->
        error
    end
  end

  @doc false
  def blob_path(hash, opts \\ []) do
    <<prefix::binary-size(2), rest::binary>> = hash
    Path.join([root(opts), "objects", "sha256", prefix, rest])
  end

  @doc false
  def staging_path(opts \\ []) do
    directory =
      Keyword.get_lazy(opts, :tmp_dir, fn ->
        tmp_root =
          Application.get_env(:ex_storage_service, :tmp_root, Path.join(root(opts), "tmp"))

        Path.join(tmp_root, "uploads")
      end)

    Path.join(
      directory,
      ExStorageService.Storage.StagingRecovery.staging_name(
        Keyword.put(opts, :tmp_dir, directory)
      )
    )
  end

  @doc false
  def protect(staged, kind, opts \\ []),
    do: ExStorageService.Storage.StagingRecovery.protect(staged, kind, opts)

  @doc false
  def discard_unprotected(staged, opts \\ []) do
    if ExStorageService.Storage.StagingRecovery.protected?(staged.path),
      do: :ok,
      else: discard(staged, opts)
  end

  defp publish(staged, destination, opts) do
    fs = fs(opts)

    with {:ok, io} <- tagged(:sync, fs.open(staged.path, [:read, :raw, :binary])),
         :ok <- sync_and_close(io, fs, opts),
         :ok <- phase(:rename, opts),
         :ok <- rename(fs, staged.path, destination),
         :ok <- observe_published_stage(staged.path, fs),
         :ok <-
           sync_directories(
             fs,
             [
               Path.dirname(destination),
               destination |> Path.dirname() |> Path.dirname(),
               Path.dirname(staged.path)
             ],
             opts
           ) do
      {:ok, ready(staged, destination)}
    end
  end

  defp observe_published_stage(path, fs) do
    ExStorageService.Telemetry.observe_stage(path, fs)
    :ok
  end

  defp promote_legacy(hash, opts) do
    with {:ok, %{size: size, source: {:file, path, 0, size}}} <- stat(hash, opts),
         :ok <- verify(hash, opts),
         {:ok, _ready} <-
           commit(%StagedBlob{path: path, hash: hash, etag: nil, size: size}, opts) do
      stat(hash, Keyword.delete(opts, :bucket))
    end
  end

  defp sync_and_close(io, fs, opts) do
    result =
      with :ok <- phase(:sync, opts),
           :ok <- tagged(:sync, fs.sync(io)) do
        :ok
      end

    close_result = tagged(:sync, fs.close(io))
    if result == :ok, do: close_result, else: result
  end

  defp rename(fs, source, destination) do
    case fs.rename(source, destination) do
      :ok -> :ok
      {:error, :exdev} -> {:error, {:rename, :cross_device}}
      {:error, reason} -> {:error, {:rename, reason}}
    end
  end

  defp sync_directories(fs, directories, opts) do
    directories
    |> Enum.uniq()
    |> Enum.reduce_while(:ok, fn directory, :ok ->
      case sync_directory(fs, directory, opts) do
        :ok -> {:cont, :ok}
        {:error, _reason} = error -> {:halt, error}
      end
    end)
  end

  defp sync_directory(fs, directory, opts) do
    with :ok <- phase(:directory_sync, opts) do
      case fs.open_directory(directory) do
        {:ok, io} ->
          result = tagged(:directory_sync, fs.sync(io))
          close_result = tagged(:directory_sync, fs.close(io))
          if result == :ok, do: close_result, else: result

        {:error, reason} when reason in [:enotsup, :eisdir] ->
          :ok

        {:error, reason} ->
          {:error, {:directory_sync, reason}}
      end
    end
  end

  defp sync_delete_directory(fs, directory, opts) do
    case sync_directory(fs, directory, opts) do
      {:error, {:directory_sync, :enoent}} -> :ok
      result -> result
    end
  end

  defp write_staged(_io, data, _fs, max_size, _)
       when is_binary(data) and byte_size(data) > max_size,
       do: {:error, {:stage, :entity_too_large}}

  defp write_staged(io, data, fs, _max_size, opts) when is_binary(data) do
    with :ok <- tagged(:stage, fs.write(io, data)) do
      ExStorageService.Telemetry.staged_bytes(byte_size(data))
      md5 = if Keyword.get(opts, :compute_etag, true), do: :crypto.hash(:md5, data)
      {:ok, digest_result(:crypto.hash(:sha256, data), md5, byte_size(data))}
    end
  end

  defp write_staged(io, enumerable, fs, max_size, opts) do
    progress = Keyword.get(opts, :on_stage_progress)
    sync_bytes = Keyword.get(opts, :stage_sync_bytes)

    try do
      enumerable
      |> Enum.reduce_while(
        initial_digests(Keyword.get(opts, :compute_etag, true)),
        fn chunk, {_, _, previous} = digests ->
          with {:ok, {_, _, written} = next} <-
                 write_reader_chunk(io, chunk, digests, max_size, fs),
               :ok <- sync_stage(io, fs, previous, written, sync_bytes, opts) do
            if progress, do: progress.(previous, written)
            {:cont, next}
          else
            {:error, :entity_too_large} ->
              {:halt, {:error, {:stage, :entity_too_large}}}

            {:error, _} = error ->
              {:halt, error}
          end
        end
      )
      |> case do
        {_, _, _} = digests ->
          {:ok, digest_result_from_contexts(digests)}

        {:error, _} = error ->
          error
      end
    rescue
      error in Source.RequestBodyError -> {:error, {:stage, error.reason}}
      error -> {:error, {:stage, Exception.message(error)}}
    catch
      {:error, reason} -> {:error, {:stage, reason}}
    end
  end

  defp sync_stage(io, fs, previous, written, interval, opts)
       when is_integer(interval) and interval > 0 and
              div(previous, interval) != div(written, interval) do
    with :ok <- phase(:sync, opts), do: tagged(:sync, fs.sync(io))
  end

  defp sync_stage(_, _, _, _, _, _), do: :ok

  defp read_staged(io, reader, state, digests, max_size, fs) do
    case invoke_reader(reader, state) do
      {:more, chunk, next_state} ->
        continue_reader(io, reader, chunk, next_state, digests, max_size, fs)

      {:ok, chunk, final_state} ->
        finish_reader(io, chunk, final_state, digests, max_size, fs)

      {:done, final_state} ->
        {:ok, digest_result_from_contexts(digests), final_state}

      {:error, reason, final_state} ->
        {:error, reason, final_state}

      {:error, reason} ->
        {:error, reason, state}

      other ->
        {:error, {:invalid_reader_result, other}, state}
    end
  end

  defp continue_reader(io, reader, chunk, state, digests, max_size, fs) do
    with {:ok, next_digests} <- write_reader_chunk(io, chunk, digests, max_size, fs) do
      read_staged(io, reader, state, next_digests, max_size, fs)
    else
      {:error, reason} -> {:error, reason, state}
    end
  end

  defp finish_reader(io, chunk, state, digests, max_size, fs) do
    with {:ok, final_digests} <- write_reader_chunk(io, chunk, digests, max_size, fs) do
      {:ok, digest_result_from_contexts(final_digests), state}
    else
      {:error, reason} -> {:error, reason, state}
    end
  end

  defp write_reader_chunk(io, chunk, {sha, md5, size}, max_size, fs)
       when is_binary(chunk) do
    next_size = size + byte_size(chunk)

    cond do
      next_size > max_size ->
        {:error, :entity_too_large}

      true ->
        case fs.write(io, chunk) do
          :ok ->
            ExStorageService.Telemetry.staged_bytes(byte_size(chunk))

            {:ok,
             {:crypto.hash_update(sha, chunk), md5 && :crypto.hash_update(md5, chunk), next_size}}

          {:error, reason} ->
            {:error, {:stage, reason}}
        end
    end
  end

  defp write_reader_chunk(_io, _chunk, _digests, _max_size, _fs),
    do: {:error, {:stage, :invalid_chunk}}

  defp invoke_reader(reader, state) do
    try do
      reader.(state)
    rescue
      error -> {:error, {:reader, Exception.message(error)}, state}
    catch
      kind, reason -> {:error, {:reader, {kind, reason}}, state}
    end
  end

  defp finish_reader_stage({:ok, {hash, etag, size}, state}, :ok, path, _fs) do
    {:ok, %StagedBlob{path: path, hash: hash, etag: etag, size: size}, state}
  end

  defp finish_reader_stage({:error, reason, state}, _close_result, path, fs) do
    _ = fs.rm(path)
    {:error, reason, state}
  end

  defp finish_reader_stage({:ok, _digest, state}, {:error, reason}, path, fs) do
    _ = fs.rm(path)
    {:error, reason, state}
  end

  defp initial_digests(compute_etag \\ true),
    do: {:crypto.hash_init(:sha256), if(compute_etag, do: :crypto.hash_init(:md5)), 0}

  defp digest_result_from_contexts({sha, md5, size}) do
    digest_result(:crypto.hash_final(sha), md5 && :crypto.hash_final(md5), size)
  end

  defp digest_result(sha, md5, size) do
    {
      Base.encode16(sha, case: :lower),
      md5 && Base.encode16(md5, case: :lower),
      size
    }
  end

  defp resolve(hash, opts) do
    with :ok <- validate_hash(hash) do
      case Keyword.get(opts, :pack_module, Pack) do
        nil ->
          resolve_file(hash, opts)

        pack_module ->
          case pack_module.locate(hash) do
            {:ok, {path, offset, size}} ->
              {:ok, {:packed, Source.file(path, offset, size)}}

            {:error, :not_found} ->
              resolve_file(hash, opts)

            {:error, reason} ->
              {:error, reason}
          end
      end
    end
  end

  defp resolve_file(hash, opts) do
    path = blob_path(hash, opts)

    case regular_file_source(path, opts) do
      {:ok, source} ->
        {:ok, {:loose, source}}

      {:error, :not_found} ->
        resolve_legacy(hash, opts)

      {:error, _} = error ->
        error
    end
  end

  defp resolve_legacy(hash, opts) do
    case Keyword.get(opts, :bucket) do
      bucket when is_binary(bucket) ->
        <<prefix::binary-size(2), rest::binary>> = hash

        data_root =
          Keyword.get(
            opts,
            :data_root,
            Application.get_env(
              :ex_storage_service,
              :data_root,
              "/tmp/ex_storage_service/data"
            )
          )

        path = Path.join([data_root, bucket, "objects", prefix, rest])

        case regular_file_source(path, opts) do
          {:ok, source} -> {:ok, {:legacy, source}}
          {:error, _} = error -> error
        end

      _ ->
        {:error, :not_found}
    end
  end

  defp regular_file_source(path, opts) do
    case fs(opts).stat(path) do
      {:ok, %File.Stat{type: :regular, size: size}} -> {:ok, Source.file(path, 0, size)}
      {:ok, %File.Stat{}} -> {:error, :not_found}
      {:error, :enoent} -> {:error, :not_found}
      {:error, reason} -> {:error, {:stat, reason}}
    end
  end

  defp apply_range(source, nil), do: {:ok, source}
  defp apply_range(source, :all), do: {:ok, source}

  defp apply_range({:file, path, base_offset, total}, {offset, length})
       when is_integer(offset) and offset >= 0 and is_integer(length) and length >= 0 and
              offset <= total and length <= total - offset do
    {:ok, Source.file(path, base_offset + offset, length)}
  end

  defp apply_range(_source, _range), do: {:error, :invalid_range}

  defp hash_source({:file, path, offset, length}, opts) do
    fs = fs(opts)

    with {:ok, io} <- tagged(:verify, fs.open(path, [:read, :raw, :binary])) do
      result = hash_chunks(io, offset, length, :crypto.hash_init(:sha256), fs)
      close_result = tagged(:verify, fs.close(io))
      if match?({:ok, _}, result), do: merge_close(result, close_result), else: result
    end
  end

  defp verify_source(source, expected_hash, opts) do
    with {:ok, actual_hash} <- hash_source(source, opts) do
      if actual_hash == expected_hash, do: :ok, else: {:error, :checksum_mismatch}
    end
  end

  defp hash_chunks(_io, _offset, 0, context, _fs) do
    {:ok, context |> :crypto.hash_final() |> Base.encode16(case: :lower)}
  end

  defp hash_chunks(io, offset, remaining, context, fs) do
    length = min(remaining, @chunk_size)

    case fs.pread(io, offset, length) do
      {:ok, data} when byte_size(data) == length ->
        hash_chunks(
          io,
          offset + length,
          remaining - length,
          :crypto.hash_update(context, data),
          fs
        )

      {:ok, _short} ->
        {:error, {:verify, :unexpected_eof}}

      :eof ->
        {:error, {:verify, :unexpected_eof}}

      {:error, reason} ->
        {:error, {:verify, reason}}
    end
  end

  defp merge_close({:ok, value}, :ok), do: {:ok, value}
  defp merge_close({:ok, _value}, {:error, _} = error), do: error

  defp ready(staged, destination) do
    %ReadyBlob{
      path: destination,
      hash: staged.hash,
      etag: staged.etag,
      size: staged.size,
      source: Source.file(destination, 0, staged.size)
    }
  end

  defp root(opts) do
    Keyword.get_lazy(opts, :root, fn ->
      Application.get_env(
        :ex_storage_service,
        :blob_root,
        Path.join(
          Application.get_env(
            :ex_storage_service,
            :data_root,
            "/tmp/ex_storage_service/data"
          ),
          "cas"
        )
      )
    end)
  end

  defp fs(opts), do: Keyword.get(opts, :fs_module, FileSystem)

  defp recoverable_file_stat(path, expected_size, fs) do
    case fs.lstat(path) do
      {:ok, %File.Stat{type: :regular, size: ^expected_size} = stat} -> {:ok, stat}
      {:ok, %File.Stat{type: :regular}} -> {:error, :size_mismatch}
      {:ok, %File.Stat{}} -> {:error, :not_regular_file}
      {:error, :enoent} -> {:error, :not_found}
      {:error, reason} -> {:error, {:recover, reason}}
    end
  end

  defp ensure_distinct_paths(source, destination) do
    if Path.expand(source) == Path.expand(destination),
      do: {:error, :already_ready},
      else: :ok
  end

  defp ensure_same_filesystem(
         %File.Stat{major_device: major, minor_device: minor},
         %File.Stat{major_device: major, minor_device: minor}
       )
       when is_integer(major) and is_integer(minor),
       do: :ok

  defp ensure_same_filesystem(%File.Stat{}, %File.Stat{}), do: {:error, :cross_device}

  defp ensure_same_file(
         %File.Stat{major_device: major, minor_device: minor, inode: inode},
         %File.Stat{major_device: major, minor_device: minor, inode: inode}
       ),
       do: :ok

  defp ensure_same_file(%File.Stat{}, %File.Stat{}), do: {:error, :stage_changed}

  @doc """
  Validates a bare hexadecimal SHA-256 digest without raising.
  """
  @spec validate_hash(term()) :: :ok | {:error, :invalid_hash}
  def validate_hash(hash) when is_binary(hash) and byte_size(hash) == 64 do
    case Base.decode16(hash, case: :mixed) do
      {:ok, decoded} when byte_size(decoded) == 32 -> :ok
      _ -> {:error, :invalid_hash}
    end
  end

  def validate_hash(_hash), do: {:error, :invalid_hash}

  defp validate_max_size(max_size) when is_integer(max_size) and max_size >= 0, do: :ok
  defp validate_max_size(_max_size), do: {:error, :invalid_max_size}

  defp validate_expected_size(size) when is_integer(size) and size >= 0, do: :ok
  defp validate_expected_size(_size), do: {:error, :invalid_size}

  defp configured_max_size do
    Application.get_env(:ex_storage_service, :max_object_size, @default_max_size)
  end

  defp validate_staged(%StagedBlob{path: path, hash: hash, size: size})
       when is_binary(path) and is_integer(size) and size >= 0,
       do: validate_hash(hash)

  defp validate_staged(%StagedBlob{}), do: {:error, :invalid_staged_blob}

  defp phase(name, opts) do
    faults = Keyword.get(opts, :faults, %{})
    hook = if is_map(faults), do: Map.get(faults, name), else: Keyword.get(faults, name)

    case hook do
      nil -> :ok
      :ok -> :ok
      function when is_function(function, 0) -> tagged(name, function.())
      {:error, reason} -> {:error, {name, reason}}
      reason -> {:error, {name, reason}}
    end
  end

  defp tagged(_phase, :ok), do: :ok
  defp tagged(_phase, {:ok, value}), do: {:ok, value}
  defp tagged(phase, {:error, reason}), do: {:error, {phase, reason}}
end
