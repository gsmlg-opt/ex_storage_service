defmodule ExStorageService.BlobStore.LocalCASTest do
  use ExUnit.Case, async: true

  alias ExStorageService.BlobStore.{LocalCAS, ReadyBlob, Source, StagedBlob}

  defmodule NoPack do
    def locate(_hash), do: {:error, :not_found}
  end

  defmodule BoundedReadFileSystem do
    @max_read 262_144

    defdelegate mkdir_p(path), to: LocalCAS.FileSystem
    defdelegate open(path, modes), to: LocalCAS.FileSystem
    defdelegate write(io, data), to: LocalCAS.FileSystem
    defdelegate sync(io), to: LocalCAS.FileSystem
    defdelegate close(io), to: LocalCAS.FileSystem
    defdelegate rename(source, destination), to: LocalCAS.FileSystem
    defdelegate rm(path), to: LocalCAS.FileSystem
    defdelegate stat(path), to: LocalCAS.FileSystem
    defdelegate open_directory(path), to: LocalCAS.FileSystem

    def pread(io, offset, length) when length <= @max_read,
      do: LocalCAS.FileSystem.pread(io, offset, length)

    def pread(_io, _offset, length), do: {:error, {:unbounded_read, length}}
  end

  defmodule CrossDeviceFileSystem do
    defdelegate mkdir_p(path), to: LocalCAS.FileSystem
    defdelegate open(path, modes), to: LocalCAS.FileSystem
    defdelegate write(io, data), to: LocalCAS.FileSystem
    defdelegate sync(io), to: LocalCAS.FileSystem
    defdelegate close(io), to: LocalCAS.FileSystem
    defdelegate rm(path), to: LocalCAS.FileSystem
    defdelegate stat(path), to: LocalCAS.FileSystem
    defdelegate pread(io, offset, length), to: LocalCAS.FileSystem
    defdelegate open_directory(path), to: LocalCAS.FileSystem

    def rename(_source, _destination), do: {:error, :exdev}
  end

  defmodule DiskFullFileSystem do
    defdelegate mkdir_p(path), to: LocalCAS.FileSystem
    defdelegate open(path, modes), to: LocalCAS.FileSystem
    defdelegate sync(io), to: LocalCAS.FileSystem
    defdelegate close(io), to: LocalCAS.FileSystem
    defdelegate rename(source, destination), to: LocalCAS.FileSystem
    defdelegate rm(path), to: LocalCAS.FileSystem
    defdelegate stat(path), to: LocalCAS.FileSystem
    defdelegate pread(io, offset, length), to: LocalCAS.FileSystem
    defdelegate open_directory(path), to: LocalCAS.FileSystem

    def write(_io, _data), do: {:error, :enospc}
  end

  defmodule UnsupportedDirectorySyncFileSystem do
    defdelegate mkdir_p(path), to: LocalCAS.FileSystem
    defdelegate open(path, modes), to: LocalCAS.FileSystem
    defdelegate write(io, data), to: LocalCAS.FileSystem
    defdelegate sync(io), to: LocalCAS.FileSystem
    defdelegate close(io), to: LocalCAS.FileSystem
    defdelegate rename(source, destination), to: LocalCAS.FileSystem
    defdelegate rm(path), to: LocalCAS.FileSystem
    defdelegate stat(path), to: LocalCAS.FileSystem
    defdelegate pread(io, offset, length), to: LocalCAS.FileSystem

    def open_directory(_path), do: {:error, :enotsup}
  end

  defmodule RecordingFileSystem do
    defdelegate mkdir_p(path), to: LocalCAS.FileSystem
    defdelegate open(path, modes), to: LocalCAS.FileSystem
    defdelegate write(io, data), to: LocalCAS.FileSystem
    defdelegate stat(path), to: LocalCAS.FileSystem
    defdelegate pread(io, offset, length), to: LocalCAS.FileSystem

    def rm(path) do
      send(self(), :fs_rm)
      LocalCAS.FileSystem.rm(path)
    end

    def sync(io) do
      send(self(), :fs_sync)
      LocalCAS.FileSystem.sync(io)
    end

    def close(io) do
      send(self(), :fs_close)
      LocalCAS.FileSystem.close(io)
    end

    def rename(source, destination) do
      send(self(), :fs_rename)
      LocalCAS.FileSystem.rename(source, destination)
    end

    def open_directory(path) do
      send(self(), {:fs_open_directory, path})
      LocalCAS.FileSystem.open_directory(path)
    end
  end

  defmodule DifferentDeviceFileSystem do
    defdelegate mkdir_p(path), to: LocalCAS.FileSystem
    defdelegate open(path, modes), to: LocalCAS.FileSystem
    defdelegate write(io, data), to: LocalCAS.FileSystem
    defdelegate sync(io), to: LocalCAS.FileSystem
    defdelegate close(io), to: LocalCAS.FileSystem
    defdelegate rename(source, destination), to: LocalCAS.FileSystem
    defdelegate rm(path), to: LocalCAS.FileSystem
    defdelegate lstat(path), to: LocalCAS.FileSystem
    defdelegate pread(io, offset, length), to: LocalCAS.FileSystem
    defdelegate open_directory(path), to: LocalCAS.FileSystem

    def stat(path) do
      with {:ok, stat} <- LocalCAS.FileSystem.stat(path) do
        if String.contains?(path, Path.join(["objects", "sha256"])) do
          {:ok, %{stat | major_device: stat.major_device + 1}}
        else
          {:ok, stat}
        end
      end
    end
  end

  @tag :tmp_dir
  test "multipart staging can omit a whole-object ETag while retaining SHA-256 and the size bound",
       %{tmp_dir: tmp_dir} do
    opts = blob_opts(tmp_dir, compute_etag: false, max_size: 8)
    expected = sha256("onetwoth")

    for body <- ["onetwoth", ["one", "two", "th"]] do
      assert {:ok, %StagedBlob{hash: ^expected, size: 8, etag: nil} = staged} =
               LocalCAS.stage(body, opts)

      assert {:ok, %{hash: ^expected}} = LocalCAS.commit(staged, opts)
      assert :ok = LocalCAS.verify(expected, opts)
    end

    assert {:error, {:stage, :entity_too_large}} = LocalCAS.stage(["one", "two", "three"], opts)
  end

  @tag :tmp_dir
  test "bounded staging syncs on byte crossings before progress and still syncs at commit",
       %{tmp_dir: tmp_dir} do
    opts =
      blob_opts(tmp_dir,
        fs_module: RecordingFileSystem,
        stage_sync_bytes: 4,
        on_stage_progress: fn _, written -> send(self(), {:progress, written}) end
      )

    assert {:ok, staged} = LocalCAS.stage(["abc", "de", "fg", "h", "i"], opts)

    assert drain_messages() == [
             {:progress, 3},
             :fs_sync,
             {:progress, 5},
             {:progress, 7},
             :fs_sync,
             {:progress, 8},
             {:progress, 9},
             :fs_close
           ]

    assert {:ok, ready} = LocalCAS.commit(staged, opts)
    assert ready.hash == sha256("abcdefghi")
    assert [:fs_sync, :fs_close, :fs_rename | _] = drain_messages()
  end

  @tag :tmp_dir
  test "a staging sync failure stops progress and removes the temporary file", %{tmp_dir: tmp_dir} do
    opts =
      blob_opts(tmp_dir,
        stage_sync_bytes: 4,
        faults: %{sync: :enospc},
        on_stage_progress: fn _, written -> send(self(), {:progress, written}) end
      )

    chunks = Stream.each(["abc", "de", "fg"], &send(self(), {:read, &1}))
    body = Source.request_body(Source.stream(chunks, 7))
    assert {:error, {:sync, :enospc}} = LocalCAS.stage(body, opts)
    assert drain_messages() == [{:read, "abc"}, {:progress, 3}, {:read, "de"}]
    assert File.ls!(opts[:tmp_dir]) == []
    refute File.exists?(LocalCAS.blob_path(sha256("abcdefg"), opts))
  end

  @tag :tmp_dir
  test "stage, commit, stat, open, discard, and delete preserve source shapes", %{
    tmp_dir: tmp_dir
  } do
    opts = blob_opts(tmp_dir)
    data = "local-cas-lifecycle"
    hash = sha256(data)
    etag = md5(data)

    assert {:ok, %StagedBlob{path: staged_path, hash: ^hash, etag: ^etag, size: 19} = staged} =
             LocalCAS.stage(["local-", "cas-", "lifecycle"], opts)

    assert File.read!(staged_path) == data
    assert Path.dirname(staged_path) == Keyword.fetch!(opts, :tmp_dir)

    assert {:ok,
            %ReadyBlob{
              path: ready_path,
              hash: ^hash,
              etag: ^etag,
              size: 19,
              source: {:file, ready_path, 0, 19}
            }} = LocalCAS.commit(staged, opts)

    refute File.exists?(staged_path)
    assert File.read!(ready_path) == data
    assert Path.relative_to(ready_path, Keyword.fetch!(opts, :root)) != ready_path

    assert {:ok, %{hash: ^hash, size: 19, storage: :loose, source: {:file, ^ready_path, 0, 19}}} =
             LocalCAS.stat(hash, opts)

    assert {:ok, {:file, ^ready_path, 0, 19}} = LocalCAS.open(hash, nil, opts)
    assert {:ok, {:file, ^ready_path, 6, 3}} = LocalCAS.open(hash, {6, 3}, opts)
    assert {:error, :invalid_range} = LocalCAS.open(hash, {18, 2}, opts)

    assert {:ok, disposable} = LocalCAS.stage("discard-me", opts)
    assert :ok = LocalCAS.discard(disposable, opts)
    refute File.exists?(disposable.path)
    assert :ok = LocalCAS.discard(disposable, opts)

    assert :ok = LocalCAS.delete(hash, opts)
    assert {:error, :not_found} = LocalCAS.stat(hash, opts)
    assert :ok = LocalCAS.delete(hash, opts)
  end

  @tag :tmp_dir
  test "commit crosses stage, sync, rename, and directory sync in order", %{tmp_dir: tmp_dir} do
    parent = self()

    faults =
      for phase <- [:stage, :sync, :rename, :directory_sync], into: %{} do
        {phase,
         fn ->
           send(parent, {:boundary, phase})
           :ok
         end}
      end

    opts = blob_opts(tmp_dir, faults: faults)

    assert {:ok, staged} = LocalCAS.stage("ordered", opts)
    assert {:ok, %ReadyBlob{}} = LocalCAS.commit(staged, opts)

    assert_received {:boundary, :stage}
    assert_received {:boundary, :sync}
    assert_received {:boundary, :rename}
    assert_received {:boundary, :directory_sync}
    assert_received {:boundary, :directory_sync}
    assert_received {:boundary, :directory_sync}
    refute_received {:boundary, :directory_sync}
  end

  @tag :tmp_dir
  test "commit performs file sync and close before rename, then syncs affected directories", %{
    tmp_dir: tmp_dir
  } do
    opts = blob_opts(tmp_dir, fs_module: RecordingFileSystem)
    assert {:ok, staged} = LocalCAS.stage("record-order", opts)
    assert [:fs_close] = drain_messages()

    destination = LocalCAS.blob_path(staged.hash, opts)
    destination_dir = Path.dirname(destination)
    destination_parent = Path.dirname(destination_dir)
    staging_dir = Path.dirname(staged.path)

    assert {:ok, %ReadyBlob{}} = LocalCAS.commit(staged, opts)

    assert [
             :fs_sync,
             :fs_close,
             :fs_rename,
             {:fs_open_directory, ^destination_dir},
             :fs_sync,
             :fs_close,
             {:fs_open_directory, ^destination_parent},
             :fs_sync,
             :fs_close,
             {:fs_open_directory, ^staging_dir},
             :fs_sync,
             :fs_close
           ] = drain_messages()
  end

  @tag :tmp_dir
  test "stage failure publishes no temporary or ready file", %{tmp_dir: tmp_dir} do
    opts = blob_opts(tmp_dir, faults: %{stage: {:error, :injected}})

    assert {:error, {:stage, :injected}} = LocalCAS.stage("never-written", opts)
    assert Path.wildcard(Path.join([Keyword.fetch!(opts, :root), "**", "*"])) == []
  end

  @tag :tmp_dir
  test "disk-full staging removes the partial file and publishes no ready blob", %{
    tmp_dir: tmp_dir
  } do
    opts = blob_opts(tmp_dir, fs_module: DiskFullFileSystem)
    hash = sha256("does-not-fit")

    assert {:error, {:stage, :enospc}} = LocalCAS.stage(["does-", "not-fit"], opts)
    assert Path.wildcard(Path.join([Keyword.fetch!(opts, :tmp_dir), "upload-*"])) == []
    refute File.exists?(LocalCAS.blob_path(hash, opts))
  end

  @tag :tmp_dir
  test "enumeration failure removes the partially written staging file", %{tmp_dir: tmp_dir} do
    opts = blob_opts(tmp_dir)

    stream =
      Stream.concat([
        ["partial"],
        Stream.map([:fail], fn _ -> raise "injected enumeration failure" end)
      ])

    assert {:error, {:stage, "injected enumeration failure"}} = LocalCAS.stage(stream, opts)
    assert Path.wildcard(Path.join([Keyword.fetch!(opts, :tmp_dir), "upload-*"])) == []
    assert Path.wildcard(Path.join([Keyword.fetch!(opts, :root), "objects", "**", "*"])) == []
  end

  @tag :tmp_dir
  test "state-threaded reader returns its final state and stages incrementally", %{
    tmp_dir: tmp_dir
  } do
    opts = blob_opts(tmp_dir)
    chunks = ["state-", "threaded-", "reader"]

    reader = fn
      {[final], reads} -> {:ok, final, {[], reads + 1}}
      {[chunk | rest], reads} -> {:more, chunk, {rest, reads + 1}}
    end

    assert {:ok, %StagedBlob{hash: hash, etag: etag, size: 21, path: path}, {[], 3}} =
             LocalCAS.stage_from_reader(reader, {chunks, 0}, opts)

    assert hash == sha256("state-threaded-reader")
    assert etag == md5("state-threaded-reader")
    assert File.read!(path) == "state-threaded-reader"
  end

  @tag :tmp_dir
  test "state-threaded reader bounds size and removes the partial file", %{tmp_dir: tmp_dir} do
    opts = blob_opts(tmp_dir, max_size: 5)

    reader = fn
      {0, state} -> {:more, "1234", {1, state + 1}}
      {1, state} -> {:ok, "56", {2, state + 1}}
    end

    assert {:error, :entity_too_large, {2, 2}} =
             LocalCAS.stage_from_reader(reader, {0, 0}, opts)

    assert Path.wildcard(Path.join([Keyword.fetch!(opts, :tmp_dir), "upload-*"])) == []
  end

  @tag :tmp_dir
  test "state-threaded reader preserves error state and removes the partial file", %{
    tmp_dir: tmp_dir
  } do
    opts = blob_opts(tmp_dir)

    reader = fn
      :initial -> {:more, "partial", :after_chunk}
      :after_chunk -> {:error, :disconnected, :after_error}
    end

    assert {:error, :disconnected, :after_error} =
             LocalCAS.stage_from_reader(reader, :initial, opts)

    assert Path.wildcard(Path.join([Keyword.fetch!(opts, :tmp_dir), "upload-*"])) == []
    assert Path.wildcard(Path.join([Keyword.fetch!(opts, :root), "objects", "**", "*"])) == []
  end

  @tag :tmp_dir
  test "completed caller stage is verified and committed without a second copy", %{
    tmp_dir: tmp_dir
  } do
    opts = blob_opts(tmp_dir)
    data = "completed-caller-stage"
    hash = sha256(data)
    path = Path.join(tmp_dir, "caller-owned-stage")
    File.write!(path, data)
    inode = File.stat!(path).inode

    assert {:ok, %StagedBlob{path: ^path, hash: ^hash, etag: nil, size: 22} = staged} =
             LocalCAS.recover_stage(path, hash, 22, opts)

    assert {:ok, %ReadyBlob{path: ready_path, hash: ^hash, size: 22}} =
             LocalCAS.commit(staged, opts)

    refute File.exists?(path)
    assert File.stat!(ready_path).inode == inode
    assert File.read!(ready_path) == data
  end

  @tag :tmp_dir
  test "stage recovery fails closed for unsafe files and expected metadata mismatches", %{
    tmp_dir: tmp_dir
  } do
    opts = blob_opts(tmp_dir)
    data = "recover-me"
    hash = sha256(data)
    path = Path.join(tmp_dir, "completed-stage")
    File.write!(path, data)

    assert {:error, {:recover, :injected}} =
             LocalCAS.recover_stage(
               path,
               hash,
               10,
               Keyword.put(opts, :faults, %{recover: {:error, :injected}})
             )

    assert {:error, :size_mismatch} = LocalCAS.recover_stage(path, hash, 9, opts)
    assert {:error, :checksum_mismatch} = LocalCAS.recover_stage(path, sha256("other"), 10, opts)

    directory = Path.join(tmp_dir, "stage-directory")
    File.mkdir_p!(directory)
    assert {:error, :not_regular_file} = LocalCAS.recover_stage(directory, hash, 10, opts)

    symlink = Path.join(tmp_dir, "stage-symlink")
    File.ln_s!(path, symlink)
    assert {:error, :not_regular_file} = LocalCAS.recover_stage(symlink, hash, 10, opts)

    assert {:error, :cross_device} =
             LocalCAS.recover_stage(
               path,
               hash,
               10,
               Keyword.put(opts, :fs_module, DifferentDeviceFileSystem)
             )
  end

  test "hash validation is public and nonraising" do
    assert :ok = LocalCAS.validate_hash(String.duplicate("aF", 32))
    assert {:error, :invalid_hash} = LocalCAS.validate_hash("short")
    assert {:error, :invalid_hash} = LocalCAS.validate_hash(nil)
  end

  @tag :tmp_dir
  test "sync and rename failures leave a discardable staged blob and no ready blob", %{
    tmp_dir: tmp_dir
  } do
    base_opts = blob_opts(tmp_dir)

    for phase <- [:sync, :rename] do
      data = "fail-#{phase}"
      assert {:ok, staged} = LocalCAS.stage(data, base_opts)
      failing_opts = Keyword.put(base_opts, :faults, %{phase => {:error, :injected}})

      assert {:error, {^phase, :injected}} = LocalCAS.commit(staged, failing_opts)
      assert File.exists?(staged.path)
      refute File.exists?(LocalCAS.blob_path(staged.hash, base_opts))
      assert :ok = LocalCAS.discard(staged, base_opts)
    end
  end

  @tag :tmp_dir
  test "cross-device rename is rejected without copying or publishing", %{tmp_dir: tmp_dir} do
    base_opts = blob_opts(tmp_dir)
    assert {:ok, staged} = LocalCAS.stage("same-filesystem-required", base_opts)

    assert {:error, {:rename, :cross_device}} =
             LocalCAS.commit(staged, Keyword.put(base_opts, :fs_module, CrossDeviceFileSystem))

    assert File.exists?(staged.path)
    refute File.exists?(LocalCAS.blob_path(staged.hash, base_opts))
  end

  @tag :tmp_dir
  test "unsupported directory fsync retains the atomically published blob", %{tmp_dir: tmp_dir} do
    opts = blob_opts(tmp_dir, fs_module: UnsupportedDirectorySyncFileSystem)
    assert {:ok, staged} = LocalCAS.stage("directory-sync-unsupported", opts)

    assert {:ok, %ReadyBlob{path: path}} = LocalCAS.commit(staged, opts)
    assert File.read!(path) == "directory-sync-unsupported"
  end

  @tag :tmp_dir
  test "invalid staged blob returns a structured error before path construction", %{
    tmp_dir: tmp_dir
  } do
    staged = %StagedBlob{path: "unused", hash: "short", etag: nil, size: 0}
    assert {:error, :invalid_hash} = LocalCAS.commit(staged, blob_opts(tmp_dir))
  end

  @tag :tmp_dir
  test "directory sync failure reports an ambiguous publish that is idempotently recoverable", %{
    tmp_dir: tmp_dir
  } do
    opts = blob_opts(tmp_dir)
    assert {:ok, staged} = LocalCAS.stage("directory-sync", opts)

    assert {:error, {:directory_sync, :injected}} =
             LocalCAS.commit(
               staged,
               Keyword.put(opts, :faults, %{directory_sync: {:error, :injected}})
             )

    ready_path = LocalCAS.blob_path(staged.hash, opts)
    assert File.exists?(ready_path)
    refute File.exists?(staged.path)

    assert {:ok, %ReadyBlob{path: ^ready_path, hash: hash}} = LocalCAS.commit(staged, opts)
    assert hash == staged.hash
  end

  @tag :tmp_dir
  test "delete unlinks before syncing the affected directory and is retryable after sync failure",
       %{
         tmp_dir: tmp_dir
       } do
    opts = blob_opts(tmp_dir, fs_module: RecordingFileSystem)
    assert {:ok, staged} = LocalCAS.stage("durable-delete", opts)
    assert {:ok, ready} = LocalCAS.commit(staged, opts)
    _ = drain_messages()

    assert {:error, {:delete, :injected}} =
             LocalCAS.delete(
               ready.hash,
               Keyword.put(opts, :faults, %{delete: {:error, :injected}})
             )

    assert File.exists?(ready.path)
    assert [] = drain_messages()

    assert {:error, {:directory_sync, :injected}} =
             LocalCAS.delete(
               ready.hash,
               Keyword.put(opts, :faults, %{directory_sync: {:error, :injected}})
             )

    refute File.exists?(ready.path)
    assert [:fs_rm] = drain_messages()

    assert :ok = LocalCAS.delete(ready.hash, opts)

    assert [
             :fs_rm,
             {:fs_open_directory, directory},
             :fs_sync,
             :fs_close
           ] = drain_messages()

    assert directory == Path.dirname(ready.path)
  end

  @tag :tmp_dir
  test "verify hashes a large blob through bounded reads and detects corruption", %{
    tmp_dir: tmp_dir
  } do
    opts = blob_opts(tmp_dir, fs_module: BoundedReadFileSystem)
    chunk = :binary.copy(<<17>>, 262_144)
    stream = Stream.map(1..3, fn _ -> chunk end)

    assert {:ok, staged} = LocalCAS.stage(stream, opts)
    assert staged.size == 3 * 262_144
    assert {:ok, ready} = LocalCAS.commit(staged, opts)
    assert :ok = LocalCAS.verify(ready.hash, opts)

    {:ok, io} = :file.open(ready.path, [:read, :write, :raw, :binary])
    :ok = :file.pwrite(io, 262_144 + 7, <<99>>)
    :ok = :file.close(io)

    assert {:error, :checksum_mismatch} = LocalCAS.verify(ready.hash, opts)
    assert {:error, :not_found} = LocalCAS.verify(sha256("missing"), opts)
  end

  defp blob_opts(tmp_dir, extra \\ []) do
    root = Path.join(tmp_dir, "cas")

    [
      root: root,
      tmp_dir: Path.join([root, "tmp", "uploads"]),
      pack_module: NoPack
    ]
    |> Keyword.merge(extra)
  end

  defp sha256(data),
    do: :sha256 |> :crypto.hash(data) |> Base.encode16(case: :lower)

  defp md5(data),
    do: :md5 |> :crypto.hash(data) |> Base.encode16(case: :lower)

  defp drain_messages(messages \\ []) do
    receive do
      message -> drain_messages([message | messages])
    after
      0 -> Enum.reverse(messages)
    end
  end
end
