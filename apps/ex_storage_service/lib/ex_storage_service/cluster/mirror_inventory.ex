defmodule ExStorageService.Cluster.MirrorInventory do
  @moduledoc false

  alias ExStorageService.BlobStore.LocalCAS

  # Bound both the number of reads and the verified bytes (2 MiB per batch).
  # Large blobs retain the original per-object path and streaming deadlines.
  @max_items 32
  @max_size 64 * 1024

  def max_items, do: @max_items
  def max_size, do: @max_size

  def groups(descriptors, :individual), do: Enum.chunk_every(descriptors, 1)

  def groups(descriptors, :batch) do
    descriptors
    |> Enum.chunk_by(&(&1.size <= @max_size))
    |> Enum.flat_map(fn [first | _] = run ->
      Enum.chunk_every(run, if(first.size <= @max_size, do: @max_items, else: 1))
    end)
  end

  def verify(descriptors, store, opts) do
    Enum.reduce_while(descriptors, :ok, fn %{hash: hash, size: size}, :ok ->
      case verify_entry(store, hash, size, opts) do
        :ok ->
          {:cont, :ok}

        {:error, reason} when reason in [:not_found, :size_mismatch, :checksum_mismatch] ->
          {:halt, {:error, :inventory_mismatch}}

        _ ->
          {:halt, {:error, :inventory_unavailable}}
      end
    end)
  end

  # Mirror has a direct loose CAS. A packed lookup here would read metadata
  # for every hash while the returning peer is still catching up.
  defp verify_entry(LocalCAS, hash, size, opts),
    do: LocalCAS.verify_sized(hash, size, Keyword.put(opts, :pack_module, nil))

  defp verify_entry(store, hash, size, opts) do
    case store.stat(hash, opts) do
      {:ok, %{size: ^size}} -> store.verify(hash, opts)
      {:ok, %{size: _}} -> {:error, :size_mismatch}
      {:error, _} = error -> error
      _ -> {:error, :inventory_unavailable}
    end
  end
end
