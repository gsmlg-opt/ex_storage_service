defmodule ExStorageServiceCluster.Inventory do
  @moduledoc false

  alias ExStorageService.Cluster.MirrorInventory

  # Fixed-width identities. No term decoding or unbounded JSON structures.
  @record_bytes 36
  @max_bytes @record_bytes * MirrorInventory.max_items()
  @max_size MirrorInventory.max_size()

  def max_bytes, do: @max_bytes

  def digest(body), do: :crypto.hash(:sha256, body) |> Base.encode16(case: :lower)

  def encode(entries)
      when is_list(entries) and entries != [] and length(entries) * @record_bytes <= @max_bytes do
    Enum.reduce_while(entries, {:ok, <<>>}, &append/2)
  end

  def encode(_), do: {:error, :invalid_inventory}

  defp append(%{hash: hash, size: size}, {:ok, body})
       when is_binary(hash) and byte_size(hash) == 64 and size in 0..@max_size do
    case Base.decode16(hash, case: :lower) do
      {:ok, digest} -> {:cont, {:ok, <<body::binary, digest::binary, size::32>>}}
      :error -> {:halt, {:error, :invalid_inventory}}
    end
  end

  defp append(_, _), do: {:halt, {:error, :invalid_inventory}}

  def decode(body)
      when byte_size(body) in 1..@max_bytes and rem(byte_size(body), @record_bytes) == 0 do
    records =
      for <<hash::binary-32, size::32 <- body>>,
        do: %{hash: Base.encode16(hash, case: :lower), size: size}

    if Enum.all?(records, &(&1.size <= @max_size)),
      do: {:ok, records},
      else: {:error, :invalid_inventory}
  end

  def decode(_), do: {:error, :invalid_inventory}
end
