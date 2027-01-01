defmodule ExStorageService.Metadata.Backend.Concord do
  @moduledoc """
  Concord implementation of the object metadata backend.

  Prefix reads and transaction outcome resolution use Concord's native APIs.
  Transactions remain native Concord compare/success/failure transactions and
  are never emulated with sequential writes. Concord 3 availability errors are
  translated to the stable retry vocabulary used by the metadata domain.
  """

  @behaviour ExStorageService.Metadata.Backend

  alias Concord.KV.{Record, Selector}

  @impl true
  def get(key, opts \\ []) do
    Concord.KV.get(key, Keyword.put(opts, :metadata, true))
    |> case do
      {:ok, %Record{value: value, mod_revision: revision}} ->
        {:ok, %{value: value, mod_revision: revision}}

      {:error, :not_found} ->
        {:ok, nil}

      {:ok, nil} ->
        {:ok, nil}

      {:error, reason} ->
        {:error, reason}
    end
    |> normalize_availability_error()
  end

  @impl true
  def put(key, value, opts \\ []) do
    key
    |> Concord.put(value, opts)
    |> normalize_availability_error()
  end

  @impl true
  def delete(key, opts \\ []) do
    key
    |> Concord.delete(opts)
    |> normalize_availability_error()
  end

  @impl true
  def get_all(opts \\ []) do
    Concord.get_all(opts)
    |> normalize_availability_error()
  end

  @impl true
  def prefix_scan(prefix, opts \\ []) when is_binary(prefix) do
    with {:ok, entries} <- Concord.prefix_scan(prefix, opts) do
      {:ok, Enum.sort_by(entries, &elem(&1, 0))}
    end
    |> normalize_availability_error()
  end

  @impl true
  def scan(prefix, opts \\ []) when is_binary(prefix), do: prefix_scan(prefix, opts)

  @impl true
  def list_page(prefix, cursor, limit, opts \\ [])
      when is_binary(prefix) and (is_binary(cursor) or is_nil(cursor)) and is_integer(limit) and
             limit > 0 do
    opts |> list_options(limit) |> page_selector(prefix, cursor) |> read_page()
  end

  @impl true
  def list_prefix_span(first, last, limit, opts \\ [])
      when is_binary(first) and is_binary(last) and first <= last and is_integer(limit) and
             limit > 0 do
    opts
    |> list_options(limit)
    |> Keyword.put(:range, {first, Selector.prefix_end(last)})
    |> read_page()
  end

  defp list_options(opts, limit) do
    opts
    |> Keyword.take([:consistency, :timeout, :engine, :revision])
    |> Keyword.put(:limit, limit)
  end

  defp read_page(list_opts) do
    with {:ok, records, page} <- Concord.KV.list(list_opts) do
      entries =
        Enum.map(records, fn record ->
          %{
            key: Map.fetch!(record, :key),
            value: record.value,
            mod_revision: record.mod_revision
          }
        end)

      next_cursor = if page.has_more, do: page.last_key, else: nil
      {:ok, %{entries: entries, next_cursor: next_cursor}}
    end
    |> normalize_availability_error()
  end

  @impl true
  def transaction(spec, opts \\ []) do
    Concord.Txn.commit(spec, opts)
    |> normalize_availability_error()
  end

  @impl true
  def resolve_transaction(idempotency_key, opts \\ []) do
    Concord.Txn.resolve(idempotency_key, opts)
    |> normalize_availability_error()
  end

  @impl true
  def resolve_operation(operation_key, opts \\ []) do
    get(operation_key, opts)
  end

  defp page_selector(opts, prefix, nil), do: Keyword.put(opts, :prefix, prefix)

  defp page_selector(opts, prefix, cursor) do
    Keyword.put(opts, :range, {cursor <> <<0>>, Selector.prefix_end(prefix)})
  end

  defp normalize_availability_error({:error, :quorum_unavailable}), do: {:error, :timeout}
  defp normalize_availability_error({:error, :not_ready}), do: {:error, :cluster_not_ready}
  defp normalize_availability_error({:error, :view_change}), do: {:error, :cluster_not_ready}

  defp normalize_availability_error(
         {:error, {:mirror_artifacts_unavailable, :blob_write_quorum_unavailable}}
       ),
       do: {:error, :blob_write_quorum_unavailable}

  defp normalize_availability_error(result), do: result
end
