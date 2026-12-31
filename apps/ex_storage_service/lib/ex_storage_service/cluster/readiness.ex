defmodule ExStorageService.Cluster.Readiness do
  @moduledoc """
  Quorum-backed Concord readiness checks.

  `Concord.status/1` includes a linearizable storage query. Local VSR status or
  configured membership alone does not prove that a majority is available.
  """

  @default_timeout 1_000
  @default_interval 100

  @spec check(keyword()) :: {:ok, map()} | {:error, term()}
  def check(opts \\ []) do
    # Keep the legacy error for quorum and startup callers.
    case probe(opts) do
      {:error, {:mirror_not_ready, _flags}} -> {:error, :mirror_not_ready}
      result -> result
    end
  end

  @doc "Use one routing decision for admission and its diagnostic flags."
  @spec probe(keyword()) :: {:ok, map()} | {:error, term()}
  def probe(opts \\ []) do
    timeout = Keyword.get(opts, :timeout, @default_timeout)

    case metadata_status(opts, timeout) do
      {:ok, %{state: _, leader: _} = status} ->
        case mirror_write_quorum(status) do
          {:ok, _} -> {:ok, status}
          {:error, :mirror_not_ready} -> {:error, {:mirror_not_ready, mirror_flags(status)}}
        end

      {:ok, %{cluster: %{status: :normal, primary_id: primary_id}} = status}
      when not is_nil(primary_id) ->
        {:ok, status}

      {:ok, status} ->
        {:error, {:not_ready, status}}

      {:error, reason} ->
        {:error, reason}

      _other ->
        {:error, :invalid_check_result}
    end
  end

  @doc "Only public routing flags, without identities, journal positions or backend details."
  @spec mirror_flags(map()) :: map()
  def mirror_flags(status) do
    status
    |> Map.take([:state, :armed, :peer_armed])
    |> Map.filter(fn
      {:state, state} -> state in [:mirrored, :recovering, :degraded]
      {key, value} -> key in [:armed, :peer_armed] and is_boolean(value)
    end)
  end

  @doc "Bounded labels for failed Mirror metadata admission."
  @spec rejection_reason(term()) :: atom()
  def rejection_reason(:timeout), do: :metadata_timeout
  def rejection_reason({:timeout, _}), do: :metadata_timeout
  def rejection_reason({:mirror_not_ready, %{armed: false}}), do: :mirror_unarmed
  def rejection_reason({:mirror_not_ready, %{state: :recovering}}), do: :mirror_recovering
  def rejection_reason({:mirror_not_ready, _}), do: :mirror_not_ready
  def rejection_reason(:mirror_not_ready), do: :mirror_not_ready
  def rejection_reason(_), do: :metadata_unavailable

  defp metadata_status(opts, timeout) do
    cond do
      backend = opts[:backend] ->
        backend.status(timeout: timeout)

      Application.get_env(:concord, :mirror) ->
        Concord.Engine.Mirror.routing_status(timeout: timeout)

      true ->
        Concord.status(timeout: timeout)
    end
  end

  @doc "Number of physical stores required for a write in the local mirror state."
  @spec mirror_write_quorum(map()) :: {:ok, 1 | 2} | {:error, :mirror_not_ready}
  def mirror_write_quorum(%{state: :mirrored, leader: leader} = status) when not is_nil(leader) do
    # Older status providers omit these flags. Honor any explicit fence.
    if Map.get(status, :armed, true) == true and Map.get(status, :peer_armed, true) == true,
      do: {:ok, 2},
      else: {:error, :mirror_not_ready}
  end

  def mirror_write_quorum(%{state: state, armed: true, leader: leader})
      when state in [:recovering, :degraded] and leader == node(),
      do: {:ok, 1}

  def mirror_write_quorum(_status), do: {:error, :mirror_not_ready}

  @spec ready?(keyword()) :: boolean()
  def ready?(opts \\ []), do: match?({:ok, _status}, check(opts))

  @spec await(keyword()) :: {:ok, map()} | {:error, :timeout}
  def await(opts \\ []) do
    timeout = Keyword.get(opts, :await_timeout, 5_000)
    deadline = System.monotonic_time(:millisecond) + timeout
    do_await(opts, deadline)
  end

  defp do_await(opts, deadline) do
    case check(opts) do
      {:ok, status} ->
        {:ok, status}

      {:error, _reason} ->
        if System.monotonic_time(:millisecond) < deadline do
          Process.sleep(Keyword.get(opts, :interval, @default_interval))
          do_await(opts, deadline)
        else
          {:error, :timeout}
        end
    end
  end
end
