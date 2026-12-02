defmodule ExStorageService.Operations.MirrorStatus do
  @moduledoc """
  Read-only observations of the configured two-node Concord mirror.

  Each index is sampled on the member that owns it. Their absolute difference
  compares two observations taken at different times and does not measure
  replication progress or guarantee that the nodes currently have identical logs.
  """

  alias Concord.Engine.Mirror
  alias ExStorageService.Context

  @status_timeout 2_500
  @peer_timeout 3_000
  @status_fields [:node, :peer, :state, :leader, :index, :armed, :peer_armed]

  @doc "Whether the admin portal should expose mirror status for the default instance."
  @spec enabled?() :: boolean()
  def enabled? do
    Application.get_env(:ex_storage_service, :instance_config, [])[:mode] == :mirror
  end

  @spec snapshot(Context.t(), keyword()) :: {:ok, map()} | {:error, :not_mirror | :unavailable}
  def snapshot(context, opts \\ [])

  def snapshot(%Context{config: %{mode: :mirror} = config}, opts) do
    local = config.erlang_node
    members = Enum.map(config.cluster_members, &Map.take(&1, [:id, :endpoint]))
    group = {config.cluster_name, Enum.map(members, &{&1.id, &1.endpoint})}
    read_local = Keyword.get(opts, :read_local, &local_sample/1)
    read_peer = Keyword.get(opts, :read_peer, &remote_sample/2)

    with [%{endpoint: peer}] <- Enum.reject(members, &(&1.endpoint == local)),
         {:ok, local_status} <- local_observation(read_local, group, local, peer) do
      observed_at = DateTime.utc_now()
      peer_observation = peer_observation(read_peer, group, local, peer)
      peer_status = peer_observation.status

      {:ok,
       %{
         mode: :mirror,
         cluster_name: config.cluster_name,
         members: members,
         local: confirm_peer_armed(local_status, peer_status),
         peer: %{peer_observation | status: confirm_peer_armed(peer_status, local_status)},
         index_gap: if(peer_status, do: abs(local_status.index - peer_status.index)),
         observed_at: observed_at
       }}
    else
      _ -> {:error, :unavailable}
    end
  end

  def snapshot(%Context{}, _opts), do: {:error, :not_mirror}

  # Runs on the node being observed. The group check includes the cluster
  # name and the order, IDs and endpoints of both members.
  @doc false
  def local_sample({name, [_, _]} = group) when is_binary(name) do
    case Application.get_env(:concord, :mirror, [])[:group] do
      ^group ->
        case Mirror.routing_status(timeout: @status_timeout) do
          {:ok, status} when is_map(status) ->
            {:ok, Map.take(status, @status_fields)}

          _ ->
            {:error, :status_unavailable}
        end

      _ ->
        {:error, :unexpected_group}
    end
  end

  def local_sample(_group), do: {:error, :unexpected_group}

  defp remote_sample(peer, group) do
    :erpc.call(peer, __MODULE__, :local_sample, [group], @peer_timeout)
  end

  defp local_observation(read_local, group, local, peer) do
    case read_local.(group) do
      {:ok, status} -> validate(status, local, peer)
      _ -> {:error, :unavailable}
    end
  catch
    _, _ -> {:error, :unavailable}
  end

  defp peer_observation(read_peer, group, local, peer) do
    case read_peer.(peer, group) do
      {:ok, status} ->
        case validate(status, peer, local) do
          {:ok, observation} -> %{reachability: :reachable, status: observation}
          {:error, :unavailable} -> %{reachability: :unknown, status: nil}
        end

      {:error, :status_unavailable} ->
        %{reachability: :reachable, status: nil}

      _ ->
        %{reachability: :unknown, status: nil}
    end
  catch
    :error, {:erpc, :noconnection} -> %{reachability: :unreachable, status: nil}
    _, _ -> %{reachability: :unknown, status: nil}
  end

  defp validate(
         %{
           node: node,
           peer: peer,
           state: state,
           leader: leader,
           index: index,
           armed: armed,
           peer_armed: peer_armed
         } = status,
         node,
         peer
       )
       when state in [:mirrored, :degraded, :recovering] and
              (is_nil(leader) or leader == node or leader == peer) and is_integer(index) and
              index >= 0 and is_boolean(armed) and is_boolean(peer_armed) do
    {:ok, Map.take(status, @status_fields)}
  end

  defp validate(_status, _node, _peer), do: {:error, :unavailable}

  # Concord uses false for peer_armed when the peer Replica is unavailable.
  # Take either boolean only when the peer confirms it with its own sample.
  defp confirm_peer_armed(%{peer_armed: armed} = status, %{armed: armed}), do: status
  defp confirm_peer_armed(nil, _peer_status), do: nil
  defp confirm_peer_armed(status, _peer_status), do: %{status | peer_armed: nil}
end
