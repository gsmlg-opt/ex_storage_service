defmodule ExStorageService.Cluster.MirrorMaintenance do
  @moduledoc false

  alias Concord.Engine.Mirror

  # A background worker cannot infer write authority from loss of its peer.
  # Concord checks the paired requirement at commit time, after any route change.
  def paired(%{mode: :mirror}, callback), do: Mirror.with_paired_writes(callback)
  def paired(_config, callback), do: callback.()

  def paired(callback) do
    if Application.get_env(:concord, :mirror),
      do: Mirror.with_paired_writes(callback),
      else: callback.()
  end

  def available?(%{mode: :mirror}) do
    match?(
      {:ok, %{state: :mirrored, armed: true, peer_armed: true}},
      Mirror.routing_status(timeout: 250)
    )
  end

  def available?(_config), do: true
end
