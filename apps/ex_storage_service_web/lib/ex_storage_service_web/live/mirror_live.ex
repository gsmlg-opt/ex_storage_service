defmodule ExStorageServiceWeb.MirrorLive do
  use ExStorageServiceWeb, :live_view

  alias ExStorageService.Context
  alias ExStorageService.Operations.MirrorStatus

  @refresh_interval 5_000

  @impl true
  def mount(_params, _session, socket) do
    if MirrorStatus.enabled?() do
      if connected?(socket), do: send(self(), :refresh_mirror)

      {:ok,
       assign(socket,
         page_title: "Mirror Status",
         snapshot: nil,
         freshness: :initial,
         topology: configured_topology()
       )}
    else
      {:ok, redirect(socket, to: ~p"/dashboard")}
    end
  end

  @impl true
  def handle_info(:refresh_mirror, socket) do
    {:noreply,
     start_async(socket, :mirror_status, fn ->
       with {:ok, context} <- Context.default() do
         MirrorStatus.snapshot(context)
       end
     end)}
  end

  @impl true
  def handle_async(:mirror_status, {:ok, {:ok, snapshot}}, socket) do
    schedule_refresh()
    {:noreply, assign(socket, snapshot: snapshot, freshness: :current)}
  end

  def handle_async(:mirror_status, _failure, socket) do
    schedule_refresh()
    freshness = if socket.assigns.snapshot, do: :stale, else: :unavailable
    {:noreply, assign(socket, :freshness, freshness)}
  end

  @impl true
  def render(assigns) do
    snapshot = assigns.snapshot
    local = get_in(snapshot, [:local])
    peer = if assigns.freshness == :current, do: snapshot.peer

    assigns =
      assign(assigns,
        cluster_name: get_in(snapshot, [:cluster_name]) || assigns.topology.cluster_name,
        members: get_in(snapshot, [:members]) || assigns.topology.members,
        local_node: get_in(local, [:node]) || node(),
        local: local,
        peer: peer,
        gap: if(peer, do: snapshot.index_gap),
        observed_at: get_in(snapshot, [:observed_at])
      )

    ~H"""
    <div class="ess-mirror-page min-w-0 space-y-6" data-last-sample={if(@snapshot, do: "present")}>
      <header class="space-y-2">
        <.link navigate={~p"/dashboard"} class="link text-sm">Dashboard</.link>
        <h1 class="text-3xl font-bold text-on-surface">Mirror Status</h1>
        <p class="max-w-3xl text-sm text-on-surface-variant">
          Either healthy member can serve this page while paired. The metadata owner coordinates
          writes, and your deployment controls where requests enter the mirror. During a partition,
          route admin and S3 traffic to the same designated writer.
        </p>
      </header>

      <section
        id="mirror-observation"
        data-freshness={@freshness}
        class="card card-elevated"
        aria-labelledby="mirror-observation-heading"
      >
        <div class="card-body space-y-4 p-4 sm:p-6">
          <div class="flex flex-wrap items-baseline justify-between gap-x-6 gap-y-2">
            <h2 id="mirror-observation-heading" class="break-all text-xl font-semibold">
              {@cluster_name || "Mirror cluster"}
            </h2>
            <p id="mirror-last-observed" class="text-sm text-on-surface-variant">
              Last updated
              <time :if={@observed_at} datetime={DateTime.to_iso8601(@observed_at)}>
                {Calendar.strftime(@observed_at, "%Y-%m-%d %H:%M:%S UTC")}
              </time>
              <span :if={is_nil(@observed_at)}>Unknown</span>
            </p>
          </div>

          <dl class="grid grid-cols-1 gap-4 sm:grid-cols-2">
            <.reading id="mirror-mode" label="Mode">Mirror</.reading>
            <.reading id="mirror-local-node" label="Node serving this page" mono>
              {value(@local_node)}
            </.reading>
          </dl>

          <div :if={@freshness in [:current, :stale]} class="ess-mirror-disconnected">
            <.dm_alert variant="warning" compact>
              Stale. The live connection was interrupted. Readings will resume after reconnection.
            </.dm_alert>
          </div>

          <div class="ess-mirror-readings space-y-4">
            <.dm_alert :if={@freshness == :stale} variant="warning" compact>
              Stale. The last refresh failed. Local readings are from the last successful update.
            </.dm_alert>
            <.dm_alert :if={@freshness == :unavailable} variant="warning" compact>
              Mirror status is unavailable. The next automatic refresh will try again.
            </.dm_alert>
            <p :if={@freshness == :initial} role="status" class="text-sm text-on-surface-variant">
              Waiting for the first live status update.
            </p>
            <.dm_alert :if={owners_disagree?(@local, @peer)} variant="warning" compact>
              Members reported different metadata owners.
            </.dm_alert>

            <dl class="grid grid-cols-1 gap-4 sm:grid-cols-2 xl:grid-cols-4">
              <.reading label="Locally reported state">
                <.dm_badge id="mirror-state" variant={mirror_state_variant(@local, @peer)} soft>
                  {state_label(@local)}
                </.dm_badge>
              </.reading>
              <.reading id="mirror-owner" label="Metadata owner (local view)" mono>
                {value(get_in(@local, [:leader]))}
              </.reading>
              <.reading label="Peer reachability">
                <.dm_badge
                  id="mirror-peer-reachability"
                  variant={reachability_variant(@peer)}
                  soft
                >
                  {reachability_label(@peer)}
                </.dm_badge>
              </.reading>
              <.reading id="mirror-index-gap" label="Observed index difference" mono>
                {value(@gap)}
              </.reading>
            </dl>
            <p class="text-sm text-on-surface-variant">
              Log indexes are sampled separately. Their difference can change while writes are in flight.
            </p>
          </div>
        </div>
      </section>

      <section aria-labelledby="mirror-members-heading" class="space-y-3">
        <h2 id="mirror-members-heading" class="text-xl font-semibold">Members</h2>
        <div id="mirror-members" class="grid grid-cols-1 gap-4 lg:grid-cols-2">
          <article :for={member <- @members} class="card min-w-0">
            <div class="card-body space-y-4 p-4 sm:p-5">
              <div class="flex flex-wrap items-center justify-between gap-2">
                <h3 class="min-w-0 break-all text-lg font-semibold">{member.id}</h3>
                <.dm_badge variant="neutral" outline>
                  {member_label(member.endpoint, @local_node, @freshness)}
                </.dm_badge>
              </div>
              <p class="break-all font-mono text-sm text-on-surface-variant">
                {member.endpoint}
              </p>

              <dl
                :if={member.endpoint == @local_node}
                class="ess-mirror-member-readings grid grid-cols-2 gap-4"
              >
                <.reading id="mirror-local-reachability" label="Local status response">
                  {if @freshness == :current, do: "Reachable", else: "Unknown"}
                </.reading>
                <.reading id="mirror-local-index" label="Log index" mono>
                  {value(get_in(@local, [:index]))}
                </.reading>
                <.reading id="mirror-local-armed" label="Armed">
                  {value(get_in(@local, [:armed]))}
                </.reading>
                <.reading id="mirror-peer-armed" label="Peer armed (local view)">
                  {value(if(@freshness == :current, do: get_in(@local, [:peer_armed])))}
                </.reading>
              </dl>

              <dl
                :if={member.endpoint != @local_node}
                class="ess-mirror-member-readings grid grid-cols-2 gap-4"
              >
                <.reading id="mirror-peer-state" label="Peer-reported state">
                  {state_label(get_in(@peer, [:status]))}
                </.reading>
                <.reading id="mirror-peer-owner" label="Metadata owner (peer view)" mono>
                  {value(get_in(@peer, [:status, :leader]))}
                </.reading>
                <.reading id="mirror-peer-index" label="Log index" mono>
                  {value(get_in(@peer, [:status, :index]))}
                </.reading>
                <.reading id="mirror-peer-reported-armed" label="Armed">
                  {value(get_in(@peer, [:status, :armed]))}
                </.reading>
              </dl>
            </div>
          </article>
          <p :if={@members == []} class="text-sm text-on-surface-variant">
            Configured members are unavailable.
          </p>
        </div>
      </section>
    </div>
    """
  end

  attr :id, :string, default: nil
  attr :label, :string, required: true
  attr :mono, :boolean, default: false
  slot :inner_block, required: true

  defp reading(assigns) do
    ~H"""
    <div class="min-w-0 space-y-1">
      <dt class="text-sm text-on-surface-variant">{@label}</dt>
      <dd id={@id} class={["break-all font-medium", @mono && "font-mono"]}>
        {render_slot(@inner_block)}
      </dd>
    </div>
    """
  end

  defp configured_topology do
    case Context.default() do
      {:ok, %{config: config}} ->
        %{cluster_name: config.cluster_name, members: config.cluster_members}

      {:error, _reason} ->
        %{cluster_name: nil, members: []}
    end
  end

  defp schedule_refresh, do: Process.send_after(self(), :refresh_mirror, @refresh_interval)

  defp reachability_label(%{reachability: :reachable}), do: "Reachable"
  defp reachability_label(%{reachability: :unreachable}), do: "Unreachable"
  defp reachability_label(_), do: "Unknown"

  defp reachability_variant(%{reachability: :unreachable}), do: "warning"
  defp reachability_variant(_), do: "neutral"

  defp member_label(node, node, :stale), do: "Local · stale"
  defp member_label(node, node, _freshness), do: "Local"
  defp member_label(_member, _local, _freshness), do: "Peer"

  defp state_label(%{state: :mirrored}), do: "Mirrored"
  defp state_label(%{state: :degraded}), do: "Degraded"
  defp state_label(%{state: :recovering}), do: "Recovering"
  defp state_label(_), do: "Unknown"

  defp mirror_state_variant(
         %{state: :mirrored, leader: leader},
         %{reachability: :reachable, status: %{state: :mirrored, leader: leader}}
       )
       when not is_nil(leader),
       do: "success"

  defp mirror_state_variant(%{state: state}, _) when state in [:recovering, :degraded],
    do: "warning"

  defp mirror_state_variant(_, _), do: "neutral"

  defp owners_disagree?(%{leader: owner}, %{status: %{leader: peer_owner}})
       when not is_nil(owner) and not is_nil(peer_owner),
       do: owner != peer_owner

  defp owners_disagree?(_local, _peer), do: false

  defp value(nil), do: "Unknown"
  defp value(true), do: "Yes"
  defp value(false), do: "No"
  defp value(value), do: to_string(value)
end
