defmodule ExStorageServiceWeb.AuditLive.Index do
  use ExStorageServiceWeb, :live_view

  alias ExStorageService.IAM.Audit

  @page_size 50

  @impl true
  def mount(_params, _session, socket) do
    socket =
      socket
      |> assign(:page_title, "Audit Log")
      |> assign(:events, [])
      |> assign(:page, 1)
      |> assign(:has_more, false)

    {:ok, socket}
  end

  @impl true
  def handle_params(params, _url, socket) do
    page = parse_page(params["page"])

    {:noreply, socket |> assign(:page, page) |> load_events()}
  end

  @impl true
  def handle_event("load_more", _params, socket) do
    next_page = socket.assigns.page + 1

    {:noreply, push_patch(socket, to: ~p"/audit?#{%{page: next_page}}")}
  end

  @impl true
  def render(assigns) do
    ~H"""
    <div>
      <.header>
        Audit Log
        <:subtitle>IAM activity log</:subtitle>
      </.header>

      <section
        id="audit-grid"
        class="data-grid table-compact table-font-13 mt-6"
        data-grid-id="audit"
        aria-label="Audit events"
      >
        <div class="data-grid-toolbar">
          <strong>Recent activity</strong>
        </div>
        <div
          class="data-grid-viewport max-h-[32rem]"
          role="region"
          aria-label="Audit log table viewport"
          tabindex="0"
        >
          <table class="table table-hover min-w-[48rem]" aria-label="Audit log events">
            <thead>
              <tr>
                <th scope="col">Timestamp (UTC)</th>
                <th scope="col">Actor</th>
                <th scope="col">Action</th>
                <th scope="col">Target</th>
                <th scope="col">Details</th>
              </tr>
            </thead>
            <tbody>
              <tr :for={event <- @events}>
                <td class="whitespace-nowrap tabular-nums text-on-surface-variant">
                  <.grid_timestamp value={event.timestamp} />
                </td>
                <td class="min-w-24 break-all font-mono">{event.actor}</td>
                <td>
                  <span class="badge badge-sm badge-soft badge-info whitespace-nowrap">
                    {event.action}
                  </span>
                </td>
                <td class="min-w-40 break-all font-mono text-on-surface-variant">{event.target}</td>
                <td class="text-on-surface-variant">
                  <%= if event.details != %{} do %>
                    <code class="inline-block max-w-96 break-all rounded bg-surface-container px-2 py-1 text-xs">
                      {inspect(event.details)}
                    </code>
                  <% else %>
                    —
                  <% end %>
                </td>
              </tr>
            </tbody>
          </table>
        </div>

        <div :if={@events == []} class="data-grid-state text-on-surface-variant">
          <.dm_mdi name="clipboard-text-outline" />
          <p>No audit events recorded.</p>
        </div>

        <footer class="data-grid-pagination">
          <p class="data-grid-pagination-summary" aria-live="polite">
            {length(@events)} {if length(@events) == 1, do: "event", else: "events"}
          </p>
          <nav
            :if={@has_more || @page > 1}
            class="pagination pagination-sm pagination-outlined"
            aria-label="Audit log pages"
          >
            <.dm_link
              :if={@page > 1}
              patch={~p"/audit?#{%{page: @page - 1}}"}
              class="pagination-prev"
              aria-label="Previous page"
              title="Previous page"
            >
              <.dm_mdi name="chevron-left" />
            </.dm_link>
            <button
              :if={@has_more}
              type="button"
              phx-click="load_more"
              class="pagination-next"
              aria-label="Load more events"
              title="Load more events"
            >
              <.dm_mdi name="chevron-down" />
            </button>
          </nav>
        </footer>
      </section>
    </div>
    """
  end

  defp load_events(socket) do
    page = socket.assigns.page
    limit = @page_size * page + 1

    events =
      case Audit.list_events(limit: limit) do
        {:ok, events} -> events
        _ -> []
      end

    has_more = length(events) > @page_size * page
    visible = Enum.take(events, @page_size * page)

    socket
    |> assign(:events, visible)
    |> assign(:has_more, has_more)
  end

  defp parse_page(nil), do: 1

  defp parse_page(page_str) do
    case Integer.parse(page_str) do
      {n, _} when n > 0 -> n
      _ -> 1
    end
  end
end
