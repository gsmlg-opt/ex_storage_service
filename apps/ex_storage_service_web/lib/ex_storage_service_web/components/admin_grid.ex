defmodule ExStorageServiceWeb.AdminGrid do
  @moduledoc """
  Client-side DataGrid for the complete, public rows of an admin list.
  LiveView keeps selection in sync with the loaded rows. Search, sorting and column
  settings stay in the grid.
  """
  use ExStorageServiceWeb, :html

  def name_column(label \\ "Name") do
    %{
      id: "name",
      field: "name",
      label: label,
      valueType: "text",
      minWidth: 220,
      searchable: true,
      filter: %{operators: ["contains", "eq"]},
      sort: %{},
      renderer: "resourceLink"
    }
  end

  def id_column do
    %{
      id: "id",
      field: "id",
      label: "ID",
      valueType: "text",
      width: 192,
      searchable: true,
      filter: %{operators: ["contains", "eq"]},
      sort: %{},
      renderer: "resourceId"
    }
  end

  def created_column(field) do
    %{
      id: field,
      field: field,
      label: "Created (UTC)",
      valueType: "timestamp",
      width: 192,
      filter: %{operators: ["range", "gte", "lte"], presentation: "date-time-picker"},
      sort: %{},
      renderer: "utcTimestamp"
    }
  end

  # DataGrid timestamp comparisons accept at most three fractional digits.
  def timestamp(nil), do: nil

  def timestamp(value) do
    case DateTime.from_iso8601(value) do
      {:ok, date, _offset} -> date |> DateTime.truncate(:millisecond) |> DateTime.to_iso8601()
      _ -> value
    end
  end

  attr :id, :string, required: true
  attr :event, :string, required: true
  attr :label, :string, required: true
  attr :columns, :list, required: true
  attr :rows, :list, required: true
  attr :row_id, :string, default: "id"
  attr :row_actions, :list, required: true
  attr :create_label, :string, required: true
  attr :search_placeholder, :string, required: true
  attr :empty_message, :string, required: true
  attr :error, :string, required: true

  def grid(assigns) do
    ~H"""
    <.dm_data_grid
      id={@id}
      event={@event}
      label={@label}
      class="ess-admin-grid mt-6 min-w-0"
      columns={@columns}
      row_id={@row_id}
      rows={@rows}
      search={%{label: @search_placeholder, placeholder: @search_placeholder}}
      default_query={%{pageSize: 10, sorting: [%{columnId: "name", direction: "asc"}]}}
      page_sizes={[10, 20, 50]}
      show_total="range"
      density="compact"
      font_size={13}
      refreshable
      selectable
      selection={%{rowIds: []}}
      toolbar_actions={[
        %{
          name: "clear_selection",
          label: "Clear selection",
          description: "Deselect rows on all pages.",
          icon: "clear",
          requiresSelection: true
        },
        %{
          name: "create",
          label: @create_label,
          description: "Open the creation form.",
          icon: "create",
          primary: true
        }
      ]}
      row_actions={@row_actions}
      error={@error}
      empty_message={@empty_message}
      empty_content="create"
    />
    """
  end

  def init(socket) do
    assign(socket,
      grid_request: nil,
      grid_revision: 0,
      grid_rows: [],
      grid_error: nil,
      selection_request: nil,
      selected_ids: []
    )
  end

  def load(socket, rows) do
    socket |> assign(grid_rows: rows, grid_error: nil) |> publish()
  end

  def error(socket, message) do
    socket |> assign(grid_rows: [], grid_error: message) |> publish()
  end

  def handle_event(
        %{assigns: %{grid_request: %{"instanceId" => instance}}} = socket,
        %{
          "type" => "selection",
          "instanceId" => instance,
          "requestId" => request_id,
          "value" => %{"rowIds" => ids}
        } = event,
        _reload
      )
      when is_integer(request_id) and is_list(ids) do
    request = Map.take(event, ["id", "instanceId", "requestId"])
    selected = known_ids(socket.assigns.grid_rows, ids)
    {:noreply, select_rows(assign(socket, :selection_request, request), selected)}
  end

  def handle_event(
        socket,
        %{"type" => "toolbar", "value" => %{"action" => "clear_selection"}},
        _reload
      ) do
    {:noreply, select_rows(socket, [])}
  end

  def handle_event(
        socket,
        %{"type" => type, "instanceId" => instance, "requestId" => request_id} = event,
        reload
      )
      when type in ["sync", "query", "refresh", "retry"] and is_binary(instance) and
             is_integer(request_id) do
    request = Map.take(event, ["id", "instanceId", "requestId"])
    socket = assign(socket, :grid_request, request)

    case type do
      "sync" ->
        {:noreply, socket |> assign(selection_request: nil, selected_ids: []) |> publish()}

      "query" ->
        {:noreply, socket}

      _ ->
        {:noreply, reload.(socket)}
    end
  end

  def handle_event(socket, _event, _reload), do: {:noreply, socket}

  defp known_ids(_rows, []), do: []

  defp known_ids(rows, ids) do
    known = MapSet.new(rows, &(&1[:id] || &1.name))
    ids |> Enum.filter(&MapSet.member?(known, &1)) |> Enum.uniq()
  end

  # Selection has its own request channel. A query token may predate the last checkbox click.
  defp select_rows(%{assigns: %{selection_request: nil}} = socket, _ids), do: socket

  defp select_rows(socket, ids) do
    socket
    |> assign(:selected_ids, ids)
    |> push_grid(socket.assigns.selection_request, %{selection: %{rowIds: ids}})
  end

  defp publish(%{assigns: %{grid_request: nil}} = socket), do: socket

  defp publish(socket) do
    %{grid_rows: rows, grid_error: error, selected_ids: ids} = socket.assigns
    props = %{rows: rows, error: error, loading: false}

    props =
      if socket.assigns.selection_request,
        do: props,
        else: Map.put(props, :selection, %{rowIds: []})

    socket = push_grid(socket, socket.assigns.grid_request, props)

    case known_ids(rows, ids) do
      ^ids -> socket
      retained -> select_rows(socket, retained)
    end
  end

  defp push_grid(socket, request, props) do
    revision = socket.assigns.grid_revision + 1

    socket
    |> assign(:grid_revision, revision)
    |> push_snapshot(request, revision, props)
  end
end
