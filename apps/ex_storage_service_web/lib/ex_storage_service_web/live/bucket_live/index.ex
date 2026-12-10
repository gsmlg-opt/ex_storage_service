defmodule ExStorageServiceWeb.BucketLive.Index do
  use ExStorageServiceWeb, :live_view

  alias ExStorageService.BucketValidator
  alias ExStorageService.Metadata
  alias ExStorageService.Storage.Engine

  @columns [
    %{
      id: "name",
      field: "name",
      label: "Bucket name",
      valueType: "text",
      searchable: true,
      filter: %{operators: ["contains", "eq"]},
      sort: %{},
      renderer: "bucketLink"
    },
    %{
      id: "created",
      field: "created",
      label: "Created (UTC)",
      valueType: "timestamp",
      filter: %{operators: ["range", "gte", "lte"]},
      sort: %{},
      renderer: "utcTimestamp"
    }
  ]

  @impl true
  def mount(_params, _session, socket) do
    socket =
      socket
      |> assign(:page_title, "Buckets")
      |> assign(:buckets, [])
      |> assign(:columns, @columns)
      |> assign(:grid_request, nil)
      |> assign(:grid_revision, 0)
      |> assign(:new_bucket_name, "")
      |> assign(:create_error, nil)
      |> assign(:show_create_modal, false)

    {:ok, socket}
  end

  @impl true
  def handle_params(_params, _url, socket) do
    {:noreply, load_buckets(socket)}
  end

  @impl true
  def handle_event(
        "bucket_grid",
        %{
          "id" => "buckets-grid",
          "type" => type,
          "instanceId" => instance,
          "requestId" => request_id
        } = event,
        socket
      )
      when type in ["sync", "query", "refresh"] and is_binary(instance) and is_integer(request_id) do
    request = Map.take(event, ["id", "instanceId", "requestId"])
    socket = assign(socket, :grid_request, request)

    case type do
      "sync" -> {:noreply, publish_buckets(socket)}
      "refresh" -> {:noreply, load_buckets(socket)}
      "query" -> {:noreply, socket}
    end
  end

  # Column settings and filters belong to the client-side grid.
  def handle_event("bucket_grid", _event, socket), do: {:noreply, socket}

  def handle_event("open_create_modal", _params, socket) do
    {:noreply, assign(socket, show_create_modal: true, new_bucket_name: "", create_error: nil)}
  end

  def handle_event("close_create_modal", _params, socket) do
    {:noreply, assign(socket, show_create_modal: false, create_error: nil)}
  end

  def handle_event("validate_bucket_name", %{"name" => name}, socket) do
    error =
      case String.trim(name) do
        "" ->
          nil

        trimmed ->
          case BucketValidator.validate(trimmed) do
            :ok -> nil
            {:error, msg} -> msg
          end
      end

    {:noreply, assign(socket, :create_error, error)}
  end

  def handle_event("create_bucket", %{"name" => name}, socket) do
    name = String.trim(name)

    with :ok <- validate_nonempty(name),
         :ok <- BucketValidator.validate(name),
         {:error, :not_found} <- Metadata.head_bucket(name) do
      Engine.ensure_bucket_dirs(name)

      case Metadata.create_bucket(name) do
        :ok ->
          socket =
            socket
            |> put_flash(:info, "Bucket \"#{name}\" created successfully")
            |> assign(:new_bucket_name, "")
            |> assign(:create_error, nil)
            |> assign(:show_create_modal, false)
            |> load_buckets()

          {:noreply, socket}

        {:error, reason} ->
          {:noreply, assign(socket, :create_error, "Failed to create bucket: #{inspect(reason)}")}
      end
    else
      {:error, msg} when is_binary(msg) ->
        {:noreply, assign(socket, :create_error, msg)}

      :ok ->
        {:noreply, assign(socket, :create_error, "Bucket \"#{name}\" already exists")}

      {:error, reason} ->
        {:noreply, assign(socket, :create_error, "Error: #{inspect(reason)}")}
    end
  end

  def handle_event("delete_bucket", %{"name" => name}, socket) do
    case Metadata.delete_bucket(name) do
      :ok ->
        {:noreply, socket |> put_flash(:info, "Bucket \"#{name}\" deleted") |> load_buckets()}

      {:error, :bucket_not_empty} ->
        {:noreply,
         put_flash(
           socket,
           :error,
           "Bucket \"#{name}\" is not empty (objects, versions or multipart uploads remain)"
         )}

      {:error, reason} ->
        {:noreply, put_flash(socket, :error, "Failed: #{inspect(reason)}")}
    end
  end

  @impl true
  def render(assigns) do
    ~H"""
    <div class="max-w-4xl mx-auto">
      <.header>
        Buckets
        <:subtitle>Manage S3 storage buckets</:subtitle>
        <:actions>
          <button
            id="open-create-bucket-btn"
            type="button"
            class="btn btn-primary btn-sm gap-2"
            phx-click="open_create_modal"
          >
            <svg
              xmlns="http://www.w3.org/2000/svg"
              class="w-4 h-4"
              viewBox="0 0 24 24"
              fill="none"
              stroke="currentColor"
              stroke-width="2"
              stroke-linecap="round"
              stroke-linejoin="round"
            >
              <line x1="12" y1="5" x2="12" y2="19" /><line x1="5" y1="12" x2="19" y2="12" />
            </svg>
            Create Bucket
          </button>
        </:actions>
      </.header>

      <%!-- Modal overlay: pure LiveView, no Shadow DOM, phx-submit works --%>
      <div
        :if={@show_create_modal}
        id="create-bucket-overlay"
        class="fixed inset-0 z-50 flex items-center justify-center"
        phx-key="Escape"
        phx-window-keydown="close_create_modal"
      >
        <%!-- Backdrop --%>
        <div
          class="absolute inset-0 bg-black/50 backdrop-blur-sm"
          phx-click="close_create_modal"
        >
        </div>

        <%!-- Dialog card --%>
        <div class="relative w-full max-w-md mx-4 card shadow-2xl">
          <div class="card-body p-6 flex flex-col gap-4">
            <div class="flex items-center justify-between">
              <h2 id="create-bucket-title" class="text-lg font-semibold">Create New Bucket</h2>
              <button
                type="button"
                class="btn btn-ghost btn-sm btn-circle"
                phx-click="close_create_modal"
                aria-label="Close"
              >
                <svg
                  xmlns="http://www.w3.org/2000/svg"
                  class="w-4 h-4"
                  viewBox="0 0 24 24"
                  fill="none"
                  stroke="currentColor"
                  stroke-width="2"
                  stroke-linecap="round"
                  stroke-linejoin="round"
                >
                  <line x1="18" y1="6" x2="6" y2="18" /><line x1="6" y1="6" x2="18" y2="18" />
                </svg>
              </button>
            </div>

            <form
              id="create-bucket-form"
              phx-submit="create_bucket"
              phx-change="validate_bucket_name"
              class="flex flex-col gap-4"
            >
              <div class="form-group">
                <label for="bucket-name" class="form-label font-medium">Bucket Name</label>
                <input
                  type="text"
                  name="name"
                  id="bucket-name"
                  value={@new_bucket_name}
                  placeholder="e.g. my-data-bucket"
                  class={"input w-full #{if @create_error, do: "input-error", else: "input-primary"}"}
                  autocomplete="off"
                  phx-debounce="300"
                  autofocus
                />
                <p :if={@create_error} class="mt-1 text-xs text-error">
                  {@create_error}
                </p>
                <p class="mt-1 text-xs text-on-surface-variant">
                  3–63 characters, lowercase letters, numbers, hyphens, and dots only.
                </p>
              </div>

              <div class="flex justify-end gap-2">
                <button type="button" class="btn btn-ghost btn-sm" phx-click="close_create_modal">
                  Cancel
                </button>
                <button
                  type="submit"
                  id="create-bucket-submit"
                  class="btn btn-primary btn-sm"
                  disabled={@create_error != nil}
                >
                  Create
                </button>
              </div>
            </form>
          </div>
        </div>
      </div>

      <.dm_data_grid
        id="buckets-grid"
        event="bucket_grid"
        label="Storage buckets"
        class="mt-6 min-w-0"
        columns={@columns}
        row_id="name"
        rows={@buckets}
        search={%{label: "Search buckets", placeholder: "Search bucket names"}}
        default_query={%{pageSize: 10}}
        page_sizes={[10, 25, 50]}
        show_total="range"
        density="compact"
        font_size={13}
        refreshable
        selectable={false}
        row_actions={false}
        empty_message="No buckets to display."
      />
    </div>
    """
  end

  defp load_buckets(socket) do
    buckets =
      case Metadata.list_buckets() do
        {:ok, list} ->
          list
          |> Enum.map(fn bucket ->
            %{
              name: bucket.name,
              created: grid_timestamp(bucket.creation_date),
              href: ~p"/buckets/#{bucket.name}"
            }
          end)
          |> Enum.sort_by(& &1.name)

        _ ->
          []
      end

    socket |> assign(:buckets, buckets) |> publish_buckets()
  end

  defp publish_buckets(%{assigns: %{grid_request: nil}} = socket), do: socket

  defp publish_buckets(socket) do
    revision = socket.assigns.grid_revision + 1

    socket
    |> assign(:grid_revision, revision)
    |> push_snapshot(socket.assigns.grid_request, revision, %{
      rows: socket.assigns.buckets,
      loading: false
    })
  end

  defp grid_timestamp(nil), do: nil

  defp grid_timestamp(value) do
    case DateTime.from_iso8601(value) do
      {:ok, date, _offset} -> date |> DateTime.truncate(:millisecond) |> DateTime.to_iso8601()
      _ -> value
    end
  end

  defp validate_nonempty(""), do: {:error, "Bucket name cannot be empty"}
  defp validate_nonempty(_), do: :ok
end
