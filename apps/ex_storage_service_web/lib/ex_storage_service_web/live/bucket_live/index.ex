defmodule ExStorageServiceWeb.BucketLive.Index do
  use ExStorageServiceWeb, :live_view

  alias ExStorageService.BucketValidator
  alias ExStorageService.Metadata
  alias ExStorageService.Storage.Engine
  alias ExStorageServiceWeb.AdminGrid

  @columns [AdminGrid.name_column("Bucket name"), AdminGrid.created_column("created")]
  @row_actions [
    %{name: "open", label: "Overview", description: "View bucket details.", icon: "open"},
    %{
      name: "files",
      label: "Browse files",
      description: "Browse objects and folders.",
      icon: "files"
    },
    %{
      name: "settings",
      label: "Bucket settings",
      description: "Manage this bucket.",
      icon: "settings"
    }
  ]

  @impl true
  def mount(_params, _session, socket) do
    socket =
      socket
      |> assign(:page_title, "Buckets")
      |> AdminGrid.init()
      |> assign(columns: @columns, row_actions: @row_actions)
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
        %{"id" => "buckets-grid", "type" => "toolbar", "value" => %{"action" => "create"}},
        socket
      ) do
    {:noreply, assign(socket, show_create_modal: true, new_bucket_name: "", create_error: nil)}
  end

  def handle_event(
        "bucket_grid",
        %{
          "id" => "buckets-grid",
          "type" => "row",
          "value" => %{"rowId" => name, "action" => action}
        },
        socket
      )
      when action in ["open", "files", "settings"] do
    if Enum.any?(socket.assigns.grid_rows, &(&1.name == name)) do
      path =
        case action do
          "open" -> ~p"/buckets/#{name}"
          "files" -> ~p"/buckets/#{name}/files"
          "settings" -> ~p"/buckets/#{name}/settings"
        end

      {:noreply, push_navigate(socket, to: path)}
    else
      {:noreply, socket}
    end
  end

  def handle_event("bucket_grid", %{"id" => "buckets-grid"} = event, socket),
    do: AdminGrid.handle_event(socket, event, &load_buckets/1)

  def handle_event("bucket_grid", _event, socket), do: {:noreply, socket}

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

      <AdminGrid.grid
        id="buckets-grid"
        event="bucket_grid"
        label="Storage buckets"
        columns={@columns}
        row_id="name"
        rows={@grid_rows}
        row_actions={@row_actions}
        create_label="Create bucket"
        search_placeholder="Search buckets"
        empty_message="No buckets to display."
        error={@grid_error}
      />
    </div>
    """
  end

  defp load_buckets(socket) do
    case Metadata.list_buckets() do
      {:ok, list} ->
        rows =
          Enum.map(list, fn bucket ->
            %{
              name: bucket.name,
              created: AdminGrid.timestamp(bucket.creation_date),
              href: ~p"/buckets/#{bucket.name}"
            }
          end)

        AdminGrid.load(socket, rows)

      _ ->
        AdminGrid.error(socket, "Could not load buckets.")
    end
  end

  defp validate_nonempty(""), do: {:error, "Bucket name cannot be empty"}
  defp validate_nonempty(_), do: :ok
end
