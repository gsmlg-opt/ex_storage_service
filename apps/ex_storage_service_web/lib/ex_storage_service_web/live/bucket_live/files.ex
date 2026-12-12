defmodule ExStorageServiceWeb.BucketLive.Files do
  use ExStorageServiceWeb, :live_view

  alias ExStorageService.Metadata
  alias ExStorageService.ObjectService
  alias ExStorageService.CloudCache.Config, as: CloudConfig
  alias ExStorageService.CloudCache.Client, as: CloudClient

  @page_size 100

  @impl true
  def mount(%{"name" => name}, _session, socket) do
    case Metadata.get_bucket(name) do
      {:ok, _bucket} ->
        # Subscribe to real-time bucket change notifications
        if connected?(socket) do
          Phoenix.PubSub.subscribe(ExStorageService.PubSub, "bucket:#{name}")
        end

        cloud_cache =
          case CloudConfig.get_active_config(name) do
            {:ok, config} -> config
            :disabled -> nil
          end

        {:ok,
         socket
         |> assign(
           page_title: "Bucket: #{name}",
           bucket_name: name,
           prefix: "",
           objects: [],
           folders: [],
           continuation_token: nil,
           next_continuation_token: nil
         )
         |> assign(cloud_cache: cloud_cache, cloud_loading: false, cloud_error: nil)
         |> assign(
           show_confirm_modal: false,
           confirm_title: "",
           confirm_message: "",
           confirm_event: "",
           confirm_params: %{}
         )}

      {:error, :not_found} ->
        {:ok, socket |> put_flash(:error, "Bucket not found") |> redirect(to: ~p"/buckets")}
    end
  end

  @impl true
  def handle_params(params, _url, socket) do
    prefix = Map.get(params, "prefix", "")
    continuation_token = Map.get(params, "continuation_token")

    {:noreply,
     socket
     |> assign(
       prefix: prefix,
       continuation_token: continuation_token,
       show_confirm_modal: false
     )
     |> load_objects()}
  end

  @impl true
  def handle_event("navigate_folder", %{"prefix" => prefix}, socket) do
    {:noreply,
     push_patch(socket, to: ~p"/buckets/#{socket.assigns.bucket_name}/files?#{%{prefix: prefix}}")}
  end

  def handle_event("navigate_up", _params, socket) do
    parent = parent_prefix(socket.assigns.prefix)

    path =
      if parent == "" do
        ~p"/buckets/#{socket.assigns.bucket_name}/files"
      else
        ~p"/buckets/#{socket.assigns.bucket_name}/files?#{%{prefix: parent}}"
      end

    {:noreply, push_patch(socket, to: path)}
  end

  def handle_event("refresh_files", _params, socket) do
    {:noreply, load_objects(socket)}
  end

  def handle_event("open_confirm_modal", %{"key" => key, "name" => name}, socket) do
    {:noreply,
     assign(socket,
       show_confirm_modal: true,
       confirm_title: "Delete Object",
       confirm_message: "Delete \"#{name}\"?",
       confirm_event: "confirm_delete_object",
       confirm_params: %{"key" => key}
     )}
  end

  def handle_event("close_confirm_modal", _params, socket) do
    {:noreply, assign(socket, show_confirm_modal: false)}
  end

  def handle_event("confirm_delete_object", _params, %{assigns: %{cloud_cache: config}} = socket)
      when not is_nil(config) do
    {:noreply,
     socket
     |> assign(show_confirm_modal: false)
     |> put_flash(:error, "Cloud-cache objects must be deleted through the S3 API")}
  end

  def handle_event("confirm_delete_object", %{"key" => key}, socket) do
    bucket = socket.assigns.bucket_name

    case ObjectService.delete(bucket, key, nil) do
      {:ok, _result} ->
        {:noreply,
         socket
         |> assign(show_confirm_modal: false)
         |> put_flash(:info, "Deleted \"#{key}\"")
         |> load_objects()}

      {:error, reason} ->
        {:noreply,
         socket
         |> assign(show_confirm_modal: false)
         |> put_flash(:error, "Failed to delete \"#{key}\": #{inspect(reason)}")}
    end
  end

  @impl true
  def handle_info({:bucket_changed, _event}, socket) do
    {:noreply, load_objects(socket)}
  end

  def handle_info(_msg, socket), do: {:noreply, socket}

  @impl true
  def render(assigns) do
    ~H"""
    <div class="max-w-4xl mx-auto">
      <%!-- Breadcrumb --%>
      <div class="flex flex-wrap items-center gap-2 text-sm text-on-surface-variant mb-1">
        <.dm_link navigate={~p"/buckets"} class="text-primary">Buckets</.dm_link>
        <span>/</span>
        <.dm_link navigate={~p"/buckets/#{@bucket_name}"} class="text-primary">
          {@bucket_name}
        </.dm_link>
        <span>/</span>
        <%= if @prefix == "" do %>
          <span class="text-on-surface font-medium">Files</span>
        <% else %>
          <.dm_link
            patch={~p"/buckets/#{@bucket_name}/files"}
            class="text-primary"
          >
            Files
          </.dm_link>
          <%= for {segment, seg_prefix} <- path_segments(@prefix) do %>
            <span>/</span>
            <%= if seg_prefix == @prefix do %>
              <span class="text-on-surface font-medium">{segment}</span>
            <% else %>
              <.dm_link
                patch={~p"/buckets/#{@bucket_name}/files?#{%{prefix: seg_prefix}}"}
                class="text-primary"
              >
                {segment}
              </.dm_link>
            <% end %>
          <% end %>
        <% end %>
      </div>

      <%!-- Header --%>
      <div class="flex items-center justify-between mt-2 mb-4">
        <div class="flex items-center gap-3">
          <h1 class="text-2xl font-bold text-on-surface">{@bucket_name}</h1>
          <%= if @cloud_cache do %>
            <span class="badge badge-xs badge-primary gap-1">
              <svg
                xmlns="http://www.w3.org/2000/svg"
                class="w-3 h-3"
                viewBox="0 0 24 24"
                fill="none"
                stroke="currentColor"
                stroke-width="2"
                stroke-linecap="round"
                stroke-linejoin="round"
              >
                <path d="M18 10h-1.26A8 8 0 109 20h9a5 5 0 000-10z" />
              </svg>
              Cloud Cache
            </span>
          <% end %>
        </div>
      </div>

      <%!-- Sub-nav tabs --%>
      <div class="flex gap-1 border-b border-outline-variant mb-6">
        <.dm_link
          navigate={~p"/buckets/#{@bucket_name}"}
          class="px-4 py-2 text-sm font-medium text-on-surface-variant hover:text-on-surface"
        >
          Overview
        </.dm_link>
        <.dm_link
          navigate={~p"/buckets/#{@bucket_name}/files"}
          class="px-4 py-2 text-sm font-medium border-b-2 border-primary text-primary -mb-px"
        >
          Files
        </.dm_link>
        <.dm_link
          navigate={~p"/buckets/#{@bucket_name}/settings"}
          class="px-4 py-2 text-sm font-medium text-on-surface-variant hover:text-on-surface"
        >
          Settings
        </.dm_link>
      </div>

      <section
        id="files-grid"
        class="data-grid table-compact table-font-13"
        data-grid-id="files"
        data-pinned-actions={is_nil(@cloud_cache)}
        aria-label="Bucket files"
      >
        <div class="data-grid-toolbar">
          <nav aria-label="Current folder" class="flex min-w-0 flex-wrap items-center gap-1 font-mono">
            <.dm_mdi name="folder-outline" class="size-4 shrink-0 text-on-surface-variant" />
            <%= if @prefix == "" do %>
              <span aria-current="location" class="font-semibold">/</span>
            <% else %>
              <.dm_link
                patch={~p"/buckets/#{@bucket_name}/files"}
                aria-label="Bucket root"
                class="text-primary hover:underline"
              >
                /
              </.dm_link>
            <% end %>
            <%= for {segment, seg_prefix} <- path_segments(@prefix) do %>
              <%= if seg_prefix == @prefix do %>
                <span aria-current="location" class="break-all font-semibold">{segment}/</span>
              <% else %>
                <.dm_link
                  patch={~p"/buckets/#{@bucket_name}/files?#{%{prefix: seg_prefix}}"}
                  class="break-all text-primary hover:underline"
                >
                  {segment}/
                </.dm_link>
              <% end %>
            <% end %>
          </nav>
          <span :if={@cloud_cache} class="badge badge-sm badge-soft badge-info">Read only</span>
        </div>

        <div
          class="data-grid-viewport max-h-[32rem]"
          role="region"
          aria-label="Files table viewport"
          tabindex="0"
        >
          <table class="table table-hover min-w-[36rem]" aria-label="Files">
            <thead>
              <tr>
                <th scope="col">Name</th>
                <th scope="col" class="table-numeric w-24">Size</th>
                <th scope="col" class="w-44">Last modified (UTC)</th>
                <th
                  :if={is_nil(@cloud_cache)}
                  scope="col"
                  class="data-grid-actions-cell table-pin-right w-20"
                  data-pin-edge
                >
                  Actions
                </th>
              </tr>
            </thead>
            <tbody>
              <tr :if={@prefix != ""}>
                <td colspan={if @cloud_cache, do: 3, else: 4}>
                  <button
                    type="button"
                    class="flex w-full items-center gap-2 text-left text-primary hover:underline"
                    phx-click="navigate_up"
                  >
                    <.dm_mdi name="arrow-up-left" class="size-4 shrink-0" /> Parent folder
                  </button>
                </td>
              </tr>
              <tr :for={folder <- @folders}>
                <td>
                  <button
                    type="button"
                    class="flex w-full items-center gap-2 text-left font-medium text-on-surface hover:underline"
                    phx-click="navigate_folder"
                    phx-value-prefix={folder}
                  >
                    <.dm_mdi name="folder" class="size-4 shrink-0 text-warning" />
                    <span class="break-all">{display_folder_name(folder, @prefix)}</span>
                  </button>
                </td>
                <td class="table-numeric text-on-surface-variant">—</td>
                <td class="text-on-surface-variant">—</td>
                <td
                  :if={is_nil(@cloud_cache)}
                  class="data-grid-actions-cell table-pin-right"
                  data-pin-edge
                >
                </td>
              </tr>
              <tr :for={obj <- @objects}>
                <td>
                  <span class="flex items-center gap-2 font-mono">
                    <.dm_mdi
                      name="file-document-outline"
                      class="size-4 shrink-0 text-on-surface-variant"
                    />
                    <span class="break-all">{display_file_name(obj.key, @prefix)}</span>
                  </span>
                </td>
                <td class="table-numeric whitespace-nowrap text-on-surface-variant">
                  {format_size(obj[:size] || 0)}
                </td>
                <td class="whitespace-nowrap text-on-surface-variant">
                  <.grid_timestamp value={obj[:updated_at] || obj[:last_modified] || obj[:created_at]} />
                </td>
                <td
                  :if={is_nil(@cloud_cache)}
                  class="data-grid-actions-cell table-pin-right"
                  data-pin-edge
                >
                  <div class="data-grid-row-actions">
                    <.dm_btn
                      type="button"
                      size="xs"
                      shape="square"
                      variant="ghost"
                      class="btn-error"
                      title="Delete object"
                      aria-label={"Delete #{display_file_name(obj.key, @prefix)}"}
                      phx-click="open_confirm_modal"
                      phx-value-key={obj.key}
                      phx-value-name={display_file_name(obj.key, @prefix)}
                    >
                      <.dm_mdi name="trash-can-outline" class="size-3.5" />
                    </.dm_btn>
                  </div>
                </td>
              </tr>
            </tbody>
          </table>
        </div>

        <%= cond do %>
          <% @cloud_error && @folders == [] && @objects == [] -> %>
            <div class="data-grid-state data-grid-state-error" role="status">
              <.dm_mdi name="alert-circle-outline" />
              <p>{@cloud_error}</p>
            </div>
          <% @cloud_error -> %>
            <p class="px-4 py-2 text-error" role="status">{@cloud_error}</p>
          <% @folders == [] && @objects == [] -> %>
            <div class="data-grid-state text-on-surface-variant">
              <.dm_mdi name="folder-outline" />
              <p>
                <%= cond do %>
                  <% @continuation_token -> %>
                    No entries on this page.
                  <% @prefix == "" -> %>
                    No objects in this bucket.
                  <% true -> %>
                    This folder is empty.
                <% end %>
              </p>
            </div>
          <% true -> %>
        <% end %>

        <footer class="data-grid-pagination">
          <p class="data-grid-pagination-summary" aria-live="polite">
            {length(@folders)} {if length(@folders) == 1, do: "folder", else: "folders"}, {length(
              @objects
            )} {if length(@objects) == 1, do: "file", else: "files"}
          </p>
          <nav aria-label="File pages" class="pagination pagination-sm pagination-outlined">
            <.dm_link
              :if={@continuation_token}
              id="first-file-page"
              patch={~p"/buckets/#{@bucket_name}/files?#{%{prefix: @prefix}}"}
              class="pagination-prev"
              aria-label="First page"
              title="First page"
            >
              <.dm_mdi name="page-first" />
            </.dm_link>
            <.dm_link
              :if={@next_continuation_token}
              id="next-file-page"
              patch={
                ~p"/buckets/#{@bucket_name}/files?#{%{prefix: @prefix, continuation_token: @next_continuation_token}}"
              }
              class="pagination-next"
              aria-label="Next page"
              title="Next page"
            >
              <.dm_mdi name="chevron-right" />
            </.dm_link>
            <button
              id="refresh-files"
              type="button"
              phx-click="refresh_files"
              class="pagination-item"
              aria-label="Refresh files"
              title="Refresh files"
            >
              <.dm_mdi name="refresh" />
            </button>
          </nav>
        </footer>
      </section>

      <.confirm_modal
        show={@show_confirm_modal}
        title={@confirm_title}
        message={@confirm_message}
        confirm_event={@confirm_event}
        confirm_params={@confirm_params}
        confirm_label="Delete"
      />
    </div>
    """
  end

  defp load_objects(socket) do
    bucket = socket.assigns.bucket_name
    prefix = socket.assigns.prefix
    continuation_token = socket.assigns.continuation_token

    opts = [
      prefix: prefix,
      delimiter: "/",
      max_keys: @page_size,
      continuation_token: continuation_token
    ]

    result =
      case socket.assigns.cloud_cache do
        nil -> Metadata.list_objects(bucket, opts)
        config -> CloudClient.list_objects(config, opts)
      end

    case result do
      {:ok, page} ->
        truncated = Map.get(page, :is_truncated, Map.get(page, :truncated, false))

        {next_token, error} =
          case {truncated, page.next_continuation_token} do
            {false, _token} ->
              {nil, nil}

            {true, token} when is_binary(token) and token != "" and token != continuation_token ->
              {token, nil}

            _ ->
              {nil, "The listing is truncated but returned no advancing continuation token"}
          end

        assign(socket,
          objects: Enum.map(page.keys, fn {key, meta} -> Map.put(meta, :key, key) end),
          folders: page.common_prefixes,
          next_continuation_token: next_token,
          cloud_error: error
        )

      {:error, reason} ->
        assign(socket,
          objects: [],
          folders: [],
          next_continuation_token: nil,
          cloud_error: "Failed to list objects: #{inspect(reason)}"
        )
    end
  end

  # Compute the parent prefix: "a/b/c/" -> "a/b/", "a/" -> ""
  defp parent_prefix(prefix) do
    prefix
    |> String.trim_trailing("/")
    |> String.split("/")
    |> Enum.drop(-1)
    |> case do
      [] -> ""
      parts -> Enum.join(parts, "/") <> "/"
    end
  end

  # Build breadcrumb segments: "a/b/c/" -> [{"a", "a/"}, {"b", "a/b/"}, {"c", "a/b/c/"}]
  defp path_segments(prefix) do
    prefix
    |> String.trim_trailing("/")
    |> String.split("/")
    |> Enum.reject(&(&1 == ""))
    |> Enum.reduce([], fn segment, acc ->
      parent =
        case acc do
          [] -> ""
          [{_, prev} | _] -> prev
        end

      [{segment, parent <> segment <> "/"} | acc]
    end)
    |> Enum.reverse()
  end

  defp display_folder_name(folder, prefix) do
    folder
    |> String.trim()
    |> String.replace_prefix(prefix, "")
    |> String.trim_trailing("/")
  end

  # Display just the file name: "a/b/file.txt" with prefix "a/b/" -> "file.txt"
  defp display_file_name(key, prefix) do
    String.replace_prefix(key, prefix, "")
  end

  defp format_size(bytes) when bytes < 1024, do: "#{bytes} B"
  defp format_size(bytes) when bytes < 1_048_576, do: "#{Float.round(bytes / 1024, 1)} KB"

  defp format_size(bytes) when bytes < 1_073_741_824,
    do: "#{Float.round(bytes / 1_048_576, 1)} MB"

  defp format_size(bytes), do: "#{Float.round(bytes / 1_073_741_824, 1)} GB"
end
