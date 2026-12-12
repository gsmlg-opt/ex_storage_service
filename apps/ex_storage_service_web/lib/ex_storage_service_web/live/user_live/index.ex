defmodule ExStorageServiceWeb.UserLive.Index do
  use ExStorageServiceWeb, :live_view

  alias ExStorageService.IAM.AccessKey
  alias ExStorageService.IAM.Audit
  alias ExStorageService.IAM.User
  alias ExStorageServiceWeb.AdminGrid

  @columns [
    AdminGrid.name_column(),
    AdminGrid.id_column(),
    %{
      id: "status",
      field: "status",
      label: "Status",
      valueType: "enum",
      width: 132,
      filter: %{
        operators: ["eq"],
        presentation: "radio",
        options: [
          %{value: "active", label: "Active"},
          %{value: "suspended", label: "Suspended"}
        ]
      },
      sort: %{},
      renderer: "userStatus"
    },
    %{
      id: "key_count",
      field: "key_count",
      label: "Keys",
      valueType: "number",
      width: 108,
      align: "right",
      filter: %{operators: ["eq", "gte", "lte"]},
      sort: %{}
    }
  ]

  @row_actions [
    %{name: "open", label: "Open user", description: "View user details", icon: "open"},
    %{
      name: "status",
      label: "Change status",
      description: "Suspend or activate this user",
      icon: "status"
    },
    %{
      name: "delete",
      label: "Delete user",
      description: "Permanently delete this user",
      icon: "delete",
      danger: true
    }
  ]

  @impl true
  def mount(_params, _session, socket) do
    socket =
      socket
      |> assign(:page_title, "Users")
      |> AdminGrid.init()
      |> assign(columns: @columns, row_actions: @row_actions)
      |> assign(:new_user_name, "")
      |> assign(:create_error, nil)
      |> assign(:show_create_modal, false)
      |> assign(
        show_confirm_modal: false,
        confirm_title: "",
        confirm_message: "",
        confirm_event: "",
        confirm_params: %{},
        confirm_label: "Confirm",
        confirm_style: "error"
      )

    {:ok, socket}
  end

  @impl true
  def handle_params(_params, _url, socket) do
    {:noreply, load_users(socket)}
  end

  @impl true
  def handle_event(
        "user_grid",
        %{"id" => "users-grid", "type" => "toolbar", "value" => %{"action" => "create"}},
        socket
      ) do
    open_create_modal(socket)
  end

  def handle_event(
        "user_grid",
        %{"id" => "users-grid", "type" => "row", "value" => %{"action" => action, "rowId" => id}},
        socket
      ) do
    case {action, Enum.find(socket.assigns.grid_rows, &(&1.id == id))} do
      {"open", %{href: href}} ->
        {:noreply, push_navigate(socket, to: href)}

      {"delete", %{} = user} ->
        open_confirmation(socket, "delete", user)

      {"status", %{status: "active"} = user} ->
        open_confirmation(socket, "suspend", user)

      {"status", %{id: user_id, status: "suspended"}} ->
        activate_user(socket, user_id)

      _ ->
        {:noreply, socket}
    end
  end

  def handle_event("user_grid", %{"id" => "users-grid"} = event, socket) do
    AdminGrid.handle_event(socket, event, &load_users/1)
  end

  def handle_event("user_grid", _event, socket), do: {:noreply, socket}

  def handle_event("close_create_modal", _params, socket) do
    {:noreply, assign(socket, show_create_modal: false, create_error: nil)}
  end

  def handle_event("create_user", %{"name" => name}, socket) do
    name = String.trim(name)

    if name == "" do
      {:noreply, assign(socket, :create_error, "User name cannot be empty")}
    else
      case User.create_user(name) do
        {:ok, user} ->
          Audit.log_event("root", :create_user, user.id, %{name: user.name})

          socket =
            socket
            |> put_flash(:info, "User #{user.name} created (ID: #{user.id})")
            |> assign(:new_user_name, "")
            |> assign(:create_error, nil)
            |> assign(:show_create_modal, false)
            |> load_users()

          {:noreply, socket}

        {:error, reason} ->
          {:noreply, assign(socket, :create_error, "Failed to create user: #{inspect(reason)}")}
      end
    end
  end

  def handle_event("close_confirm_modal", _params, socket) do
    {:noreply, assign(socket, show_confirm_modal: false)}
  end

  def handle_event("confirm_suspend_user", %{"id" => user_id}, socket) do
    case User.suspend_user(user_id) do
      {:ok, _} ->
        Audit.log_event("root", :suspend_user, user_id)

        {:noreply,
         socket
         |> assign(show_confirm_modal: false)
         |> put_flash(:info, "User suspended")
         |> load_users()}

      {:error, reason} ->
        {:noreply,
         socket
         |> assign(show_confirm_modal: false)
         |> put_flash(:error, "Failed: #{inspect(reason)}")}
    end
  end

  def handle_event("confirm_delete_user", %{"id" => user_id}, socket) do
    user_name =
      case User.get_user(user_id) do
        {:ok, user} -> user.name
        _ -> user_id
      end

    case User.delete_user(user_id) do
      :ok ->
        Audit.log_event("root", :delete_user, user_id, %{name: user_name})

        {:noreply,
         socket
         |> assign(show_confirm_modal: false)
         |> put_flash(:info, "User #{user_name} deleted")
         |> load_users()}

      {:error, reason} ->
        {:noreply,
         socket
         |> assign(show_confirm_modal: false)
         |> put_flash(:error, "Failed to delete user: #{inspect(reason)}")}
    end
  end

  @impl true
  def render(assigns) do
    ~H"""
    <div class="max-w-4xl mx-auto">
      <.header>
        Users
        <:subtitle>Manage IAM users</:subtitle>
      </.header>

      <%!-- Modal overlay --%>
      <div
        :if={@show_create_modal}
        id="create-user-overlay"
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
              <h2 id="create-user-title" class="text-lg font-semibold">Create New User</h2>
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
              id="create-user-form"
              phx-submit="create_user"
              class="flex flex-col gap-4"
            >
              <div class="form-group">
                <label for="user-name" class="form-label font-medium">User Name</label>
                <input
                  type="text"
                  name="name"
                  id="user-name"
                  value={@new_user_name}
                  placeholder="Enter user name"
                  class={"input w-full #{if @create_error, do: "input-error", else: "input-primary"}"}
                  autocomplete="off"
                  autofocus
                />
                <p :if={@create_error} class="mt-1 text-xs text-error">
                  {@create_error}
                </p>
              </div>

              <div class="flex justify-end gap-2">
                <button type="button" class="btn btn-ghost btn-sm" phx-click="close_create_modal">
                  Cancel
                </button>
                <button
                  type="submit"
                  id="create-user-submit"
                  class="btn btn-primary btn-sm"
                >
                  Create
                </button>
              </div>
            </form>
          </div>
        </div>
      </div>

      <AdminGrid.grid
        id="users-grid"
        event="user_grid"
        label="IAM users"
        columns={@columns}
        rows={@grid_rows}
        create_label="Create user"
        search_placeholder="Search users"
        empty_message="No users to display."
        row_actions={@row_actions}
        error={@grid_error}
      />

      <.confirm_modal
        show={@show_confirm_modal}
        title={@confirm_title}
        message={@confirm_message}
        confirm_event={@confirm_event}
        confirm_params={@confirm_params}
        confirm_label={@confirm_label}
        confirm_style={@confirm_style}
      />
    </div>
    """
  end

  defp open_create_modal(socket) do
    {:noreply, assign(socket, show_create_modal: true, new_user_name: "", create_error: nil)}
  end

  defp open_confirmation(socket, action, user) do
    {title, message, event, label, style} =
      case action do
        "suspend" ->
          {"Suspend User", "Suspend \"#{user.name}\"?", "confirm_suspend_user", "Suspend",
           "warning"}

        "delete" ->
          {"Delete User", "Permanently delete \"#{user.name}\"? This cannot be undone.",
           "confirm_delete_user", "Delete", "error"}
      end

    {:noreply,
     assign(socket,
       show_confirm_modal: true,
       confirm_title: title,
       confirm_message: message,
       confirm_event: event,
       confirm_params: %{"id" => user.id},
       confirm_label: label,
       confirm_style: style
     )}
  end

  defp activate_user(socket, user_id) do
    case User.activate_user(user_id) do
      {:ok, _} ->
        Audit.log_event("root", :activate_user, user_id)
        {:noreply, socket |> put_flash(:info, "User activated") |> load_users()}

      {:error, reason} ->
        {:noreply, put_flash(socket, :error, "Failed: #{inspect(reason)}")}
    end
  end

  defp load_users(socket) do
    case User.list_users() do
      {:ok, users} ->
        rows =
          Enum.map(users, fn user ->
            key_count =
              case AccessKey.list_user_keys(user.id) do
                {:ok, keys} -> length(keys)
                _ -> 0
              end

            %{
              id: user.id,
              name: user.name,
              href: ~p"/users/#{user.id}",
              status: Atom.to_string(user.status),
              key_count: key_count
            }
          end)

        AdminGrid.load(socket, rows)

      _ ->
        AdminGrid.error(socket, "Could not load users.")
    end
  end
end
