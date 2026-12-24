defmodule ExStorageServiceWeb.IAMGridTest do
  use ExStorageServiceWeb.ConnCase

  import Phoenix.LiveViewTest

  alias ExStorageService.IAM.AccessKey
  alias ExStorageService.IAM.Policy
  alias ExStorageService.IAM.User

  setup %{conn: conn} do
    conn = conn |> post("/login", %{"username" => "admin", "password" => "admin"}) |> recycle()
    %{conn: conn}
  end

  test "user detail icon buttons stay outside hidden tooltip surfaces", %{conn: conn} do
    user = create_user()
    assert {:ok, %{access_key_id: key_id}} = AccessKey.create_access_key(user.id)
    on_exit(fn -> AccessKey.delete_key(key_id) end)
    assert {:ok, policy} = Policy.create_policy(unique_name(), Policy.read_only_statements())
    on_exit(fn -> Policy.delete_policy(policy.id) end)
    assert :ok = Policy.attach_policy(user.id, policy.id)
    on_exit(fn -> Policy.detach_policy(user.id, policy.id) end)

    {:ok, view, _} = live(conn, "/users/#{user.id}")
    refute has_element?(view, ".tooltip button")

    for {action, icon} <- [{"Deactivate", "disable"}, {"Delete", "trash"}, {"Detach", "link-off"}] do
      assert has_element?(
               view,
               "button[aria-label='#{action}'][interestfor] svg[data-icon='ui:#{icon}']"
             )
    end

    view |> element("button[aria-label=Deactivate]") |> render_click()

    assert has_element?(
             view,
             "button[aria-label=Activate][interestfor] svg[data-icon='ui:enable']"
           )
  end

  test "users expose only list fields and republish rows after refresh and creation", %{
    conn: conn
  } do
    user = create_user()
    assert {:ok, %{access_key_id: key_id}} = AccessKey.create_access_key(user.id)
    on_exit(fn -> AccessKey.delete_key(key_id) end)

    {:ok, view, html} = live(conn, "/users")

    assert %{"rowId" => "id", "rows" => rows} = snapshot(html, "users-grid")

    assert Enum.find(rows, &(&1["id"] == user.id)) == %{
             "id" => user.id,
             "name" => user.name,
             "href" => "/users/#{user.id}",
             "status" => "active",
             "key_count" => 1
           }

    grid_event(view, "user_grid", "users-grid", 1, "sync")
    {initial_revision, _rows} = pushed_rows(view, "users-grid", 1)

    added = create_user()
    grid_event(view, "user_grid", "users-grid", 2, "refresh")
    {refreshed_revision, rows} = pushed_rows(view, "users-grid", 2)
    assert refreshed_revision > initial_revision
    assert Enum.any?(rows, &(&1.id == added.id))

    name = unique_name()

    on_exit(fn ->
      {:ok, users} = User.list_users()
      for user <- users, user.name == name, do: User.delete_user(user.id)
    end)

    grid_event(view, "user_grid", "users-grid", 3, "query", %{"keyword" => name})
    grid_event(view, "user_grid", "users-grid", 3, "toolbar", %{"action" => "create"})
    assert has_element?(view, "#create-user-form")
    view |> form("#create-user-form", %{"name" => name}) |> render_submit()

    {created_revision, rows} = pushed_rows(view, "users-grid", 3)
    assert created_revision > refreshed_revision
    assert %{name: ^name, status: "active", key_count: 0} = Enum.find(rows, &(&1.name == name))
  end

  test "user row actions require a list row and preserve status and deletion confirmation", %{
    conn: conn
  } do
    user = create_user()
    {:ok, view, _html} = live(conn, "/users")

    row_action(view, "user_grid", "policies-grid", user.id, "delete")
    row_action(view, "user_grid", "users-grid", "missing-user", "delete")
    refute has_element?(view, "#confirm-modal-overlay")

    row_action(view, "user_grid", "users-grid", user.id, "status")
    assert has_element?(view, "#confirm-modal-overlay h2", "Suspend User")
    assert has_element?(view, "#confirm-modal-overlay p", user.name)
    assert {:ok, %{status: :active}} = User.get_user(user.id)
    view |> element("#confirm-modal-overlay [phx-click='confirm_suspend_user']") |> render_click()
    assert {:ok, %{status: :suspended}} = User.get_user(user.id)

    row_action(view, "user_grid", "users-grid", user.id, "status")
    refute has_element?(view, "#confirm-modal-overlay")
    assert {:ok, %{status: :active}} = User.get_user(user.id)

    row_action(view, "user_grid", "users-grid", user.id, "delete")
    assert has_element?(view, "#confirm-modal-overlay h2", "Delete User")
    assert has_element?(view, "#confirm-modal-overlay p", user.name)
    assert {:ok, _user} = User.get_user(user.id)
    view |> element("#confirm-modal-overlay [phx-click='confirm_delete_user']") |> render_click()
    assert {:error, :not_found} = User.get_user(user.id)
  end

  test "selection follows current rows across refresh and can be cleared across pages", %{
    conn: conn
  } do
    first = create_user()
    second = create_user()
    first_id = first.id
    second_id = second.id
    {:ok, view, _html} = live(conn, "/users")
    grid_event(view, "user_grid", "users-grid", 1, "sync")
    pushed_rows(view, "users-grid", 1)

    grid_event(view, "user_grid", "users-grid", 2, "selection", %{
      "rowIds" => [first_id, second_id, first_id, "unknown"]
    })

    assert_push_event(view, "data_grid.update", %{
      requestId: 2,
      props: %{selection: %{rowIds: [^first_id, ^second_id]}}
    })

    assert :ok = User.delete_user(first_id)
    grid_event(view, "user_grid", "users-grid", 3, "refresh")

    assert_push_event(view, "data_grid.update", %{
      requestId: 2,
      props: %{selection: %{rowIds: [^second_id]}}
    })

    pushed_rows(view, "users-grid", 3)

    grid_event(view, "user_grid", "users-grid", 3, "toolbar", %{"action" => "clear_selection"})

    assert_push_event(view, "data_grid.update", %{
      requestId: 2,
      props: %{selection: %{rowIds: []}}
    })
  end

  test "policies expose counts and timestamps and preserve create, delete and open actions", %{
    conn: conn
  } do
    assert {:ok, policy} = Policy.create_policy(unique_name(), Policy.read_only_statements())
    on_exit(fn -> Policy.delete_policy(policy.id) end)

    {:ok, view, html} = live(conn, "/policies")

    assert %{"rowId" => "id", "rows" => rows} = snapshot(html, "policies-grid")

    assert {:ok, created_at, 0} = DateTime.from_iso8601(policy.created_at)
    grid_time = created_at |> DateTime.truncate(:millisecond) |> DateTime.to_iso8601()

    assert Enum.find(rows, &(&1["id"] == policy.id)) == %{
             "id" => policy.id,
             "name" => policy.name,
             "href" => "/policies/#{policy.id}",
             "statement_count" => length(policy.statements),
             "created_at" => grid_time
           }

    name = unique_name()

    on_exit(fn ->
      {:ok, policies} = Policy.list_policies()
      for policy <- policies, policy.name == name, do: Policy.delete_policy(policy.id)
    end)

    grid_event(view, "policy_grid", "policies-grid", 1, "sync")
    {initial_revision, _rows} = pushed_rows(view, "policies-grid", 1)

    grid_event(view, "policy_grid", "policies-grid", 1, "toolbar", %{"action" => "create"})
    assert has_element?(view, "#create-policy-form")

    view
    |> form("#create-policy-form", %{"name" => name, "template" => "ReadWrite"})
    |> render_submit()

    {created_revision, rows} = pushed_rows(view, "policies-grid", 1)
    assert created_revision > initial_revision

    assert %{id: created_id, name: ^name, statement_count: count} =
             Enum.find(rows, &(&1.name == name))

    assert count == length(Policy.read_write_statements())

    row_action(view, "policy_grid", "policies-grid", policy.id, "delete")
    assert has_element?(view, "#confirm-modal-overlay h2", "Delete Policy")
    assert has_element?(view, "#confirm-modal-overlay p", policy.name)
    assert {:ok, _policy} = Policy.get_policy(policy.id)

    view
    |> element("#confirm-modal-overlay [phx-click='confirm_delete_policy']")
    |> render_click()

    assert {:error, :not_found} = Policy.get_policy(policy.id)

    grid_event(view, "policy_grid", "policies-grid", 1, "row", %{
      "action" => "open",
      "rowId" => created_id,
      "href" => "/users"
    })

    assert_redirect(view, "/policies/#{created_id}")
  end

  defp create_user do
    assert {:ok, user} = User.create_user(unique_name())
    on_exit(fn -> User.delete_user(user.id) end)
    user
  end

  defp unique_name, do: "iam-grid-#{System.unique_integer([:positive, :monotonic])}"

  defp snapshot(html, id) do
    [initial] =
      html
      |> LazyHTML.from_document()
      |> LazyHTML.query("##{id}")
      |> LazyHTML.attribute("data-initial")

    JSON.decode!(initial)
  end

  defp grid_event(view, event, id, request_id, type, value \\ nil) do
    render_hook(view, event, %{
      "id" => id,
      "instanceId" => "iam-grid-browser",
      "requestId" => request_id,
      "type" => type,
      "value" => value
    })
  end

  defp row_action(view, event, id, row_id, action) do
    grid_event(view, event, id, 1, "row", %{"action" => action, "rowId" => row_id})
  end

  defp pushed_rows(view, id, request_id) do
    assert_push_event(view, "data_grid.update", %{
      id: ^id,
      instanceId: "iam-grid-browser",
      requestId: ^request_id,
      revision: revision,
      props: %{loading: false, rows: rows}
    })

    {revision, rows}
  end
end
