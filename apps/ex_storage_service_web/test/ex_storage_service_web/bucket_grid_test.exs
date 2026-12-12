defmodule ExStorageServiceWeb.BucketGridTest do
  use ExStorageServiceWeb.ConnCase

  import Phoenix.LiveViewTest

  alias ExStorageService.Metadata

  setup %{conn: conn} do
    conn = conn |> post("/login", %{"username" => "admin", "password" => "admin"}) |> recycle()
    %{conn: conn}
  end

  test "row actions only navigate to known views of listed buckets", %{conn: conn} do
    name = "grid-target-#{System.unique_integer([:positive, :monotonic])}"
    assert :ok = Metadata.create_bucket(name)
    on_exit(fn -> Metadata.delete_bucket(name) end)

    for {action, suffix} <- [{"open", ""}, {"files", "/files"}, {"settings", "/settings"}] do
      {:ok, view, _html} = live(conn, "/buckets")

      for {target, command} <- [{"missing-bucket", action}, {name, "unknown"}, {name, action}] do
        render_hook(view, "bucket_grid", %{
          "id" => "buckets-grid",
          "type" => "row",
          "value" => %{"rowId" => target, "action" => command, "href" => "/users"}
        })
      end

      assert_redirect(view, "/buckets/#{name}#{suffix}")
    end
  end

  test "creating a bucket publishes public rows to the active grid request", %{conn: conn} do
    suffix = System.unique_integer([:positive, :monotonic])
    existing = "grid-existing-#{suffix}"
    added = "grid-added-#{suffix}"
    assert :ok = Metadata.create_bucket(existing)

    on_exit(fn ->
      Metadata.delete_bucket(added)
      Metadata.delete_bucket(existing)
    end)

    assert {:ok, %{generation: generation}} = Metadata.get_bucket(existing)
    assert is_binary(generation)

    {:ok, view, html} = live(conn, "/buckets")

    [snapshot] =
      html
      |> LazyHTML.from_document()
      |> LazyHTML.query("#buckets-grid")
      |> LazyHTML.attribute("data-initial")

    assert %{
             "rowId" => "name",
             "selectable" => true,
             "defaultView" => %{"fontSize" => 13, "density" => "compact"},
             "defaultQuery" => %{
               "pageSize" => 10,
               "sorting" => [%{"columnId" => "name", "direction" => "asc"}]
             },
             "pageSizes" => [10, 20, 50],
             "toolbarActions" => [
               %{"name" => "clear_selection", "requiresSelection" => true},
               %{"name" => "create", "primary" => true}
             ],
             "rowActions" => [%{"name" => "open"}, %{"name" => "files"}, %{"name" => "settings"}],
             "columns" => [
               %{"field" => "name", "renderer" => "resourceLink"},
               %{"field" => "created", "filter" => %{"presentation" => "date-time-picker"}}
             ],
             "rows" => initial_rows
           } = JSON.decode!(snapshot)

    existing_href = "/buckets/#{existing}"
    initial_row = Enum.find(initial_rows, &(&1["name"] == existing))
    assert %{"name" => ^existing, "href" => ^existing_href, "created" => created} = initial_row
    assert {:ok, _, 0} = DateTime.from_iso8601(created)
    assert map_size(initial_row) == 3
    refute snapshot =~ generation

    instance = "bucket-browser-#{suffix}"

    render_hook(view, "bucket_grid", %{
      "id" => "buckets-grid",
      "instanceId" => instance,
      "requestId" => 1,
      "type" => "sync",
      "value" => nil
    })

    assert_push_event(view, "data_grid.update", %{
      id: "buckets-grid",
      instanceId: ^instance,
      requestId: 1,
      revision: initial_revision,
      props: %{loading: false}
    })

    render_hook(view, "bucket_grid", %{
      "id" => "buckets-grid",
      "instanceId" => instance,
      "requestId" => 2,
      "type" => "query",
      "value" => %{"keyword" => "grid", "page" => 0, "pageSize" => 10}
    })

    render_hook(view, "bucket_grid", %{
      "id" => "buckets-grid",
      "instanceId" => instance,
      "requestId" => 2,
      "type" => "toolbar",
      "value" => %{"action" => "create"}
    })

    assert has_element?(view, "#create-bucket-form")
    view |> form("#create-bucket-form", %{"name" => added}) |> render_submit()

    assert_push_event(view, "data_grid.update", %{
      id: "buckets-grid",
      instanceId: ^instance,
      requestId: 2,
      revision: updated_revision,
      props: %{loading: false, rows: updated_rows}
    })

    assert updated_revision > initial_revision
    added_href = "/buckets/#{added}"
    added_row = Enum.find(updated_rows, &(&1.name == added))
    assert %{name: ^added, href: ^added_href, created: created} = added_row
    assert {:ok, _, 0} = DateTime.from_iso8601(created)
    assert map_size(added_row) == 3
    assert Enum.any?(updated_rows, &(&1.href == existing_href))
    assert :ok = Metadata.head_bucket(added)
  end
end
