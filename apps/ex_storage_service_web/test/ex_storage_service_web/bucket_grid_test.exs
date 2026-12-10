defmodule ExStorageServiceWeb.BucketGridTest do
  use ExStorageServiceWeb.ConnCase

  import Phoenix.LiveViewTest

  alias ExStorageService.Metadata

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

    conn =
      conn
      |> post("/login", %{"username" => "admin", "password" => "admin"})
      |> recycle()

    {:ok, view, html} = live(conn, "/buckets")

    [snapshot] =
      html
      |> LazyHTML.from_document()
      |> LazyHTML.query("#buckets-grid")
      |> LazyHTML.attribute("data-initial")

    assert %{
             "rowId" => "name",
             "columns" => [
               %{"field" => "name", "renderer" => "bucketLink"},
               %{"field" => "created"}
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

    view |> element("#open-create-bucket-btn") |> render_click()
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
