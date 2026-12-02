defmodule ExStorageServiceWeb.MirrorLiveTest do
  use ExStorageServiceWeb.ConnCase

  import Phoenix.LiveViewTest

  alias ExStorageServiceWeb.MirrorLive
  alias Phoenix.LiveView.Socket

  @observed_at ~U[2026-12-02 03:00:00Z]
  @local :"ess-a@127.0.0.1"
  @peer :"ess-b@127.0.0.1"
  @local_status %{
    node: @local,
    peer: @peer,
    state: :mirrored,
    leader: @local,
    index: 41,
    armed: true,
    peer_armed: true
  }
  @peer_status %{@local_status | node: @peer, peer: @local}
  @snapshot %{
    mode: :mirror,
    cluster_name: "storage-mirror",
    members: [%{id: "a", endpoint: @local}, %{id: "b", endpoint: @peer}],
    local: @local_status,
    peer: %{reachability: :reachable, status: @peer_status},
    index_gap: 0,
    observed_at: @observed_at
  }

  test "requires an authenticated admin session", %{conn: conn} do
    set_mode(:mirror)
    assert redirected_to(get(conn, "/mirror")) == "/login"
  end

  test "exposes the mirror page and the dashboard entry in mirror mode", %{conn: conn} do
    set_mode(:mirror)
    conn = login(conn)

    dashboard = get(conn, "/dashboard") |> html_response(200)
    assert text(dashboard, "#mirror-overview-link") == "View mirror status"
    assert dashboard =~ "Background replication jobs by status"
    refute dashboard =~ "Health Snapshot"

    mirror = get(conn, "/mirror") |> html_response(200)
    assert text(mirror, "h1") == "Mirror Status"
    assert text(mirror, "#mirror-mode") == "Mirror"
    assert text(mirror, ~s(a[href="/mirror"][aria-current="page"])) == "Mirror Status"
  end

  test "hides the mirror entry and redirects its route in standalone mode", %{conn: conn} do
    set_mode(:standalone)
    conn = login(conn)

    dashboard = get(conn, "/dashboard") |> html_response(200)
    refute dashboard =~ ~s(href="/mirror")
    assert redirected_to(get(conn, "/mirror")) == "/dashboard"
  end

  test "displays both samples and a measured difference of zero" do
    html = new_socket() |> receive_snapshot(@snapshot) |> render_readings()

    assert html =~ ~s(data-freshness="current")
    assert text(html, "#mirror-members") =~ "ess-a@127.0.0.1"
    assert text(html, "#mirror-members") =~ "ess-b@127.0.0.1"
    assert text(html, "#mirror-local-node") == to_string(@local)
    assert text(html, "#mirror-owner") == to_string(@local)
    assert text(html, "#mirror-state") == "Mirrored"
    assert html =~ "badge-success"
    assert text(html, "#mirror-peer-reachability") == "Reachable"
    assert text(html, "#mirror-local-index") == "41"
    assert text(html, "#mirror-peer-index") == "41"
    assert text(html, "#mirror-index-gap") == "0"
    assert text(html, "#mirror-local-armed") == "Yes"
    assert text(html, "#mirror-peer-armed") == "Yes"
    assert html =~ ~s(datetime="2026-12-02T03:00:00Z")
  end

  test "distinguishes an unreachable peer and never keeps its previous index" do
    degraded = %{
      @snapshot
      | local: %{@local_status | state: :degraded, peer_armed: nil},
        peer: %{reachability: :unreachable, status: nil},
        index_gap: nil
    }

    socket = new_socket() |> receive_snapshot(@snapshot)
    html = socket |> receive_snapshot(degraded) |> render_readings()

    assert text(html, "#mirror-state") == "Degraded"
    assert text(html, "#mirror-peer-reachability") == "Unreachable"
    assert text(html, "#mirror-peer-index") == "Unknown"
    assert text(html, "#mirror-index-gap") == "Unknown"
    assert text(html, "#mirror-peer-armed") == "Unknown"

    html = socket |> receive_snapshot(%{degraded | local: @local_status}) |> render_readings()
    refute html =~ "badge-success"
    assert text(html, "#mirror-peer-reachability") == "Unreachable"
  end

  test "does not label the mirror healthy when the member observations disagree on owner" do
    disagreement = %{
      @snapshot
      | peer: %{reachability: :reachable, status: %{@peer_status | leader: @peer}}
    }

    html = new_socket() |> receive_snapshot(disagreement) |> render_readings()

    assert text(html, "#mirror-state") == "Mirrored"
    assert text(html, "#mirror-owner") == to_string(@local)
    assert text(html, "#mirror-peer-owner") == to_string(@peer)
    assert html =~ "Members reported different metadata owners."
    refute html =~ "badge-success"
  end

  test "displays unavailable before a successful sample and stale after a failed refresh" do
    socket = new_socket()
    html = socket |> fail_refresh() |> render_readings()
    assert html =~ ~s(data-freshness="unavailable")
    assert text(html, "#mirror-state") == "Unknown"
    assert text(html, "#mirror-peer-reachability") == "Unknown"
    refute html =~ ~s(datetime=)

    html = socket |> receive_snapshot(@snapshot) |> fail_refresh() |> render_readings()
    assert html =~ ~s(data-freshness="stale")
    assert html =~ "Local readings are from the last successful update."
    assert html =~ ~s(datetime="2026-12-02T03:00:00Z")
    assert text(html, "#mirror-local-index") == "41"
    assert text(html, "#mirror-peer-index") == "Unknown"
    assert text(html, "#mirror-peer-reachability") == "Unknown"
    refute html =~ "badge-success"
  end

  test "shows recovery even when the reachable peer has no current Concord sample" do
    recovering = %{
      @snapshot
      | local: %{@local_status | state: :recovering, armed: false, peer_armed: nil},
        peer: %{reachability: :reachable, status: nil},
        index_gap: nil
    }

    html = new_socket() |> receive_snapshot(recovering) |> render_readings()

    assert text(html, "#mirror-state") == "Recovering"
    assert text(html, "#mirror-local-armed") == "No"
    assert text(html, "#mirror-peer-reachability") == "Reachable"
    assert text(html, "#mirror-peer-state") == "Unknown"
    assert text(html, "#mirror-index-gap") == "Unknown"
  end

  defp set_mode(mode) do
    original = Application.fetch_env!(:ex_storage_service, :instance_config)
    Application.put_env(:ex_storage_service, :instance_config, Keyword.put(original, :mode, mode))
    on_exit(fn -> Application.put_env(:ex_storage_service, :instance_config, original) end)
  end

  defp login(conn) do
    conn
    |> post("/login", %{"username" => "admin", "password" => "admin"})
    |> recycle()
  end

  defp new_socket do
    set_mode(:mirror)
    {:ok, socket} = MirrorLive.mount(%{}, %{}, %Socket{})
    socket
  end

  defp receive_snapshot(socket, snapshot) do
    {:noreply, socket} = MirrorLive.handle_async(:mirror_status, {:ok, {:ok, snapshot}}, socket)
    socket
  end

  defp fail_refresh(socket) do
    {:noreply, socket} =
      MirrorLive.handle_async(:mirror_status, {:ok, {:error, :unavailable}}, socket)

    socket
  end

  defp render_readings(socket), do: render_component(&MirrorLive.render/1, socket.assigns)

  defp text(html, selector) do
    html
    |> LazyHTML.from_document()
    |> LazyHTML.query(selector)
    |> LazyHTML.text()
    |> String.trim()
  end
end
