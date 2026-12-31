defmodule ExStorageServiceS3.HealthTest do
  use ExUnit.Case, async: false
  import Plug.Test

  alias ExStorageServiceS3.Router

  defmodule MirrorStub do
    use GenServer

    def start_link(response) do
      GenServer.start_link(__MODULE__, response, name: Concord.Engine.Mirror.Coordinator)
    end

    @impl true
    def init(response), do: {:ok, response}

    @impl true
    def handle_call({{:routing_status, queued}, deadline}, _from, response)
        when is_integer(queued) and is_list(deadline),
        do: {:reply, response, response}
  end

  setup do
    health = Application.get_env(:ex_storage_service_s3, :health_options)
    status = Application.get_env(:ex_storage_service_s3, :status_options)
    auth = Application.get_env(:ex_storage_service, :s3_auth_enabled)

    Application.put_env(:ex_storage_service, :s3_auth_enabled, true)

    on_exit(fn ->
      restore_env(:ex_storage_service_s3, :health_options, health)
      restore_env(:ex_storage_service_s3, :status_options, status)
      restore_env(:ex_storage_service, :s3_auth_enabled, auth)
    end)

    :ok
  end

  test "legacy health remains unauthenticated liveness" do
    conn = request("/health")

    assert conn.status == 200
    assert JSON.decode!(conn.resp_body) == %{"status" => "ok"}
  end

  test "a routing timeout rejects a PUT with a bounded reason and the S3 error contract" do
    mirror({:error, :timeout})
    conn = Router.call(conn(:put, "/bucket/object", "payload"), Router.init([]))
    assert conn.status == 503
    assert conn.halted
    assert Plug.Conn.get_resp_header(conn, "x-ess-mirror-reason") == ["metadata_timeout"]
    assert [_] = Plug.Conn.get_resp_header(conn, "x-amz-request-id")
    assert conn.resp_body =~ "<Code>ServiceUnavailable</Code>"
    refute conn.resp_body =~ "Mirror is recovering"
    assert request("/health").status == 200
  end

  test "a fenced HEAD is bodyless and cannot disclose a peer identity" do
    mirror({:ok, %{state: :recovering, armed: false, peer_armed: true, leader: :hidden@peer}})
    conn = Router.call(conn(:head, "/bucket/object"), Router.init([]))
    assert conn.status == 503
    assert conn.resp_body == ""
    assert Plug.Conn.get_resp_header(conn, "x-ess-mirror-reason") == ["mirror_unarmed"]
    refute inspect(conn.resp_headers) =~ "hidden"
  end

  test "readiness returns 200 only when metadata and data are ready" do
    ready = fn _opts -> {:ok, %{}} end

    Application.put_env(:ex_storage_service_s3, :health_options,
      metadata_checker: ready,
      data_checker: ready
    )

    conn = request("/health/ready")
    assert conn.status == 200
    assert %{"status" => "ready"} = JSON.decode!(conn.resp_body)

    Application.put_env(:ex_storage_service_s3, :health_options,
      metadata_checker: ready,
      data_checker: fn _opts -> {:error, :insufficient_healthy_nodes} end
    )

    conn = request("/health/ready")
    assert conn.status == 503

    assert %{
             "status" => "not_ready",
             "checks" => %{"data" => %{"reason" => "insufficient_healthy_nodes"}}
           } = JSON.decode!(conn.resp_body)
  end

  test "status is public and sanitizes provider output" do
    Application.put_env(:ex_storage_service_s3, :status_options,
      provider: fn ->
        {:ok,
         %{
           complete: true,
           desired_replicas: 2,
           actual_replicas: 2,
           repair_backlog: %{pending: 0},
           internal_secret: "hidden"
         }}
      end
    )

    conn = request("/health/status")
    body = JSON.decode!(conn.resp_body)

    assert conn.status == 200
    assert body["status"] == "ok"
    assert body["desired_replicas"] == 2
    refute Map.has_key?(body, "internal_secret")
  end

  test "mutating health-prefixed routes are not authentication bypasses" do
    conn =
      :post
      |> conn("/health/cloud_cache", "{}")
      |> Plug.Conn.put_req_header("content-type", "application/json")
      |> Router.call(Router.init([]))

    assert conn.status == 403
  end

  defp mirror(response) do
    previous = Application.get_env(:concord, :mirror)
    on_exit(fn -> restore_env(:concord, :mirror, previous) end)
    start_supervised!({MirrorStub, response})
    Application.put_env(:concord, :mirror, true)
  end

  defp request(path) do
    :get
    |> conn(path)
    |> Router.call(Router.init([]))
  end

  defp restore_env(app, key, nil), do: Application.delete_env(app, key)
  defp restore_env(app, key, value), do: Application.put_env(app, key, value)
end
