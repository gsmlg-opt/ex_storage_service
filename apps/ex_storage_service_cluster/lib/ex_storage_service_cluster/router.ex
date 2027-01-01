defmodule ExStorageServiceCluster.Router do
  @moduledoc """
  Private, content-hash-addressed blob routes.

  This listener must be bound to a trusted internal network and is never a
  public S3 endpoint.
  """

  use Plug.Router

  alias ExStorageServiceCluster.BlobHandler

  plug(:match)
  plug(:dispatch)

  @impl Plug
  def call(conn, opts) do
    conn
    |> Plug.Conn.put_private(:ess_router_options, opts)
    |> super(opts)
  end

  put "/internal/v1/blobs/:sha256" do
    BlobHandler.put(conn, sha256, router_options(conn))
  end

  put "/internal/v1/blobs/:sha256/repair" do
    opts = Keyword.put(router_options(conn), :repair_corrupt_blob, true)
    BlobHandler.put(conn, sha256, opts)
  end

  post "/internal/v1/blobs/:sha256/compose/:manifest" do
    opts = router_options(conn)

    if opts[:allow_compose],
      do: BlobHandler.compose(conn, sha256, manifest, opts),
      else: Plug.Conn.send_resp(conn, 404, "not found")
  end

  post "/internal/v1/mirror/inventory/:sha256" do
    opts = router_options(conn)

    if opts[:allow_inventory],
      do: BlobHandler.inventory(conn, sha256, opts),
      else: Plug.Conn.send_resp(conn, 404, "not found")
  end

  head "/internal/v1/blobs/:sha256" do
    BlobHandler.head(conn, sha256, router_options(conn))
  end

  get "/internal/v1/blobs/:sha256" do
    BlobHandler.get(conn, sha256, router_options(conn))
  end

  delete "/internal/v1/blobs/:sha256" do
    BlobHandler.delete(conn, sha256, router_options(conn))
  end

  head "/internal/v1/health" do
    BlobHandler.health(conn, router_options(conn))
  end

  match _ do
    Plug.Conn.send_resp(conn, 404, "not found")
  end

  defp router_options(conn), do: conn.private.ess_router_options
end
