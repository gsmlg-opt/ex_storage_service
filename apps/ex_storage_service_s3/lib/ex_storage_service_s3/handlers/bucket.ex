defmodule ExStorageServiceS3.Handlers.Bucket do
  @moduledoc false

  import Plug.Conn
  require Logger
  import ExStorageServiceS3.Handlers.Shared
  alias ExStorageServiceS3.XML
  alias ExStorageService.BucketValidator
  alias ExStorageService.Metadata
  alias ExStorageService.Storage.Engine

  def list_buckets(conn) do
    request_id = request_id(conn)

    with {:ok, buckets} <- Metadata.list_buckets(),
         {:ok, visible} <- visible_buckets(conn.assigns[:bucket_filter], buckets) do
      xml_response(conn, 200, XML.list_buckets_response(visible), request_id)
    else
      {:error, :access_denied} ->
        error_response(conn, "AccessDenied", "Access Denied", "/", request_id)

      {:error, reason} ->
        error_response(conn, "InternalError", inspect(reason), "/", request_id)
    end
  end

  defp visible_buckets(nil, buckets), do: {:ok, buckets}

  defp visible_buckets(filter, buckets) do
    case Enum.filter(buckets, &filter.(&1.name)) do
      [] -> {:error, :access_denied}
      visible -> {:ok, visible}
    end
  end

  def create_bucket(conn, bucket) do
    request_id = request_id(conn)

    with :ok <- BucketValidator.validate(bucket) do
      case Metadata.head_bucket(bucket) do
        :ok ->
          error_response(
            conn,
            "BucketAlreadyOwnedByYou",
            "Your previous request to create the named bucket succeeded.",
            "/#{bucket}",
            request_id
          )

        {:error, :not_found} ->
          with :ok <- Engine.ensure_bucket_dirs(bucket),
               :ok <- Metadata.create_bucket(bucket) do
            conn
            |> put_s3_headers(request_id)
            |> put_resp_header("location", "/#{bucket}")
            |> send_resp(200, "")
          else
            {:error, reason} ->
              error_response(conn, "InternalError", inspect(reason), "/#{bucket}", request_id)
          end

        {:error, reason} ->
          error_response(conn, "InternalError", inspect(reason), "/#{bucket}", request_id)
      end
    else
      {:error, msg} ->
        error_response(conn, "InvalidBucketName", msg, "/#{bucket}", request_id)
    end
  end

  def delete_bucket(conn, bucket, opts \\ []) do
    request_id = request_id(conn)
    delete = Keyword.get(opts, :delete_bucket, &Metadata.delete_bucket/1)

    case delete.(bucket) do
      :ok ->
        conn |> put_s3_headers(request_id) |> send_resp(204, "")

      {:error, :not_found} ->
        error_response(
          conn,
          "NoSuchBucket",
          "The specified bucket does not exist.",
          "/#{bucket}",
          request_id
        )

      {:error, :bucket_not_empty} ->
        error_response(
          conn,
          "BucketNotEmpty",
          "Remove all objects, versions, delete markers and incomplete uploads before deleting this bucket.",
          "/#{bucket}",
          request_id
        )

      {:error, reason} ->
        storage_error_response(conn, reason, "/#{bucket}", request_id)
    end
  end

  def head_bucket(conn, bucket) do
    request_id = request_id(conn)

    case Metadata.head_bucket(bucket) do
      :ok ->
        conn
        |> put_s3_headers(request_id)
        |> send_resp(200, "")

      {:error, :not_found} ->
        conn
        |> put_s3_headers(request_id)
        |> send_resp(404, "")

      {:error, _reason} ->
        conn
        |> put_s3_headers(request_id)
        |> send_resp(500, "")
    end
  end
end
