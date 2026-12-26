defmodule ExStorageServiceS3.MultipartResponse do
  @moduledoc false

  import Plug.Conn
  alias ExStorageService.Context
  alias ExStorageService.Storage.Versioning
  alias ExStorageServiceS3.Handlers.Shared
  alias ExStorageServiceS3.{MultipartChecksums, XML}

  # CompleteMultipartUpload permits whitespace while S3 finishes the work.
  # Only start a response early if no result-dependent headers are needed.
  # Keep all socket access in the connection owner.
  def run(conn, upload, request_id, complete) do
    if progress_allowed?(conn, upload) do
      await(conn, request_id, fn -> complete.(:disabled) end)
    else
      respond(conn, request_id, complete.(nil))
    end
  end

  defp progress_allowed?(conn, upload) do
    upload.status != :completed and
      is_nil(get_in(upload, [:attributes, :checksum_algorithm])) and
      not Enum.any?(conn.req_headers, fn {key, _} ->
        key in ["if-match", "if-none-match", "x-amz-sdk-checksum-algorithm"] or
          String.starts_with?(key, "x-amz-checksum-")
      end) and
      match?({:ok, %{config: %{mode: :mirror}}}, Context.default()) and
      Versioning.fetch_versioning(upload.bucket) == {:ok, :disabled}
  end

  @doc false
  def await(conn, request_id, complete, interval \\ 15_000) do
    task = Task.async(complete)
    wait(conn, request_id, task, interval)
  end

  defp wait(conn, request_id, task, interval) do
    case Task.yield(task, interval) do
      {:ok, result} ->
        respond(conn, request_id, result)

      nil ->
        conn = start_progress(conn, request_id)

        case chunk(conn, " ") do
          {:ok, conn} ->
            wait(conn, request_id, task, interval)

          {:error, _} ->
            # Do not interrupt an in-flight durable commit at disconnect.
            Task.await(task, :infinity)
            put_private(conn, :ess_transfer_result, :error)
        end
    end
  end

  defp start_progress(%{state: :chunked} = conn, _request_id), do: conn

  defp start_progress(conn, request_id) do
    conn
    |> Shared.put_s3_headers(request_id)
    |> put_resp_header("content-type", "application/xml")
    |> send_chunked(200)
  end

  defp respond(
         %{state: :chunked} = conn,
         _id,
         {:ok, %{version_id: "null", versioning_state: :disabled}, checksums, nil, body}
       )
       when map_size(checksums) == 0,
       do: finish(conn, body)

  defp respond(%{state: :chunked} = conn, id, {:ok, _, _, _, _}) do
    # A concurrent completion may win with a versioned result. A replay can
    # return the correct headers, which cannot be added to this response.
    {code, message} = Shared.storage_error(:multipart_completion_conflict)
    respond(conn, id, {:error, code, message})
  end

  defp respond(%{state: :chunked} = conn, id, {:error, code, message}) do
    ExStorageService.Telemetry.s3_error(code)

    conn
    |> put_private(:ess_transfer_result, :error)
    |> finish(XML.error_response(code, message, conn.request_path, id))
  end

  defp respond(conn, id, {:error, code, message}),
    do: Shared.error_response(conn, code, message, conn.request_path, id)

  defp respond(conn, id, {:ok, publication, checksums, type, body}) do
    conn = if type, do: put_resp_header(conn, "x-amz-checksum-type", type), else: conn

    conn
    |> Shared.put_write_version_header(publication)
    |> MultipartChecksums.response_headers(checksums)
    |> Shared.xml_response(200, body, id)
  end

  defp finish(conn, body) do
    # XML declarations are invalid after leading whitespace.
    document = String.replace_prefix(body, ~s(<?xml version="1.0" encoding="UTF-8"?>), "")

    case chunk(conn, document) do
      {:ok, conn} -> conn
      {:error, _} -> put_private(conn, :ess_transfer_result, :error)
    end
  end
end
