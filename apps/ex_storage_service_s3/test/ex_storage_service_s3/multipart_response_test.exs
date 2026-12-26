defmodule ExStorageServiceS3.MultipartResponseTest do
  use ExUnit.Case, async: true

  import Plug.Conn
  import Plug.Test
  alias ExStorageServiceS3.{MultipartResponse, XML}

  @publication %{version_id: "null", versioning_state: :disabled}

  test "a prompt error retains the S3 status and XML document" do
    result =
      MultipartResponse.await(conn(:post, "/b/k"), "request", fn ->
        {:error, "ServiceUnavailable", "Unavailable"}
      end)

    assert result.status == 503
    assert result.state == :sent
    assert result.resp_body =~ "<Code>ServiceUnavailable</Code>"
  end

  test "progress precedes a single well-formed success document" do
    xml = XML.complete_multipart_upload_response("bucket", "key", "etag-2", "/bucket/key")
    result = delayed({:ok, @publication, %{}, nil, xml})
    assert result.status == 200
    assert result.state == :chunked
    assert get_resp_header(result, "x-amz-request-id") == ["request"]
    assert String.starts_with?(result.resp_body, " ")
    refute result.resp_body =~ "<?xml"

    assert String.trim_leading(result.resp_body) =~
             ~r/^<CompleteMultipartUploadResult .*<\/CompleteMultipartUploadResult>$/

    assert result.resp_body =~ "<ETag>\"etag-2\"</ETag>"
  end

  test "late failure after progress is an S3 Error document, never a success result" do
    result = delayed({:error, "ServiceUnavailable", "Unavailable"})
    assert result.status == 200
    assert result.resp_body =~ ~r/^ +<Error><Code>ServiceUnavailable<\/Code>.*<\/Error>$/
    refute result.resp_body =~ "CompleteMultipartUploadResult"
    refute result.resp_body =~ "<?xml"
    assert result.private.ess_transfer_result == :error
  end

  test "a competing versioned completion cannot lose its headers in a streamed success" do
    result = delayed({:ok, %{version_id: "new", versioning_state: :enabled}, %{}, nil, "success"})
    assert result.resp_body =~ "<Code>ConditionalRequestConflict</Code>"
    refute result.resp_body =~ "success"
  end

  defp delayed(reply) do
    owner = self()
    conn = conn(:post, "/b/k")

    request =
      Task.async(fn ->
        MultipartResponse.await(
          conn,
          "request",
          fn ->
            send(owner, {:worker, self()})
            receive do: (:finish -> reply)
          end,
          10
        )
      end)

    assert_receive {:worker, worker}, 1_000
    assert_receive {:plug_conn, :sent}, 1_000
    send(worker, :finish)
    Task.await(request)
  end
end
