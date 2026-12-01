defmodule ExStorageServiceS3.FilesystemNamespaceTest do
  use ExUnit.Case, async: false

  alias ExStorageService.{Metadata, ObjectService}
  alias ExStorageService.Metadata.FilesystemNamespace
  alias ExStorageService.Storage.Multipart
  alias ExStorageServiceS3.MultipartHandlers
  alias ExStorageServiceS3.Plugs.RateLimiter

  test "rate limiter initialization has a supervised owner independent of request lifetime" do
    owner = Process.whereis(RateLimiter.Table) || start_supervised!(RateLimiter.Table)
    callers = for _ <- 1..64, do: Task.async(fn -> RateLimiter.ensure_table() end)
    assert Enum.uniq(Task.await_many(callers)) == [:ex_storage_service_rate_limiter]
    assert :ets.info(:ex_storage_service_rate_limiter, :owner) == owner

    prior = Application.get_env(:ex_storage_service, :rate_limit)

    Application.put_env(:ex_storage_service, :rate_limit,
      enabled: true,
      max_tokens: 1,
      refill_rate: 0
    )

    on_exit(fn ->
      if prior,
        do: Application.put_env(:ex_storage_service, :rate_limit, prior),
        else: Application.delete_env(:ex_storage_service, :rate_limit)
    end)

    key = "request-lifetime-#{System.unique_integer([:positive])}"

    request = fn ->
      Plug.Test.conn(:put, "/bucket/key", "bytes")
      |> Plug.Conn.assign(:access_key_id, key)
      |> RateLimiter.call([])
    end

    assert %{halted: false} = Task.async(request) |> Task.await()
    assert %{status: 503, halted: true} = request.()
    assert :ets.info(:ex_storage_service_rate_limiter, :owner) == owner
  end

  test "a rejected completion releases its claim and remains abortable" do
    bucket = "filesystem-multipart-#{System.unique_integer([:positive])}"
    assert :ok = Metadata.create_bucket(bucket)
    assert :ok = FilesystemNamespace.enable(bucket)

    for {existing, target} <- [{"a", "a/b"}, {"reverse/b", "reverse"}] do
      assert {:ok, _} = ObjectService.put(bucket, existing, "existing", "text/plain", %{})
      assert {:ok, upload} = Multipart.init_upload(bucket, target)
      assert {:ok, etag} = Multipart.store_part(bucket, upload, 1, "part")

      body =
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>#{etag}</ETag></Part></CompleteMultipartUpload>"

      conn =
        Plug.Test.conn(:post, "/#{bucket}/#{target}?uploadId=#{upload}", body)
        |> Plug.Conn.fetch_query_params()

      assert %{status: 409} = MultipartHandlers.complete_multipart_upload(conn, bucket, target)
      assert {:ok, %{status: :initiated}} = Multipart.get_upload(bucket, upload)
      assert :ok = Multipart.abort_upload(bucket, upload)
      assert {:error, :not_found} = Metadata.get_object_meta(bucket, target)
      assert {:ok, _} = Metadata.get_object_meta(bucket, existing)
    end
  end
end
