defmodule ExStorageServiceS3.VersionedObjectsTest do
  use ExUnit.Case, async: false

  alias ExStorageServiceS3.TestHTTP
  alias ExStorageService.Metadata
  alias ExStorageService.Storage.CAS

  @s3_port Application.compile_env(:ex_storage_service, :s3_port, 9001)
  @base_url "http://localhost:#{@s3_port}"

  defp unique_bucket, do: "vobj-#{:erlang.unique_integer([:positive])}"

  defp create_versioned_bucket do
    bucket = unique_bucket()
    {:ok, %{status: 200}} = TestHTTP.put("#{@base_url}/#{bucket}", body: "")

    versioning_xml = """
    <?xml version="1.0" encoding="UTF-8"?>
    <VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>Enabled</Status></VersioningConfiguration>
    """

    {:ok, %{status: 200}} =
      TestHTTP.put("#{@base_url}/#{bucket}?versioning", body: versioning_xml)

    bucket
  end

  defp version_id(resp) do
    [vid] = TestHTTP.get_header(resp, "x-amz-version-id")
    vid
  end

  test "each PUT creates a distinct version; old versions readable by versionId" do
    bucket = create_versioned_bucket()

    {:ok, r1} = TestHTTP.put("#{@base_url}/#{bucket}/doc.txt", body: "version-one")
    {:ok, r2} = TestHTTP.put("#{@base_url}/#{bucket}/doc.txt", body: "version-two")
    v1 = version_id(r1)
    v2 = version_id(r2)
    assert v1 != v2

    {:ok, %{status: 200, body: latest}} = TestHTTP.get("#{@base_url}/#{bucket}/doc.txt")
    assert latest == "version-two"

    {:ok, %{status: 200, body: old}} =
      TestHTTP.get("#{@base_url}/#{bucket}/doc.txt?versionId=#{v1}")

    assert old == "version-one"
  end

  test "explicit-version GET supports ranges and conditional 304 responses" do
    bucket = create_versioned_bucket()
    body = "versioned-range-body"
    {:ok, put_response} = TestHTTP.put("#{@base_url}/#{bucket}/range.txt", body: body)
    version = version_id(put_response)
    [etag] = TestHTTP.get_header(put_response, "etag")

    assert {:ok, range_response} =
             TestHTTP.get("#{@base_url}/#{bucket}/range.txt?versionId=#{version}",
               headers: [{"range", "bytes=3-8"}],
               raw: true
             )

    assert range_response.status == 206
    assert range_response.body == binary_part(body, 3, 6)

    assert TestHTTP.get_header(range_response, "content-range") == [
             "bytes 3-8/#{byte_size(body)}"
           ]

    assert {:ok, conditional_response} =
             TestHTTP.get("#{@base_url}/#{bucket}/range.txt?versionId=#{version}",
               headers: [{"if-none-match", etag}],
               raw: true
             )

    assert conditional_response.status == 304
    assert TestHTTP.get_header(conditional_response, "x-amz-version-id") == [version]
  end

  test "PUT on unversioned bucket returns no x-amz-version-id header" do
    bucket = unique_bucket()
    {:ok, %{status: 200}} = TestHTTP.put("#{@base_url}/#{bucket}", body: "")

    {:ok, resp} = TestHTTP.put("#{@base_url}/#{bucket}/k.txt", body: "plain")
    assert resp.status == 200
    assert TestHTTP.get_header(resp, "x-amz-version-id") == []
  end

  test "explicit-version HEAD applies ranges and HTTP-second date conditions" do
    bucket = create_versioned_bucket()
    url = "#{@base_url}/#{bucket}/head-range"

    {:ok, publication} =
      ExStorageService.ObjectService.put(bucket, "head-range", "0123456789", "text/plain", %{},
        timestamp: "2026-11-27T08:00:00.123456Z"
      )

    version = publication.version_id
    assert TestHTTP.put!(url, body: "replacement", retry: false).status == 200
    version_url = url <> "?versionId=" <> URI.encode_www_form(version)
    head = TestHTTP.head!(version_url, retry: false)
    [modified] = TestHTTP.get_header(head, "last-modified")

    for method <- [:get, :head] do
      assert TestHTTP.request!(
               method: method,
               url: version_url,
               retry: false,
               headers: [{"if-modified-since", modified}]
             ).status == 304

      assert TestHTTP.request!(
               method: method,
               url: version_url,
               retry: false,
               headers: [{"if-unmodified-since", modified}]
             ).status == 200
    end

    range = TestHTTP.head!(version_url, retry: false, headers: [{"range", "bytes=2-4"}])
    assert range.status == 200
    assert TestHTTP.get_header(range, "content-length") == ["3"]
    assert TestHTTP.get_header(range, "x-amz-version-id") == [version]
    assert range.body == ""

    invalid = TestHTTP.head!(version_url, retry: false, headers: [{"range", "bytes=20-30"}])
    assert invalid.status == 416
    assert TestHTTP.get_header(invalid, "content-range") == ["bytes */10"]
  end

  test "multipart writes distinguish never-enabled and suspended null versions" do
    bucket = unique_bucket()
    assert {:ok, %{status: 200}} = TestHTTP.put("#{@base_url}/#{bucket}", body: "")

    for {state, expected} <- [{:disabled, []}, {:suspended, ["null"]}] do
      if state == :suspended do
        assert :ok = ExStorageService.Storage.Versioning.set_versioning(bucket, :enabled)
        assert :ok = ExStorageService.Storage.Versioning.set_versioning(bucket, :suspended)
      end

      url = "#{@base_url}/#{bucket}/multipart-#{state}"
      assert {:ok, %{status: 200, body: initiation}} = TestHTTP.post(url <> "?uploads", body: "")
      [_, upload_id] = Regex.run(~r/<UploadId>([^<]+)<\/UploadId>/, initiation)
      query = URI.encode_query(%{"uploadId" => upload_id})

      assert {:ok, part} = TestHTTP.put(url <> "?#{query}&partNumber=1", body: "part")
      assert part.status == 200
      [etag] = TestHTTP.get_header(part, "etag")

      body =
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>#{etag}</ETag></Part></CompleteMultipartUpload>"

      assert {:ok, completed} = TestHTTP.post(url <> "?#{query}", body: body)
      assert completed.status == 200
      assert TestHTTP.get_header(completed, "x-amz-version-id") == expected
    end
  end

  test "versions of identical content share one CAS blob" do
    bucket = create_versioned_bucket()
    data = "same-content-#{System.unique_integer()}"
    hash = Base.encode16(:crypto.hash(:sha256, data), case: :lower)

    {:ok, r1} = TestHTTP.put("#{@base_url}/#{bucket}/dup.txt", body: data)
    {:ok, r2} = TestHTTP.put("#{@base_url}/#{bucket}/dup.txt", body: data)
    assert version_id(r1) != version_id(r2)

    assert File.exists?(CAS.blob_path(hash))

    # both versions resolve to the same blob
    {:ok, %{status: 200, body: b1}} =
      TestHTTP.get("#{@base_url}/#{bucket}/dup.txt?versionId=#{version_id(r1)}")

    assert b1 == data
  end

  test "CopyObject destination gets a version in a versioned bucket" do
    src = unique_bucket()
    {:ok, %{status: 200}} = TestHTTP.put("#{@base_url}/#{src}", body: "")
    dst = create_versioned_bucket()

    {:ok, %{status: 200}} = TestHTTP.put("#{@base_url}/#{src}/a.txt", body: "copy-src")

    {:ok, copy_resp} =
      TestHTTP.put("#{@base_url}/#{dst}/b.txt",
        headers: [{"x-amz-copy-source", "/#{src}/a.txt"}],
        body: ""
      )

    assert copy_resp.status == 200
    vid = version_id(copy_resp)

    {:ok, %{status: 200, body: body}} = TestHTTP.get("#{@base_url}/#{dst}/b.txt?versionId=#{vid}")
    assert body == "copy-src"
  end

  test "CopyObject from a versioned bucket to an unversioned bucket drops source version IDs" do
    src = create_versioned_bucket()
    dst = unique_bucket()
    {:ok, %{status: 200}} = TestHTTP.put("#{@base_url}/#{dst}", body: "")

    {:ok, first_put} = TestHTTP.put("#{@base_url}/#{src}/a.txt", body: "version-one")
    first_version_id = version_id(first_put)

    {:ok, second_put} = TestHTTP.put("#{@base_url}/#{src}/a.txt", body: "version-two")
    second_version_id = version_id(second_put)

    assert {:ok, %{version_id: ^second_version_id, parent_version_id: ^first_version_id}} =
             Metadata.get_object_meta(src, "a.txt")

    {:ok, copy_resp} =
      TestHTTP.put("#{@base_url}/#{dst}/b.txt",
        headers: [{"x-amz-copy-source", "/#{src}/a.txt"}],
        body: ""
      )

    assert copy_resp.status == 200
    assert TestHTTP.get_header(copy_resp, "x-amz-version-id") == []

    assert {:ok, %{parent_version_id: nil} = dest_meta} =
             Metadata.get_object_meta(dst, "b.txt")

    refute Map.has_key?(dest_meta, :version_id)

    assert {:ok, %{status: 200, body: "version-two"}} =
             TestHTTP.get("#{@base_url}/#{dst}/b.txt")
  end

  test "DELETE creates a marker; old version readable; PUT restores; versionId deletes repoint" do
    bucket = create_versioned_bucket()

    {:ok, r1} = TestHTTP.put("#{@base_url}/#{bucket}/life.txt", body: "v-one")
    v1 = version_id(r1)
    {:ok, _r2} = TestHTTP.put("#{@base_url}/#{bucket}/life.txt", body: "v-two")

    # DELETE → delete marker
    {:ok, del} = TestHTTP.delete("#{@base_url}/#{bucket}/life.txt")
    assert del.status == 204
    assert TestHTTP.get_header(del, "x-amz-delete-marker") == ["true"]
    [marker_id] = TestHTTP.get_header(del, "x-amz-version-id")

    # latest view reports the delete marker for normal GET and HEAD
    {:ok, latest_get} = TestHTTP.get("#{@base_url}/#{bucket}/life.txt")
    assert latest_get.status == 404
    assert TestHTTP.get_header(latest_get, "x-amz-delete-marker") == ["true"]
    assert TestHTTP.get_header(latest_get, "x-amz-version-id") == [marker_id]

    {:ok, latest_head} = TestHTTP.head("#{@base_url}/#{bucket}/life.txt")
    assert latest_head.status == 404
    assert TestHTTP.get_header(latest_head, "x-amz-delete-marker") == ["true"]
    assert TestHTTP.get_header(latest_head, "x-amz-version-id") == [marker_id]

    {:ok, %{status: 200, body: "v-one"}} =
      TestHTTP.get("#{@base_url}/#{bucket}/life.txt?versionId=#{v1}")

    # GET of the marker version 404s and flags the marker
    {:ok, marker_get} = TestHTTP.get("#{@base_url}/#{bucket}/life.txt?versionId=#{marker_id}")
    assert marker_get.status == 405
    assert TestHTTP.get_header(marker_get, "x-amz-delete-marker") == ["true"]

    # PUT after marker restores visibility
    {:ok, r3} = TestHTTP.put("#{@base_url}/#{bucket}/life.txt", body: "v-three")
    v3 = version_id(r3)
    {:ok, %{status: 200, body: "v-three"}} = TestHTTP.get("#{@base_url}/#{bucket}/life.txt")

    # permanently delete the current version → marker becomes latest → 404
    {:ok, del_v3} = TestHTTP.delete("#{@base_url}/#{bucket}/life.txt?versionId=#{v3}")
    assert del_v3.status == 204
    {:ok, %{status: 404}} = TestHTTP.get("#{@base_url}/#{bucket}/life.txt")

    # permanently delete the marker → undelete: v-two visible again
    {:ok, del_marker} = TestHTTP.delete("#{@base_url}/#{bucket}/life.txt?versionId=#{marker_id}")
    assert del_marker.status == 204
    {:ok, %{status: 200, body: "v-two"}} = TestHTTP.get("#{@base_url}/#{bucket}/life.txt")
  end

  test "historical versions block deletion and a missing bucket takes precedence over stale markers" do
    bucket = create_versioned_bucket()
    key = "stale-marker.txt"

    {:ok, %{status: 200}} = TestHTTP.put("#{@base_url}/#{bucket}/#{key}", body: "value")
    {:ok, delete_resp} = TestHTTP.delete("#{@base_url}/#{bucket}/#{key}")
    assert delete_resp.status == 204
    assert TestHTTP.get_header(delete_resp, "x-amz-delete-marker") == ["true"]
    assert [_marker_id] = TestHTTP.get_header(delete_resp, "x-amz-version-id")

    {:ok, %{status: 409}} = TestHTTP.delete("#{@base_url}/#{bucket}")
    # Fault injection: missing bucket record with stale retained versions.
    :ok = Concord.delete("bucket:#{bucket}")

    {:ok, get_resp} = TestHTTP.get("#{@base_url}/#{bucket}/#{key}")
    assert get_resp.status == 404
    assert String.contains?(get_resp.body, "NoSuchBucket")
    assert TestHTTP.get_header(get_resp, "x-amz-delete-marker") == []
    assert TestHTTP.get_header(get_resp, "x-amz-version-id") == []

    {:ok, head_resp} = TestHTTP.head("#{@base_url}/#{bucket}/#{key}")
    assert head_resp.status == 404
    assert TestHTTP.get_header(head_resp, "x-amz-delete-marker") == []
    assert TestHTTP.get_header(head_resp, "x-amz-version-id") == []
  end

  test "batch DeleteObjects creates markers on versioned buckets" do
    bucket = create_versioned_bucket()

    {:ok, r1} = TestHTTP.put("#{@base_url}/#{bucket}/batch.txt", body: "keep-me")
    v1 = version_id(r1)

    delete_xml = """
    <?xml version="1.0" encoding="UTF-8"?>
    <Delete><Object><Key>batch.txt</Key></Object></Delete>
    """

    {:ok, %{status: 200}} =
      TestHTTP.post("#{@base_url}/#{bucket}?delete",
        body: delete_xml,
        headers: [{"content-md5", :crypto.hash(:md5, delete_xml) |> Base.encode64()}]
      )

    {:ok, %{status: 404}} = TestHTTP.get("#{@base_url}/#{bucket}/batch.txt")

    {:ok, %{status: 200, body: "keep-me"}} =
      TestHTTP.get("#{@base_url}/#{bucket}/batch.txt?versionId=#{v1}")
  end

  test "DELETE on unversioned bucket has no marker headers and stays idempotent" do
    bucket = unique_bucket()
    {:ok, %{status: 200}} = TestHTTP.put("#{@base_url}/#{bucket}", body: "")
    {:ok, %{status: 200}} = TestHTTP.put("#{@base_url}/#{bucket}/p.txt", body: "x")

    {:ok, del} = TestHTTP.delete("#{@base_url}/#{bucket}/p.txt")
    assert del.status == 204
    assert TestHTTP.get_header(del, "x-amz-delete-marker") == []

    {:ok, del_again} = TestHTTP.delete("#{@base_url}/#{bucket}/p.txt")
    assert del_again.status == 204
  end
end
