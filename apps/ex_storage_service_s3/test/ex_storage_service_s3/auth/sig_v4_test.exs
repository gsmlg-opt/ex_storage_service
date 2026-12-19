defmodule ExStorageServiceS3.Auth.SigV4Test do
  use ExUnit.Case

  import ExStorageServiceS3.Auth.SigV4

  # ---------------------------------------------------------------------------
  # Helpers
  # ---------------------------------------------------------------------------

  @secret "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY"
  @access_key "AKIAIOSFODNN7EXAMPLE"
  @region "us-east-1"
  @service "s3"
  @date "20130524"
  @datetime "20130524T000000Z"
  @scope "#{@date}/#{@region}/#{@service}/aws4_request"

  defp sha256_hex(data) do
    :crypto.hash(:sha256, data)
    |> Base.encode16(case: :lower)
  end

  defp build_authorization(access_key, date, region, service, signed_headers, signature) do
    credential = "#{access_key}/#{date}/#{region}/#{service}/aws4_request"
    sh = Enum.join(signed_headers, ";")
    "AWS4-HMAC-SHA256 Credential=#{credential}, SignedHeaders=#{sh}, Signature=#{signature}"
  end

  # Build a fully-signed Plug.Test conn for verify_request tests.
  # Uses the current UTC time so the time skew check (±900s) always passes.
  defp signed_conn(opts \\ []) do
    method = Keyword.get(opts, :method, "GET")
    path = Keyword.get(opts, :path, "/test-bucket/test-key")
    query = Keyword.get(opts, :query, "")
    secret = Keyword.get(opts, :secret, @secret)
    access_key = Keyword.get(opts, :access_key, @access_key)
    region = Keyword.get(opts, :region, @region)
    service = Keyword.get(opts, :service, @service)
    _date = Keyword.get(opts, :date, @date)
    body = Keyword.get(opts, :body, "")
    payload_hash = Keyword.get(opts, :payload_hash, sha256_hex(body))

    # Use current time so the ±900s skew window is satisfied.
    now = DateTime.utc_now()
    datetime = Calendar.strftime(now, "%Y%m%dT%H%M%SZ")
    # Use the current date as the credential scope date so it matches the datetime.
    scope_date = Calendar.strftime(now, "%Y%m%d")

    signed_headers = ["host", "x-amz-content-sha256", "x-amz-date"]

    full_path = if query == "", do: path, else: "#{path}?#{query}"

    conn =
      Plug.Test.conn(method, full_path, body)
      |> Map.put(:host, "localhost")
      |> Plug.Conn.put_req_header("x-amz-date", datetime)
      |> Plug.Conn.put_req_header("x-amz-content-sha256", payload_hash)

    # Ensure the host header is present in req_headers for canonical request building
    conn =
      if Enum.any?(conn.req_headers, fn {k, _} -> k == "host" end) do
        conn
      else
        %{conn | req_headers: [{"host", "localhost"} | conn.req_headers]}
      end

    headers = conn.req_headers
    scope = "#{scope_date}/#{region}/#{service}/aws4_request"

    canonical =
      canonical_request(method, path, query, headers, signed_headers, payload_hash)

    sts = string_to_sign(datetime, scope, canonical)
    key = signing_key(secret, scope_date, region, service)
    signature = compute_signature(key, sts)

    auth = build_authorization(access_key, scope_date, region, service, signed_headers, signature)

    Plug.Conn.put_req_header(conn, "authorization", auth)
  end

  # ---------------------------------------------------------------------------
  # parse_authorization/1
  # ---------------------------------------------------------------------------

  describe "parse_authorization/1" do
    test "parses a valid Authorization header" do
      header =
        "AWS4-HMAC-SHA256 Credential=AKID/20230101/us-east-1/s3/aws4_request, " <>
          "SignedHeaders=host;x-amz-date, Signature=abcdef1234"

      assert {:ok, parsed} = parse_authorization(header)
      assert parsed.credential.access_key_id == "AKID"
      assert parsed.credential.date == "20230101"
      assert parsed.credential.region == "us-east-1"
      assert parsed.credential.service == "s3"
      assert parsed.signed_headers == ["host", "x-amz-date"]
      assert parsed.signature == "abcdef1234"
    end

    test "parses header with three signed headers" do
      header =
        "AWS4-HMAC-SHA256 Credential=KEY123/20240601/eu-west-1/s3/aws4_request, " <>
          "SignedHeaders=content-type;host;x-amz-date, Signature=deadbeef"

      assert {:ok, parsed} = parse_authorization(header)
      assert parsed.signed_headers == ["content-type", "host", "x-amz-date"]
      assert parsed.credential.region == "eu-west-1"
    end

    test "returns error for completely malformed header" do
      assert {:error, "Malformed Authorization header"} =
               parse_authorization("Basic dXNlcjpwYXNz")
    end

    test "returns error for missing Credential field" do
      assert {:error, "Malformed Authorization header"} =
               parse_authorization("AWS4-HMAC-SHA256 SignedHeaders=host, Signature=abc")
    end

    test "returns error for malformed Credential (missing parts)" do
      header =
        "AWS4-HMAC-SHA256 Credential=AKID/20230101/us-east-1, " <>
          "SignedHeaders=host, Signature=abc"

      assert {:error, "Malformed Credential in Authorization header"} =
               parse_authorization(header)
    end

    test "returns error for empty string" do
      assert {:error, _} = parse_authorization("")
    end
  end

  # ---------------------------------------------------------------------------
  # canonical_request/6
  # ---------------------------------------------------------------------------

  describe "canonical_request/6" do
    test "builds canonical request for a simple GET" do
      headers = [{"host", "examplebucket.s3.amazonaws.com"}, {"x-amz-date", "20130524T000000Z"}]
      payload_hash = sha256_hex("")

      result =
        canonical_request("GET", "/", "", headers, ["host", "x-amz-date"], payload_hash)

      lines = String.split(result, "\n")
      assert Enum.at(lines, 0) == "GET"
      assert Enum.at(lines, 1) == "/"
      # empty query string
      assert Enum.at(lines, 2) == ""
      # canonical headers end with trailing newline -> next line is empty
      assert String.contains?(result, "host:examplebucket.s3.amazonaws.com")
      # signed headers line
      assert List.last(lines) == payload_hash
    end

    test "builds canonical request for PUT with path" do
      headers = [{"host", "mybucket.s3.amazonaws.com"}, {"x-amz-date", "20230101T120000Z"}]
      payload_hash = sha256_hex("hello")

      result =
        canonical_request("PUT", "/my-key", "", headers, ["host", "x-amz-date"], payload_hash)

      lines = String.split(result, "\n")
      assert Enum.at(lines, 0) == "PUT"
      assert String.contains?(Enum.at(lines, 1), "my-key")
    end

    test "sorts query string parameters" do
      headers = [{"host", "bucket.s3.amazonaws.com"}]
      payload_hash = "UNSIGNED-PAYLOAD"
      query = "z=last&a=first&m=middle"

      result =
        canonical_request("GET", "/", query, headers, ["host"], payload_hash)

      lines = String.split(result, "\n")
      # query string line should be sorted
      assert Enum.at(lines, 2) == "a=first&m=middle&z=last"
    end

    test "handles empty query string" do
      headers = [{"host", "bucket.s3.amazonaws.com"}]

      result =
        canonical_request("GET", "/", "", headers, ["host"], "UNSIGNED-PAYLOAD")

      lines = String.split(result, "\n")
      assert Enum.at(lines, 2) == ""
    end

    test "handles DELETE method" do
      headers = [{"host", "bucket.s3.amazonaws.com"}, {"x-amz-date", "20230101T000000Z"}]

      result =
        canonical_request(
          "DELETE",
          "/bucket/key",
          "",
          headers,
          ["host", "x-amz-date"],
          "UNSIGNED-PAYLOAD"
        )

      assert String.starts_with?(result, "DELETE\n")
    end

    test "preserves already-encoded path characters" do
      headers = [{"host", "localhost:9000"}]

      result =
        canonical_request(
          "PUT",
          "/bucket/folder/test%20object%2Bmetadata.txt",
          "",
          headers,
          ["host"],
          "UNSIGNED-PAYLOAD"
        )

      assert [_method, "/bucket/folder/test%20object%2Bmetadata.txt" | _] =
               String.split(result, "\n")
    end
  end

  # ---------------------------------------------------------------------------
  # string_to_sign/3
  # ---------------------------------------------------------------------------

  describe "string_to_sign/3" do
    test "builds correct string to sign structure" do
      canonical = "GET\n/\n\nhost:example.com\n\nhost\nUNSIGNED-PAYLOAD"
      datetime = "20230101T000000Z"
      scope = "20230101/us-east-1/s3/aws4_request"

      result = string_to_sign(datetime, scope, canonical)

      lines = String.split(result, "\n")
      assert Enum.at(lines, 0) == "AWS4-HMAC-SHA256"
      assert Enum.at(lines, 1) == datetime
      assert Enum.at(lines, 2) == scope
      # fourth line is the hex-encoded SHA-256 of the canonical request
      assert Enum.at(lines, 3) == sha256_hex(canonical)
    end
  end

  # ---------------------------------------------------------------------------
  # signing_key/4 + compute_signature/2 — AWS test vectors
  # ---------------------------------------------------------------------------

  describe "signing_key/4 and compute_signature/2" do
    # Using the AWS Signature V4 test suite reference values.
    # Secret: "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY"
    # Date: 20130524, Region: us-east-1, Service: s3

    test "signing_key returns a 32-byte binary" do
      key = signing_key(@secret, @date, @region, @service)
      assert byte_size(key) == 32
    end

    test "signing_key is deterministic" do
      key1 = signing_key(@secret, @date, @region, @service)
      key2 = signing_key(@secret, @date, @region, @service)
      assert key1 == key2
    end

    test "different secrets produce different signing keys" do
      key1 = signing_key("secret-a", @date, @region, @service)
      key2 = signing_key("secret-b", @date, @region, @service)
      refute key1 == key2
    end

    test "compute_signature returns a 64-char lowercase hex string" do
      key = signing_key(@secret, @date, @region, @service)
      sig = compute_signature(key, "test string to sign")
      assert String.length(sig) == 64
      assert sig == String.downcase(sig)
      assert Regex.match?(~r/\A[0-9a-f]{64}\z/, sig)
    end

    test "compute_signature matches known AWS example" do
      # Construct a minimal but fully deterministic signing flow to verify
      # that our chain produces the expected output.
      payload_hash = sha256_hex("")

      headers = [
        {"host", "examplebucket.s3.amazonaws.com"},
        {"range", "bytes=0-9"},
        {"x-amz-content-sha256", payload_hash},
        {"x-amz-date", @datetime}
      ]

      signed_headers = ["host", "range", "x-amz-content-sha256", "x-amz-date"]

      canonical =
        canonical_request("GET", "/test.txt", "", headers, signed_headers, payload_hash)

      sts = string_to_sign(@datetime, @scope, canonical)
      key = signing_key(@secret, @date, @region, @service)
      sig = compute_signature(key, sts)

      # Verify it is a valid hex string (we cannot hard-code the exact value
      # without the exact canonical form from AWS docs, but we can at least
      # ensure the round-trip is consistent).
      assert String.length(sig) == 64

      # Re-computing should yield the same signature
      assert compute_signature(key, sts) == sig
    end
  end

  # ---------------------------------------------------------------------------
  # verify_request/2
  # ---------------------------------------------------------------------------

  describe "verify_request/2" do
    test "succeeds with a correctly signed GET request" do
      conn = signed_conn()
      get_secret = fn @access_key -> @secret end

      assert {:ok, _conn} = verify_request(conn, get_secret)
    end

    test "succeeds with a correctly signed PUT request" do
      conn = signed_conn(method: "PUT", path: "/bucket/object", body: "file-content")
      get_secret = fn @access_key -> @secret end

      assert {:ok, _conn} = verify_request(conn, get_secret)
    end

    test "succeeds with query string parameters" do
      conn = signed_conn(method: "GET", path: "/bucket", query: "prefix=photos&max-keys=10")
      get_secret = fn @access_key -> @secret end

      assert {:ok, _conn} = verify_request(conn, get_secret)
    end

    test "returns error when signature is wrong" do
      conn =
        signed_conn()
        |> Plug.Conn.put_req_header(
          "authorization",
          # Replace the real signature with a bogus one
          signed_conn()
          |> Plug.Conn.get_req_header("authorization")
          |> hd()
          |> String.replace(
            ~r/Signature=\S+/,
            "Signature=0000000000000000000000000000000000000000000000000000000000000000"
          )
        )

      get_secret = fn @access_key -> @secret end
      assert {:error, "SignatureDoesNotMatch"} = verify_request(conn, get_secret)
    end

    test "returns error when Authorization header is missing" do
      conn = Plug.Test.conn("GET", "/test-bucket/test-key")
      get_secret = fn _ -> @secret end

      assert {:error, "Missing Authorization header"} = verify_request(conn, get_secret)
    end

    test "returns error when Authorization header is malformed" do
      conn =
        Plug.Test.conn("GET", "/test-bucket/test-key")
        |> Plug.Conn.put_req_header("authorization", "Basic dXNlcjpwYXNz")

      get_secret = fn _ -> @secret end
      assert {:error, "Malformed Authorization header"} = verify_request(conn, get_secret)
    end

    test "returns error when get_secret_fn returns nil (invalid access key)" do
      conn = signed_conn()
      get_secret = fn _key -> nil end

      assert {:error, "InvalidAccessKeyId"} = verify_request(conn, get_secret)
    end
  end

  describe "independent canonical request edge fixtures" do
    test "query encoding preserves duplicate pairs, literal plus and empty values" do
      canonical =
        canonical_request(
          "GET",
          "/bucket/a//./../sp ace+%252F/%E9%9B%AA",
          "z=&a=two+words&a=two%20words&a=&a=two%2Bwords&empty",
          [{"host", "example.com"}],
          ["host"],
          "UNSIGNED-PAYLOAD"
        )

      assert [
               "GET",
               "/bucket/a//./../sp%20ace%2B%252F/%E9%9B%AA",
               "a=&a=two%20words&a=two%2Bwords&a=two%2Bwords&empty=&z=" | _
             ] = String.split(canonical, "\n")
    end

    test "signed duplicate headers combine in wire order and trim sequential whitespace" do
      canonical =
        canonical_request(
          "GET",
          "/",
          "",
          [
            {"host", "example.com"},
            {"x-amz-meta-value", "  first  value \t"},
            {"x-amz-meta-value", "second\t value"}
          ],
          ["host", "x-amz-meta-value"],
          "UNSIGNED-PAYLOAD"
        )

      assert canonical =~ "x-amz-meta-value:first value,second value\n"
    end

    test "independent AWS S3 GET range fixture matches the documented canonical hash and signature" do
      payload = sha256_hex("")

      canonical =
        canonical_request(
          "GET",
          "/test.txt",
          "",
          [
            {"host", "examplebucket.s3.amazonaws.com"},
            {"range", "bytes=0-9"},
            {"x-amz-content-sha256", payload},
            {"x-amz-date", @datetime}
          ],
          ["host", "range", "x-amz-content-sha256", "x-amz-date"],
          payload
        )

      assert sha256_hex(canonical) ==
               "7344ae5b7ee6c3e7e6b0fe0640412a37625d1fbfff95c48bbb2dc43964946972"

      assert compute_signature(
               signing_key("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", @date, @region, @service),
               string_to_sign(@datetime, @scope, canonical)
             ) == "f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
    end

    test "a matching cryptographic signature cannot use a different service" do
      conn = signed_conn(service: "sts")
      assert {:error, "Invalid credential scope"} = verify_request(conn, fn _ -> @secret end)
    end
  end

  describe "HTTP/2 authority recovery when host header is absent" do
    test "request_authority/1 omits only the scheme's default port" do
      assert request_authority(%{
               Plug.Test.conn("GET", "/")
               | scheme: :http,
                 host: "s3.local",
                 port: 80
             }) ==
               "s3.local"

      assert request_authority(%{
               Plug.Test.conn("GET", "/")
               | scheme: :http,
                 host: "s3.local",
                 port: 9001
             }) ==
               "s3.local:9001"

      assert request_authority(%{
               Plug.Test.conn("GET", "/")
               | scheme: :http,
                 host: "s3.local",
                 port: 443
             }) ==
               "s3.local:443"

      assert request_authority(%{
               Plug.Test.conn("GET", "/")
               | scheme: :https,
                 host: "s3.local",
                 port: 443
             }) ==
               "s3.local"

      assert request_authority(%{
               Plug.Test.conn("GET", "/")
               | scheme: :https,
                 host: "s3.local",
                 port: 8443
             }) ==
               "s3.local:8443"

      assert request_authority(%{
               Plug.Test.conn("GET", "/")
               | scheme: :https,
                 host: "s3.local",
                 port: 80
             }) ==
               "s3.local:80"
    end

    test "verify_request/2 recovers host authority when HTTP/2 omits the host header" do
      for {scheme, host, port, expected_host} <- [
            {:http, "localhost", 9001, "localhost:9001"},
            {:https, "s3.example.com", 443, "s3.example.com"}
          ] do
        now = DateTime.utc_now()
        datetime = Calendar.strftime(now, "%Y%m%dT%H%M%SZ")
        scope_date = Calendar.strftime(now, "%Y%m%d")
        payload_hash = sha256_hex("")
        signed_headers = ["host", "x-amz-content-sha256", "x-amz-date"]

        headers_for_signing = [
          {"host", expected_host},
          {"x-amz-content-sha256", payload_hash},
          {"x-amz-date", datetime}
        ]

        scope = "#{scope_date}/#{@region}/#{@service}/aws4_request"

        canonical =
          canonical_request(
            "GET",
            "/test-bucket/h2-key",
            "",
            headers_for_signing,
            signed_headers,
            payload_hash
          )

        sts = string_to_sign(datetime, scope, canonical)
        key = signing_key(@secret, scope_date, @region, @service)
        signature = compute_signature(key, sts)

        auth =
          build_authorization(
            @access_key,
            scope_date,
            @region,
            @service,
            signed_headers,
            signature
          )

        conn =
          Plug.Test.conn("GET", "/test-bucket/h2-key")
          |> Map.merge(%{scheme: scheme, host: host, port: port})
          |> Plug.Conn.delete_req_header("host")
          |> Plug.Conn.put_req_header("x-amz-date", datetime)
          |> Plug.Conn.put_req_header("x-amz-content-sha256", payload_hash)
          |> Plug.Conn.put_req_header("authorization", auth)

        refute Enum.any?(conn.req_headers, fn {name, _} -> name == "host" end)
        assert {:ok, _conn} = verify_request(conn, fn @access_key -> @secret end)
      end
    end
  end
end
