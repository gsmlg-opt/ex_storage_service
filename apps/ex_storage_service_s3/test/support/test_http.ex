defmodule ExStorageServiceS3.TestHTTP do
  @moduledoc """
  Test-only HTTP client for the S3 suite, built on `http_fetch`.

  The suite asserts on a small response shape: a status code, the lower-cased
  response headers and a body. JSON payloads are decoded only when the server
  declares `application/json` and the caller did not ask for the raw bytes.

  Supported request options:

    * `:method` - the HTTP method
    * `:url` - the request URL
    * `:body` - the request body
    * `:headers` - the request headers as `{name, value}` tuples
    * `:decode_body` - set to `false` to keep the encoded response bytes
    * `:raw` - set to `true` to keep the encoded response bytes
    * `:aws_sigv4` - credentials used to sign the request
    * `:connect_options` - `:protocols` may request `:http2` (cleartext HTTP/2)
    * `:redirect` - `false` rejects a redirect instead of following it
    * `:timeout` - the total request deadline in milliseconds
  """

  alias ExStorageServiceSdk.SigV4
  alias HTTP.Headers

  defmodule Response do
    @moduledoc """
    Response returned by `ExStorageServiceS3.TestHTTP`.

    `headers` maps a lower-cased header name to the list of its values.
    """

    @enforce_keys [:status, :headers, :body]
    defstruct [:status, :headers, :body]

    @type t :: %__MODULE__{
            status: non_neg_integer(),
            headers: %{String.t() => [String.t()]},
            body: term()
          }
  end

  @doc "Sends a GET request."
  @spec get(String.t(), keyword()) :: {:ok, Response.t()} | {:error, term()}
  def get(url, opts \\ []), do: request(:get, url, opts)

  @doc "Sends a GET request and raises when the request fails."
  @spec get!(String.t(), keyword()) :: Response.t()
  def get!(url, opts \\ []), do: request!(:get, url, opts)

  @doc "Sends a PUT request."
  @spec put(String.t(), keyword()) :: {:ok, Response.t()} | {:error, term()}
  def put(url, opts \\ []), do: request(:put, url, opts)

  @doc "Sends a PUT request and raises when the request fails."
  @spec put!(String.t(), keyword()) :: Response.t()
  def put!(url, opts \\ []), do: request!(:put, url, opts)

  @doc "Sends a POST request."
  @spec post(String.t(), keyword()) :: {:ok, Response.t()} | {:error, term()}
  def post(url, opts \\ []), do: request(:post, url, opts)

  @doc "Sends a POST request and raises when the request fails."
  @spec post!(String.t(), keyword()) :: Response.t()
  def post!(url, opts \\ []), do: request!(:post, url, opts)

  @doc "Sends a DELETE request."
  @spec delete(String.t(), keyword()) :: {:ok, Response.t()} | {:error, term()}
  def delete(url, opts \\ []), do: request(:delete, url, opts)

  @doc "Sends a DELETE request and raises when the request fails."
  @spec delete!(String.t(), keyword()) :: Response.t()
  def delete!(url, opts \\ []), do: request!(:delete, url, opts)

  @doc "Sends a HEAD request."
  @spec head(String.t(), keyword()) :: {:ok, Response.t()} | {:error, term()}
  def head(url, opts \\ []), do: request(:head, url, opts)

  @doc "Sends a HEAD request and raises when the request fails."
  @spec head!(String.t(), keyword()) :: Response.t()
  def head!(url, opts \\ []), do: request!(:head, url, opts)

  @doc """
  Sends a request described by `opts`.

  `:method` and `:url` are required.
  """
  @spec request(keyword()) :: {:ok, Response.t()} | {:error, term()}
  def request(opts) when is_list(opts) do
    method = Keyword.fetch!(opts, :method)
    url = Keyword.fetch!(opts, :url)
    request(method, url, opts)
  end

  @doc "Sends a request described by `opts` and raises when the request fails."
  @spec request!(keyword()) :: Response.t()
  def request!(opts) when is_list(opts) do
    method = Keyword.fetch!(opts, :method)
    url = Keyword.fetch!(opts, :url)
    request!(method, url, opts)
  end

  @doc """
  Sends a request and returns the response or the transport failure.
  """
  @spec request(atom(), String.t(), keyword()) :: {:ok, Response.t()} | {:error, term()}
  def request(method, url, opts) do
    fetch_options = fetch_options(method, url, opts)

    case HTTP.fetch(url, fetch_options) |> HTTP.Promise.await() do
      %HTTP.Response{} = raw -> {:ok, build_response(raw, opts)}
      {:error, reason} -> {:error, reason}
    end
  end

  @doc "Sends a request and raises when the request fails."
  @spec request!(atom(), String.t(), keyword()) :: Response.t()
  def request!(method, url, opts) do
    case request(method, url, opts) do
      {:ok, response} ->
        response

      {:error, reason} ->
        raise "HTTP #{method} #{url} failed: #{inspect(reason)}"
    end
  end

  @doc """
  Returns the values of a response header.

  The name is matched case-insensitively and the result is empty when the
  header is absent.
  """
  @spec get_header(Response.t(), String.t()) :: [String.t()]
  def get_header(%Response{headers: headers}, name) do
    Map.get(headers, String.downcase(name), [])
  end

  @doc """
  Builds the complete signed header set for a request.

  Accepts `:access_key_id`, `:secret_access_key`, `:region`, `:service`,
  `:datetime`, `:method`, `:url`, `:body`, `:body_digest` and `:headers`.
  """
  @spec sigv4_headers(keyword()) :: [{String.t(), String.t()}]
  def sigv4_headers(opts) do
    method = opts |> Keyword.fetch!(:method) |> method_name()
    url = Keyword.fetch!(opts, :url)
    body = Keyword.get(opts, :body) || ""
    headers = Keyword.get(opts, :headers, [])

    signing_options =
      [
        access_key_id: Keyword.fetch!(opts, :access_key_id),
        secret_access_key: Keyword.fetch!(opts, :secret_access_key),
        region: Keyword.get(opts, :region, "us-east-1"),
        service: opts |> Keyword.get(:service, "s3") |> to_string(),
        now: Keyword.get(opts, :datetime, DateTime.utc_now())
      ]
      |> put_payload_hash(Keyword.get(opts, :body_digest))

    signed = SigV4.sign_headers(method, url, headers, body, signing_options)
    names = MapSet.new(Enum.map(signed, fn {name, _} -> String.downcase(name) end))

    Enum.reject(headers, fn {name, _} -> MapSet.member?(names, String.downcase(name)) end) ++
      signed
  end

  defp put_payload_hash(signing_options, nil), do: signing_options
  defp put_payload_hash(signing_options, digest), do: [{:payload_hash, digest} | signing_options]

  @doc """
  Builds a presigned URL for the given credentials.

  Accepts `:access_key_id`, `:secret_access_key`, `:region`, `:service`,
  `:datetime`, `:method`, `:url`, `:query` and `:expires`. The `:query` pairs
  are appended to `:url` before the request is signed.
  """
  @spec presign_url(keyword()) :: String.t()
  def presign_url(opts) do
    method = opts |> Keyword.fetch!(:method) |> method_name()

    url =
      opts
      |> Keyword.fetch!(:url)
      |> append_query(Keyword.get(opts, :query, []))

    signing_options =
      [
        access_key_id: Keyword.fetch!(opts, :access_key_id),
        secret_access_key: Keyword.fetch!(opts, :secret_access_key),
        region: Keyword.get(opts, :region, "us-east-1"),
        service: opts |> Keyword.get(:service, "s3") |> to_string(),
        expires: Keyword.get(opts, :expires, 3600),
        now: Keyword.get(opts, :datetime, DateTime.utc_now())
      ]

    SigV4.presign_url(method, url, signing_options)
  end

  defp append_query(url, []), do: url

  defp append_query(url, query) do
    separator = if String.contains?(url, "?"), do: "&", else: "?"
    url <> separator <> URI.encode_query(query, :rfc3986)
  end

  defp fetch_options(method, url, opts) do
    body = Keyword.get(opts, :body)
    raw? = Keyword.get(opts, :raw, false)
    decode_body? = Keyword.get(opts, :decode_body, true) and not raw?

    [
      method: method,
      headers: request_headers(method, url, body, opts),
      decode_body: decode_body?,
      redirect: redirect_policy(opts),
      http_version: http_version(opts)
    ]
    |> put_body(body)
    |> put_timeout(Keyword.get(opts, :timeout))
  end

  defp put_body(options, nil), do: options

  defp put_body(options, body) do
    # A single large loopback write can stall behind the listener's receive
    # window. Use http_fetch's bounded HTTP/1 writes and send each chunk promptly.
    if options[:http_version] == :http1 and is_binary(body) and byte_size(body) > 16_384 do
      Keyword.merge(options, body: body, write_idle_timeout: 60_000, socket_opts: [nodelay: true])
    else
      Keyword.put(options, :body, body)
    end
  end

  defp put_timeout(options, nil), do: options
  defp put_timeout(options, timeout), do: Keyword.put(options, :timeout, timeout)

  defp request_headers(method, url, body, opts) do
    headers = Keyword.get(opts, :headers, [])

    case Keyword.get(opts, :aws_sigv4) do
      nil ->
        headers

      credentials ->
        sigv4_headers(
          credentials ++
            [method: method, url: url, body: body || "", headers: headers]
        )
    end
  end

  defp redirect_policy(opts) do
    case Keyword.get(opts, :redirect, true) do
      false -> :error
      true -> :follow
      policy -> policy
    end
  end

  defp http_version(opts) do
    opts
    |> Keyword.get(:connect_options, [])
    |> Keyword.get(:protocols, [])
    |> Enum.member?(:http2)
    |> case do
      true -> :h2c
      false -> :http1
    end
  end

  defp method_name(method) when is_binary(method), do: String.upcase(method)
  defp method_name(method) when is_atom(method), do: method |> Atom.to_string() |> String.upcase()

  defp build_response(raw, opts) do
    body = response_body(raw, opts)

    %Response{
      status: raw.status,
      headers: header_map(raw.headers),
      body: body
    }
  end

  defp response_body(raw, opts) do
    body = HTTP.Response.read_all(raw)

    if Keyword.get(opts, :raw, false) or Keyword.get(opts, :decode_body, true) == false do
      body
    else
      decode_json(raw, body)
    end
  end

  defp decode_json(raw, body) do
    case HTTP.Response.content_type(raw) do
      {"application/json", _params} ->
        case JSON.decode(body) do
          {:ok, decoded} -> decoded
          {:error, _reason} -> body
        end

      _other ->
        body
    end
  end

  defp header_map(headers) do
    headers
    |> Headers.to_list()
    |> Enum.group_by(fn {name, _value} -> String.downcase(name) end, fn {_name, value} ->
      value
    end)
  end
end
