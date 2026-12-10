Code.require_file("../../support/wire_server.exs", __DIR__)

defmodule ExStorageServiceCli.Commands.LsTest do
  use ExUnit.Case, async: false
  import ExUnit.CaptureIO

  alias ExStorageServiceCli.Aliases
  alias ExStorageServiceCli.CLI.Runner
  alias ExStorageServiceCli.Test.WireServer
  alias ExStorageServiceSdk.Error

  @moduletag :tmp_dir

  test "plain alias listing follows opaque tokens and removes the display prefix once", %{
    tmp_dir: root
  } do
    token = "next+page/=&"

    {endpoint, _} =
      WireServer.fixture([
        {200, [], page("notes/notes/first.txt", true, "next+page<![CDATA[/=]]>&amp;")},
        {200, [], page("notes/second.txt", false)}
      ])

    assert :ok =
             Aliases.set("store", %{"endpoint" => endpoint, "provider" => "anonymous"},
               path: Path.join(root, "config.toml")
             )

    output =
      capture_io(fn ->
        assert :ok = Runner.run(["--config-dir", root, "ls", "ess://store/bucket/notes/"])
      end)

    assert output =~ "STANDARD notes/first.txt"
    assert output =~ "STANDARD second.txt"
    assert_receive {:wire_request, %{method: "GET", target: first}}
    assert_receive {:wire_request, %{method: "GET", target: second}}

    query = %{"list-type" => "2", "prefix" => "notes/", "delimiter" => "/", "max-keys" => "1000"}
    assert URI.decode_query(URI.parse(first).query) == query

    assert URI.decode_query(URI.parse(second).query) ==
             Map.put(query, "continuation-token", token)
  end

  test "explicit max-keys keeps its cap in text output", %{tmp_dir: root} do
    {endpoint, _} = WireServer.fixture([{200, [], page("first.txt", true, "next")}])

    output =
      capture_io(fn ->
        assert :ok = Runner.run(arguments(root, endpoint) ++ ["--max-keys", "1"])
      end)

    assert output =~ "STANDARD first.txt"
    assert_receive {:wire_request, %{method: "GET", target: target}}
    assert URI.decode_query(URI.parse(target).query)["max-keys"] == "1"
    refute_receive {:wire_request, %{method: "GET"}}
  end

  test "legacy JSON remains a single page with its pagination fields", %{tmp_dir: root} do
    {endpoint, _} = WireServer.fixture([{200, [], page("first.txt", true, "next")}])

    output =
      capture_io(fn ->
        assert :ok = Runner.run(arguments(root, endpoint) ++ ["--json"])
      end)

    assert %{
             "contents" => [%{"key" => "first.txt"}],
             "common_prefixes" => [],
             "is_truncated" => true,
             "next_continuation_token" => "next",
             "key_count" => 1
           } = JSON.decode!(output)

    assert_receive {:wire_request, %{method: "GET", target: target}}
    assert URI.decode_query(URI.parse(target).query)["max-keys"] == "1000"
    refute_receive {:wire_request, %{method: "GET"}}
  end

  test "explicit JSON output treats max-keys as page size", %{tmp_dir: root} do
    {endpoint, _} =
      WireServer.fixture([
        {200, [], page("first.txt", true, "next")},
        {200, [], page("second.txt", false)}
      ])

    output =
      capture_io(fn ->
        assert :ok =
                 Runner.run(arguments(root, endpoint) ++ ["--max-keys", "1", "--output", "json"])
      end)

    assert %{
             "Entries" => [%{"Key" => "first.txt"}, %{"Key" => "second.txt"}],
             "Partial" => false,
             "Returned" => 2
           } = JSON.decode!(output)

    assert_receive {:wire_request, %{method: "GET", target: first}}
    assert_receive {:wire_request, %{method: "GET", target: second}}
    first_query = URI.decode_query(URI.parse(first).query)
    second_query = URI.decode_query(URI.parse(second).query)
    assert first_query["max-keys"] == "1"
    assert second_query == Map.put(first_query, "continuation-token", "next")
  end

  test "incomplete or corrupt pagination cannot report a successful listing", %{tmp_dir: root} do
    for responses <- [
          [{200, [], "<ListBucketResult/>"}],
          [{200, [], page("a", "invalid")}],
          [{200, [], page("a", true)}],
          [{200, [], page("a", true, "repeat")}, {200, [], page("b", true, "repeat")}],
          [
            {200, [], page("a", true, "next")},
            {500, [], "<Error><Code>InternalError</Code></Error>"}
          ]
        ] do
      {endpoint, _} = WireServer.fixture(responses)

      stderr =
        capture_io(:stderr, fn ->
          capture_io(fn ->
            assert {:error, %Error{}} = Runner.run(arguments(root, endpoint))
          end)
        end)

      assert stderr =~ "Failed to list objects"
    end
  end

  for {field, truncated, token} <- [
        {"IsTruncated", "<Flag>false</Flag>", nil},
        {"NextContinuationToken", true, "<Token>next</Token>"}
      ] do
    test "plain listing rejects an element nested inside #{field}", %{tmp_dir: root} do
      {endpoint, _} =
        WireServer.fixture([
          {200, [], page("a", unquote(truncated), unquote(token))},
          {200, [], page("b", false)}
        ])

      stderr =
        capture_io(:stderr, fn ->
          capture_io(fn ->
            assert {:error, %Error{}} = Runner.run(arguments(root, endpoint))
          end)
        end)

      assert stderr =~ "Invalid object listing pagination metadata"
      assert_receive {:wire_request, %{method: "GET"}}
      refute_receive {:wire_request, %{method: "GET"}}
    end
  end

  defp arguments(root, endpoint) do
    ["--config-dir", root, "--endpoint", endpoint, "--no-sign-request", "ls", "s3://bucket/"]
  end

  defp page(key, truncated, token \\ nil) do
    continuation = if token, do: "<NextContinuationToken>#{token}</NextContinuationToken>"

    """
    <ListBucketResult>
      <IsTruncated>#{truncated}</IsTruncated>
      #{continuation}
      <KeyCount>1</KeyCount>
      <Contents><Key>#{key}</Key><Size>1</Size></Contents>
    </ListBucketResult>
    """
  end
end
