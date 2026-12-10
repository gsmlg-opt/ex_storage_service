defmodule ExStorageServiceCli.CLI.RunnerTest do
  use ExUnit.Case, async: true
  import ExUnit.CaptureIO
  alias ExStorageServiceCli.Aliases
  alias ExStorageServiceCli.CLI.Runner
  alias ExStorageServiceSdk.Error

  test "help and version do not resolve configuration or credentials" do
    for argv <- [
          ["--help"],
          ["--help", "cp"],
          ["alias", "set", "--help"],
          ["s3", "cp", "--help"],
          ["--version"]
        ] do
      assert capture_io(fn -> assert :ok = Runner.run(argv) end) =~ "ess"
    end
  end

  test "parse failures are typed and command argument values are redacted" do
    assert {:error, %Error{category: :syntax, message: message}} =
             Runner.run(["ls", "--unknown", "private-secret"])

    refute message =~ "private-secret"
  end

  test "alias set help describes both credential forms" do
    output = capture_io(fn -> assert :ok = Runner.run(["alias", "set", "--help"]) end)
    assert output =~ "NAME URL [ACCESS_KEY SECRET_KEY]"
    assert output =~ "--access-key"
    assert output =~ "--profile"
  end

  @tag :tmp_dir
  test "positional alias credentials reuse static storage and existing redaction", %{
    tmp_dir: root
  } do
    endpoint = "https://objects.example"
    options = ["--config-dir", root, "--json"]
    argv = ["alias", "set", "rustfs", endpoint, "fixture-access", "fixture-secret"]

    output =
      capture_io(fn ->
        assert :ok = Runner.run(argv ++ options ++ ["--session-token", "fixture-token"])
      end)

    assert JSON.decode!(output) == %{"alias" => "rustfs", "status" => "ok"}

    assert {:ok,
            %{
              "endpoint" => ^endpoint,
              "provider" => "static",
              "access_key_id" => "fixture-access",
              "secret_access_key" => "fixture-secret",
              "session_token" => "fixture-token"
            } = record} = Aliases.get("rustfs", path: Path.join(root, "config.toml"))

    refute Map.has_key?(record, "profile")

    for action <- ["list", "export"] do
      output = capture_io(fn -> assert :ok = Runner.run(["alias", action] ++ options) end)
      assert output =~ "rustfs"
      refute output =~ "fixture-secret"
      refute output =~ "fixture-token"
    end

    for {name, flags, provider} <- [
          {"named", ["--access-key", "named-access", "--secret-key", "named-secret"], "static"},
          {"profile", ["--provider", "aws-profile", "--profile", "archive"], "aws-profile"}
        ] do
      capture_io(fn ->
        assert :ok = Runner.run(["alias", "set", name, endpoint] ++ options ++ flags)
      end)

      assert {:ok, %{"provider" => ^provider}} =
               Aliases.get(name, path: Path.join(root, "config.toml"))
    end
  end

  @tag :tmp_dir
  test "alias set rejects partial or conflicting positional credentials without writing", %{
    tmp_dir: root
  } do
    command = ["alias", "set", "rustfs", "https://objects.example", "--config-dir", root]
    pair = ["private-access", "private-secret"]

    for operands <- [
          ["private-access"],
          ["private-access", ""],
          ["", "private-secret"],
          pair ++ ["--access-key", "private-extra"],
          pair ++ ["--secret-key", "private-extra"],
          pair ++ ["--profile", "private-profile"],
          pair ++ ["--provider", "environment"],
          pair ++ ["--no-sign-request"]
        ] do
      assert {:error, %Error{category: :syntax} = error} = Runner.run(command ++ operands)
      refute inspect(error) =~ "private-"
    end

    refute File.exists?(Path.join(root, "config.toml"))
  end

  @tag :tmp_dir
  test "credential flags preserve precedence over profile and provider", %{tmp_dir: root} do
    command = ["alias", "set", "rustfs", "https://objects.example", "--config-dir", root]

    for flags <- [["--access-key", "fixture-access"], ["--session-token", "fixture-token"]] do
      assert {:error, %Error{category: :config, code: :invalid_alias}} =
               Runner.run(command ++ flags)
    end

    capture_io(fn ->
      assert :ok =
               Runner.run(
                 command ++
                   [
                     "--profile",
                     "archive",
                     "--provider",
                     "aws-profile",
                     "--access-key",
                     "fixture-access",
                     "--secret-key",
                     "fixture-secret"
                   ]
               )
    end)

    assert {:ok,
            %{
              "provider" => "static",
              "access_key_id" => "fixture-access",
              "secret_access_key" => "fixture-secret"
            } = record} = Aliases.get("rustfs", path: Path.join(root, "config.toml"))

    refute Map.has_key?(record, "profile")
  end

  test "completion is generated without a credential or config read" do
    output = capture_io(fn -> assert :ok = Runner.run(["completion", "bash"]) end)
    assert output =~ "complete"
    assert output =~ "configure"
    assert output =~ "alias"
  end
end
