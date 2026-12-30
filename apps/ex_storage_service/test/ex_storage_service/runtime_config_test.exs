defmodule ExStorageService.RuntimeConfigTest do
  use ExUnit.Case, async: true

  alias ExStorageService.InstanceConfig

  @runtime Path.expand("../../../../config/runtime.exs", __DIR__)
  @reader """
  [path, encoded_env] = System.argv()

  for {name, _value} <- System.get_env(), String.starts_with?(name, "ESS_") do
    System.delete_env(name)
  end

  System.put_env(:erlang.binary_to_term(Base.decode64!(encoded_env)))

  result =
    try do
      {:ok, Config.Reader.read!(path, env: :test, imports: :disabled)}
    rescue
      error -> {:error, Exception.message(error)}
    end

  IO.write(Base.encode64(:erlang.term_to_binary(result)))
  """

  test "bucket discovery defaults to AWS and only accepts the supported modes" do
    assert {:ok, config} = read_runtime("standalone", nil)
    assert config[:ex_storage_service][:s3_list_buckets_mode] == :aws

    for {value, expected} <- [{"aws", :aws}, {"minio", :minio}] do
      assert {:ok, config} =
               read_runtime("standalone", nil, %{"ESS_S3_LIST_BUCKETS_MODE" => value})

      assert config[:ex_storage_service][:s3_list_buckets_mode] == expected
    end

    assert {:error, message} =
             read_runtime("standalone", nil, %{"ESS_S3_LIST_BUCKETS_MODE" => "all"})

    assert message =~ "ESS_S3_LIST_BUCKETS_MODE must be aws or minio"
  end

  test "both modes retain command version zero when no override is supplied" do
    for mode <- ["standalone", "cluster"] do
      assert {:ok, config} = read_runtime(mode, nil)

      assert config
             |> Keyword.fetch!(:concord)
             |> Keyword.fetch!(:vsr)
             |> Keyword.fetch!(:command_version) == 0
    end
  end

  test "explicit command versions reach both Concord modes without changing safety defaults" do
    for mode <- ["standalone", "cluster"], version <- ["0", "1"] do
      assert {:ok, config} = read_runtime(mode, version)
      vsr = config |> Keyword.fetch!(:concord) |> Keyword.fetch!(:vsr)
      instance = config |> Keyword.fetch!(:ex_storage_service) |> Keyword.fetch!(:instance_config)

      assert Keyword.fetch!(vsr, :command_version) == String.to_integer(version)
      assert Keyword.fetch!(vsr, :storage) == :file
      refute Keyword.fetch!(vsr, :bootstrap)
      refute Keyword.fetch!(instance, :allow_degraded_writes)
      refute Keyword.fetch!(instance, :public_s3_enabled)
      refute Keyword.fetch!(instance, :cluster_data_plane_enabled)
      expected_quorum = if mode == "cluster", do: 2, else: 1
      assert Keyword.fetch!(instance, :replication_factor) == expected_quorum
      assert Keyword.fetch!(instance, :write_quorum) == expected_quorum
      assert length(Keyword.fetch!(vsr, :members)) == if(mode == "cluster", do: 3, else: 1)
    end
  end

  test "both modes reject every value except the exact strings zero and one" do
    for mode <- ["standalone", "cluster"],
        value <- ["", "-1", "2", "01", "+1", "1.0", " 1", "1 ", "true"] do
      assert {:error, message} = read_runtime(mode, value)
      assert message == "ESS_CONCORD_COMMAND_VERSION must be 0 or 1, got: #{inspect(value)}"
    end
  end

  test "mirror config selects the local peer, synchronous replication and hosted data plane" do
    assert {:ok, config} =
             read_runtime("mirror", nil, %{
               "ESS_CLUSTER_MEMBERS" => "node-a=LOCAL_NODE,node-b=peer@127.0.0.1",
               "ESS_PUBLIC_S3_ENABLED" => "true"
             })

    mirror = config[:concord][:mirror]
    assert mirror[:peer] == :"peer@127.0.0.1"
    assert Atom.to_string(mirror[:primary]) =~ "ess_runtime_"
    assert mirror[:command_version] == 1
    assert mirror[:assume_single_writer]
    assert mirror[:checkpoint] == false
    assert mirror[:catalog_backend] == :maps
    assert mirror[:replication_hook] == ExStorageService.Cluster.MirrorBlobs
    assert config[:ex_storage_service_s3][:enabled]
    assert config[:ex_storage_service_cluster][:enabled]
    assert config[:ex_storage_service_cluster][:repair_corrupt_blob]
    assert config[:ex_storage_service_cluster][:max_blob_size] == 5 * 1024 * 1024 * 1024 * 1024

    assert {:error, message} = read_runtime("mirror", nil)
    assert message =~ "two distinct ordered"
  end

  test "mirror checkpoints require an explicit opt-in and retain the external blob check" do
    options = %{
      "ESS_CLUSTER_MEMBERS" => "node-a=LOCAL_NODE,node-b=peer@127.0.0.1",
      "ESS_MIRROR_CHECKPOINT_ENABLED" => "true"
    }

    assert {:ok, config} = read_runtime("mirror", nil, options)
    mirror = config[:concord][:mirror]
    assert mirror[:checkpoint] == true
    assert mirror[:catalog_backend] == :maps
    assert mirror[:command_version] == 1
    assert mirror[:replication_hook] == ExStorageService.Cluster.MirrorBlobs
    refute mirror[:bootstrap]

    assert {:error, message} =
             read_runtime(
               "mirror",
               nil,
               Map.put(options, "ESS_MIRROR_CHECKPOINT_ENABLED", "auto")
             )

    assert message =~ "ESS_MIRROR_CHECKPOINT_ENABLED must be a boolean"
  end

  test "alternative catalogs require Mirror checkpoints and preserve recovery settings" do
    for backend <- [:ordered, :disk] do
      options = %{
        "ESS_CLUSTER_MEMBERS" => "node-a=LOCAL_NODE,node-b=peer@127.0.0.1",
        "ESS_MIRROR_CATALOG_BACKEND" => Atom.to_string(backend)
      }

      assert {:error, message} = read_runtime("mirror", nil, options)
      assert message =~ "ESS_MIRROR_CHECKPOINT_ENABLED=true"

      enabled = Map.put(options, "ESS_MIRROR_CHECKPOINT_ENABLED", "true")
      assert {:ok, config} = read_runtime("mirror", nil, enabled)
      mirror = config[:concord][:mirror]
      assert mirror[:catalog_backend] == backend
      assert mirror[:checkpoint]
      assert mirror[:command_version] == 1
      assert mirror[:assume_single_writer]
      assert mirror[:replication_hook] == ExStorageService.Cluster.MirrorBlobs
      refute mirror[:bootstrap]
    end
  end

  test "catalog backend rejects unknown values and alternative catalogs on VSR" do
    for mode <- ["standalone", "cluster"] do
      assert {:error, message} =
               read_runtime(mode, nil, %{
                 "ESS_MIRROR_CATALOG_BACKEND" => "disk",
                 "ESS_MIRROR_CHECKPOINT_ENABLED" => "true"
               })

      assert message =~ "ESS_MODE=mirror"
    end

    assert {:error, message} =
             read_runtime("mirror", nil, %{
               "ESS_CLUSTER_MEMBERS" => "node-a=LOCAL_NODE,node-b=peer@127.0.0.1",
               "ESS_MIRROR_CATALOG_BACKEND" => "unknown"
             })

    assert message =~ "ESS_MIRROR_CATALOG_BACKEND must be maps, ordered or disk"
  end

  test "admin listener stays opt-in in mirror mode and disabled in the three-voter cluster" do
    options = %{
      "ESS_CLUSTER_MEMBERS" => "node-a=LOCAL_NODE,node-b=peer@127.0.0.1",
      "ESS_INTERNAL_ADVERTISED_URL" => "http://127.0.0.1:9100"
    }

    assert {:ok, mirror} = read_runtime("mirror", nil, options)
    refute mirror[:ex_storage_service_web][:enabled]

    assert {:ok, mirror} =
             read_runtime("mirror", nil, Map.put(options, "ESS_WEB_ENABLED", "true"))

    assert mirror[:ex_storage_service_web][:enabled]

    assert {:ok, %InstanceConfig{mode: :mirror, web_enabled: true}} =
             InstanceConfig.new(mirror[:ex_storage_service][:instance_config])

    assert {:ok, cluster} = read_runtime("cluster", nil, %{"ESS_WEB_ENABLED" => "true"})

    assert {:error,
            "cluster mode keeps the web listener disabled until the data plane is complete"} =
             InstanceConfig.new(cluster[:ex_storage_service][:instance_config])
  end

  @tag :tmp_dir
  test "a metadata directory cannot silently switch between mirror and VSR", %{tmp_dir: root} do
    env = %{"ESS_METADATA_ROOT" => root}

    File.mkdir!(Path.join(root, "mirror"))
    assert {:error, message} = read_runtime("standalone", nil, env)
    assert message =~ "existing mirror metadata"

    File.mkdir!(Path.join(root, "vsr"))
    assert {:error, message} = read_runtime("mirror", nil, env)
    assert message =~ "existing VSR store"
  end

  defp read_runtime(mode, version, overrides \\ %{}) do
    env = %{
      "ESS_MODE" => mode,
      "ESS_AUTO_START" => "false",
      "ESS_DATA_ROOT" => "/tmp/ess-runtime-config-reader-only",
      "ESS_PUBLIC_S3_ENABLED" => "false",
      "ESS_CLUSTER_NAME" => "runtime-config-test",
      "ESS_NODE_ID" => "node-a",
      "ESS_CLUSTER_MEMBERS" =>
        "node-a=ess-a@127.0.0.1,node-b=ess-b@127.0.0.1,node-c=ess-c@127.0.0.1"
    }

    local = "ess_runtime_#{System.pid()}_#{System.unique_integer([:positive])}@127.0.0.1"

    node_args =
      if mode == "mirror", do: ["--name", local, "--cookie", "ess_runtime_test"], else: []

    env =
      env
      |> Map.merge(overrides)
      |> Map.update!("ESS_CLUSTER_MEMBERS", &String.replace(&1, "LOCAL_NODE", local))

    env = if is_nil(version), do: env, else: Map.put(env, "ESS_CONCORD_COMMAND_VERSION", version)
    executable = System.find_executable("elixir")
    assert is_binary(executable)

    {output, status} =
      System.cmd(
        executable,
        node_args ++
          [
            "--erl",
            "+S 2:2 +SDcpu 1 +SDio 1",
            "-e",
            @reader,
            "--",
            @runtime,
            Base.encode64(:erlang.term_to_binary(env))
          ],
        stderr_to_stdout: true
      )

    assert status == 0, output
    :erlang.binary_to_term(Base.decode64!(output))
  end
end
