defmodule ExStorageServiceCli.Commands.Cp do
  @moduledoc """
  Copy files between local filesystem and S3.

  Supports:
    - Local → S3 (upload)
    - S3 → Local (download)
    - S3 → S3 (copy)
  """

  alias ExStorageServiceCli.S3Client
  alias ExStorageServiceCli.Output
  alias ExStorageServiceCli.Commands.Failure
  alias ExStorageServiceCli.Transfer.{Engine, Sink}

  def run(_command, args, ctx) do
    {opts, rest, _} =
      OptionParser.parse(args,
        strict: [
          content_type: :string,
          recursive: :boolean,
          help: :boolean
        ],
        aliases: [r: :recursive, h: :help]
      )

    if opts[:help] do
      help("cp")
    else
      case rest do
        [src, dst] ->
          client = S3Client.new(ctx)
          execute_copy(client, src, dst, opts, ctx)

        _ ->
          Output.error("Expected exactly 2 arguments: <source> <destination>")
          help("cp")
          Failure.reported()
      end
    end
  rescue
    _error in File.Error ->
      {:error, ExStorageServiceSdk.Error.new(:client, "Local file operation failed")}
  end

  def help(_command) do
    IO.puts("""
    #{Output.color(IO.ANSI.bright())}ess cp#{Output.color(IO.ANSI.reset())} — Copy files between local and S3

    #{Output.color(IO.ANSI.bright())}USAGE#{Output.color(IO.ANSI.reset())}
        ess cp <source> <destination> [options]

    #{Output.color(IO.ANSI.bright())}COPY DIRECTIONS#{Output.color(IO.ANSI.reset())}
        Local → S3:   ess cp ./file.txt s3://bucket/key
        S3 → Local:   ess cp s3://bucket/key ./file.txt
        S3 → S3:      ess cp s3://bucket1/key1 s3://bucket2/key2

    #{Output.color(IO.ANSI.bright())}OPTIONS#{Output.color(IO.ANSI.reset())}
        --content-type <type>   Set content type (upload only)
        -r, --recursive         Copy directories recursively
        --concurrency <n>       Concurrent files for native recursive copies
        -h, --help              Show help

    #{Output.color(IO.ANSI.bright())}EXAMPLES#{Output.color(IO.ANSI.reset())}
        ess cp ./photo.jpg s3://my-bucket/images/photo.jpg
        ess cp s3://my-bucket/data.csv ./data.csv
        ess cp -r ./folder s3://my-bucket/folder
        ess cp -r s3://my-bucket/folder ./folder
        ess cp -r s3://bucket1/folder/ s3://bucket2/dest/
        ess cp -r ./reports/ store/my-bucket/reports/ --concurrency 4
    """)
  end

  defp execute_copy(client, src, dst, opts, ctx) do
    src_s3? = String.starts_with?(src, "s3://")
    dst_s3? = String.starts_with?(dst, "s3://")
    recursive? = Keyword.get(opts, :recursive, false)

    cond do
      !src_s3? && dst_s3? ->
        cond do
          not File.exists?(src) ->
            Output.error("Local file not found: #{src}")
            Failure.reported()

          File.dir?(src) && !recursive? ->
            Output.error("Directory copy requires --recursive flag: #{src}")
            Failure.reported()

          recursive? ->
            upload_recursive(client, src, dst, opts, ctx)

          true ->
            upload(client, src, dst, opts, ctx)
        end

      src_s3? && !dst_s3? ->
        if recursive? do
          download_recursive(client, src, dst, ctx)
        else
          download(client, src, dst, ctx)
        end

      src_s3? && dst_s3? ->
        if recursive? do
          s3_copy_recursive(client, src, dst, ctx)
        else
          s3_copy(client, src, dst, ctx)
        end

      true ->
        Output.error("At least one argument must be an S3 path (s3://bucket/key)")
        Failure.reported()
    end
  end

  defp upload(client, local_path, s3_path, opts, ctx) do
    if File.exists?(local_path) do
      upload_file(client, local_path, s3_path, opts, ctx)
    else
      Output.error("Local file not found: #{local_path}")
      Failure.reported()
    end
  end

  defp upload_file(client, local_path, s3_path, opts, ctx) do
    {bucket, key} = parse_s3_path(s3_path)

    # If the S3 key ends with /, append the filename
    key =
      if String.ends_with?(key, "/") || key == "" do
        key <> Path.basename(local_path)
      else
        key
      end

    upload_opts =
      if opts[:content_type] do
        [input: %{"ContentType" => opts[:content_type]}]
      else
        []
      end

    case Engine.upload_file(S3Client.context(client), bucket, key, local_path, upload_opts) do
      {:ok, result} ->
        file_size = result.bytes

        if ctx.json do
          IO.puts(
            JSON.encode!(%{
              status: "ok",
              operation: "upload",
              source: local_path,
              destination: s3_path,
              size: file_size,
              etag: result.etag
            })
          )
        else
          Output.success(
            "Uploaded #{local_path} → s3://#{bucket}/#{key} (#{Output.format_bytes(file_size)})"
          )
        end

      {:error, reason} ->
        Output.error("Upload failed: #{Output.format_error(reason)}")
        Failure.reported()
    end
  end

  defp upload_recursive(client, local_path, s3_path, opts, ctx) do
    if File.regular?(local_path) do
      upload(client, local_path, s3_path, opts, ctx)
    else
      with {:ok, files} <- list_local_files_recursive(local_path) do
        if files == [] do
          Output.info("No files to upload in #{local_path}")
        else
          {bucket, dst_prefix} = parse_s3_path(s3_path)

          each_until_error(files, fn file ->
            rel_path = relative_local_path(file, local_path)

            dst_key =
              if dst_prefix == "" do
                rel_path
              else
                prefix = String.trim_trailing(dst_prefix, "/")
                prefix <> "/" <> rel_path
              end

            upload_opts =
              if opts[:content_type] do
                [input: %{"ContentType" => opts[:content_type]}]
              else
                []
              end

            case Engine.upload_file(S3Client.context(client), bucket, dst_key, file, upload_opts) do
              {:ok, result} ->
                file_size = result.bytes

                if ctx.json do
                  IO.puts(
                    JSON.encode!(%{
                      status: "ok",
                      operation: "upload",
                      source: file,
                      destination: "s3://#{bucket}/#{dst_key}",
                      size: file_size,
                      etag: result.etag
                    })
                  )
                else
                  Output.success(
                    "Uploaded #{file} → s3://#{bucket}/#{dst_key} (#{Output.format_bytes(file_size)})"
                  )
                end

              {:error, reason} ->
                Output.error("Upload failed for #{file}: #{Output.format_error(reason)}")
                Failure.reported()
            end
          end)
        end
      end
    end
  end

  defp download(client, s3_path, local_path, ctx) do
    {bucket, key} = parse_s3_path(s3_path)

    # If local path is a directory, append the object key basename
    local_path =
      if File.dir?(local_path) do
        Path.join(local_path, Path.basename(key))
      else
        local_path
      end

    case Engine.download_file(S3Client.context(client), bucket, key, local_path) do
      {:ok, result} ->
        file_size = result.bytes

        if ctx.json do
          IO.puts(
            JSON.encode!(%{
              status: "ok",
              operation: "download",
              source: s3_path,
              destination: local_path,
              size: file_size
            })
          )
        else
          Output.success(
            "Downloaded s3://#{bucket}/#{key} → #{local_path} (#{Output.format_bytes(file_size)})"
          )
        end

      {:error, :not_found} ->
        Output.error("Object not found: s3://#{bucket}/#{key}")
        Failure.reported()

      {:error, reason} ->
        Output.error("Download failed: #{Output.format_error(reason)}")
        Failure.reported()
    end
  end

  defp download_recursive(client, s3_path, local_dir, ctx) do
    {bucket, src_prefix} = parse_s3_path(s3_path)

    case list_all_objects(client, bucket, src_prefix) do
      {:ok, []} ->
        Output.info("No objects found with prefix: s3://#{bucket}/#{src_prefix}")

      {:ok, objects} ->
        each_until_error(objects, fn obj ->
          rel_key = relative_key(obj.key, src_prefix)

          if rel_key != "" do
            with {:ok, local_path} <- Sink.map(local_dir, rel_key) do
              case Engine.download_file(S3Client.context(client), bucket, obj.key, local_path) do
                {:ok, result} ->
                  file_size = result.bytes

                  if ctx.json do
                    IO.puts(
                      JSON.encode!(%{
                        status: "ok",
                        operation: "download",
                        source: "s3://#{bucket}/#{obj.key}",
                        destination: local_path,
                        size: file_size
                      })
                    )
                  else
                    Output.success(
                      "Downloaded s3://#{bucket}/#{obj.key} → #{local_path} (#{Output.format_bytes(file_size)})"
                    )
                  end

                {:error, reason} ->
                  Output.error("Download failed for #{obj.key}: #{Output.format_error(reason)}")
                  Failure.reported()
              end
            end
          end
        end)

      {:error, reason} ->
        Output.error("Failed to list S3 directory: #{Output.format_error(reason)}")
        Failure.reported()
    end
  end

  defp s3_copy(client, src_path, dst_path, ctx) do
    {src_bucket, src_key} = parse_s3_path(src_path)
    {dst_bucket, dst_key} = parse_s3_path(dst_path)

    # If dst key ends with /, append source basename
    dst_key =
      if String.ends_with?(dst_key, "/") || dst_key == "" do
        dst_key <> Path.basename(src_key)
      else
        dst_key
      end

    case S3Client.copy_object(client, src_bucket, src_key, dst_bucket, dst_key) do
      :ok ->
        if ctx.json do
          IO.puts(
            JSON.encode!(%{
              status: "ok",
              operation: "copy",
              source: src_path,
              destination: "s3://#{dst_bucket}/#{dst_key}"
            })
          )
        else
          Output.success("Copied s3://#{src_bucket}/#{src_key} → s3://#{dst_bucket}/#{dst_key}")
        end

      {:error, reason} ->
        Output.error("Copy failed: #{Output.format_error(reason)}")
        Failure.reported()
    end
  end

  defp s3_copy_recursive(client, src_path, dst_path, ctx) do
    {src_bucket, src_prefix} = parse_s3_path(src_path)
    {dst_bucket, dst_prefix} = parse_s3_path(dst_path)

    case list_all_objects(client, src_bucket, src_prefix) do
      {:ok, []} ->
        Output.info("No objects found to copy: s3://#{src_bucket}/#{src_prefix}")

      {:ok, objects} ->
        each_until_error(objects, fn obj ->
          rel_key = relative_key(obj.key, src_prefix)

          if rel_key != "" do
            dst_key =
              if dst_prefix == "" do
                rel_key
              else
                prefix = String.trim_trailing(dst_prefix, "/")
                prefix <> "/" <> rel_key
              end

            case S3Client.copy_object(client, src_bucket, obj.key, dst_bucket, dst_key) do
              :ok ->
                if ctx.json do
                  IO.puts(
                    JSON.encode!(%{
                      status: "ok",
                      operation: "copy",
                      source: "s3://#{src_bucket}/#{obj.key}",
                      destination: "s3://#{dst_bucket}/#{dst_key}"
                    })
                  )
                else
                  Output.success(
                    "Copied s3://#{src_bucket}/#{obj.key} → s3://#{dst_bucket}/#{dst_key}"
                  )
                end

              {:error, reason} ->
                Output.error("Copy failed for #{obj.key}: #{Output.format_error(reason)}")
                Failure.reported()
            end
          end
        end)

      {:error, reason} ->
        Output.error("Failed to list S3 directory: #{Output.format_error(reason)}")
        Failure.reported()
    end
  end

  # Helpers

  defp each_until_error(items, function) do
    Enum.reduce_while(items, :ok, fn item, :ok ->
      case function.(item) do
        {:error, _error} = error -> {:halt, error}
        result when result in [:ok, nil] -> {:cont, :ok}
      end
    end)
  end

  defp list_local_files_recursive(path) do
    cond do
      File.dir?(path) ->
        case File.ls(path) do
          {:ok, children} ->
            Enum.reduce_while(children, {:ok, []}, fn child, {:ok, files} ->
              case list_local_files_recursive(Path.join(path, child)) do
                {:ok, nested} -> {:cont, {:ok, files ++ nested}}
                {:error, _error} = error -> {:halt, error}
              end
            end)

          {:error, _} ->
            {:error,
             ExStorageServiceSdk.Error.new(:client, "Local source directory could not be read")}
        end

      File.regular?(path) ->
        {:ok, [path]}

      true ->
        {:ok, []}
    end
  end

  def relative_local_path(file_path, base_path) do
    if file_path == base_path do
      Path.basename(file_path)
    else
      base_dir = if String.ends_with?(base_path, "/"), do: base_path, else: base_path <> "/"
      String.trim_leading(file_path, base_dir)
    end
  end

  defp list_all_objects(client, bucket, prefix) do
    list_all_objects_paginated(client, bucket, prefix, nil, [])
  end

  defp list_all_objects_paginated(client, bucket, prefix, token, acc) do
    opts = [prefix: prefix, delimiter: nil]
    opts = if token, do: opts ++ [continuation_token: token], else: opts

    case S3Client.list_objects(client, bucket, opts) do
      {:ok, %{contents: contents, is_truncated: true, next_continuation_token: next_token}}
      when is_binary(next_token) and next_token != "" ->
        list_all_objects_paginated(client, bucket, prefix, next_token, acc ++ contents)

      {:ok, %{contents: contents}} ->
        {:ok, acc ++ contents}

      {:error, reason} ->
        {:error, reason}
    end
  end

  def relative_key(key, src_prefix) do
    cond do
      src_prefix == "" ->
        key

      String.ends_with?(src_prefix, "/") ->
        if String.starts_with?(key, src_prefix) do
          String.trim_leading(key, src_prefix)
        else
          key
        end

      true ->
        if key == src_prefix do
          Path.basename(key)
        else
          prefix_with_slash = src_prefix <> "/"

          if String.starts_with?(key, prefix_with_slash) do
            String.trim_leading(key, prefix_with_slash)
          else
            dir_prefix = Path.dirname(src_prefix)

            if dir_prefix == "." || dir_prefix == "/" do
              key
            else
              String.trim_leading(key, dir_prefix <> "/")
            end
          end
        end
    end
  end

  defp parse_s3_path(path) do
    path = String.trim_leading(path, "s3://")

    case String.split(path, "/", parts: 2) do
      [bucket] -> {bucket, ""}
      [bucket, key] -> {bucket, key}
    end
  end
end
