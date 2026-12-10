defmodule ExStorageServiceCli.Commands.Ls do
  @moduledoc """
  List buckets or objects command.
  """

  alias ExStorageServiceCli.S3Client
  alias ExStorageServiceCli.Output
  alias ExStorageServiceCli.Commands.Failure
  alias ExStorageServiceSdk.S3.Paginator

  def run(_command, args, ctx) do
    {opts, rest, _} =
      OptionParser.parse(args,
        strict: [
          prefix: :string,
          delimiter: :string,
          max_keys: :integer,
          recursive: :boolean,
          help: :boolean
        ],
        aliases: [r: :recursive, h: :help]
      )

    if opts[:help] do
      help("ls")
    else
      client = S3Client.new(ctx)

      case rest do
        [] ->
          list_buckets(client, ctx)

        [target] ->
          {bucket, prefix} = parse_target(target)
          prefix = opts[:prefix] || prefix
          delimiter = if opts[:recursive], do: nil, else: opts[:delimiter] || "/"
          list_objects(client, bucket, prefix, delimiter, opts[:max_keys], ctx)

        _ ->
          Output.error("Too many arguments")
          help("ls")
          Failure.reported()
      end
    end
  end

  def help(_command) do
    IO.puts("""
    #{Output.color(IO.ANSI.bright())}ess ls#{Output.color(IO.ANSI.reset())} — List buckets or objects

    #{Output.color(IO.ANSI.bright())}USAGE#{Output.color(IO.ANSI.reset())}
        ess ls                       List all buckets
        ess ls <alias>/              List buckets on a named endpoint
        ess ls <bucket>              List objects in bucket (folder view)
        ess ls <bucket>/<prefix>     List objects with prefix
        ess ls s3://<bucket>/<prefix>

    #{Output.color(IO.ANSI.bright())}OPTIONS#{Output.color(IO.ANSI.reset())}
        --prefix <prefix>     Filter by prefix
        --delimiter <delim>   Delimiter (default: "/")
        -r, --recursive       List all objects recursively (no delimiter)
        --max-keys <n>        Entries per page
        --limit <n>           Cap total entries across pages
        --json                Output one page in legacy JSON format

    A plain object listing with --max-keys fetches one page. With --output or
    --limit, the listing can span multiple pages.

    #{Output.color(IO.ANSI.bright())}EXAMPLES#{Output.color(IO.ANSI.reset())}
        ess ls
        ess ls my-bucket
        ess ls my-bucket/images/
        ess ls s3://my-bucket --recursive
        ess ls my-bucket --json
    """)
  end

  defp list_buckets(client, ctx) do
    case S3Client.list_buckets(client) do
      {:ok, buckets} ->
        Output.render(buckets, ctx, fn data ->
          if data == [] do
            Output.info("No buckets found")
          else
            rows =
              Enum.map(data, fn b ->
                [b.name, Output.format_datetime(b.creation_date)]
              end)

            Output.table(["BUCKET", "CREATED"], rows)
            Output.info("\n#{length(data)} bucket(s)")
          end
        end)

      {:error, reason} ->
        Output.error("Failed to list buckets: #{Output.format_error(reason)}")
        Failure.reported()
    end
  end

  defp list_objects(client, bucket, prefix, delimiter, max_keys, ctx) do
    options = [prefix: prefix, delimiter: delimiter, max_keys: max_keys || 1000]

    result =
      if max_keys != nil || ctx[:json] || get_in(ctx, [:options, :output]) != nil do
        with {:ok, page} <- S3Client.list_objects(client, bucket, options) do
          Output.render(page, ctx, &print_page(&1.contents, &1.common_prefixes, prefix))
        end
      else
        print_all_pages(client, bucket, options)
      end

    case result do
      {:error, reason} ->
        Output.error("Failed to list objects in '#{bucket}': #{Output.format_error(reason)}")
        Failure.reported()

      result ->
        result
    end
  end

  defp print_all_pages(client, bucket, options) do
    fetch = fn _operation, input ->
      with {:ok, page} <-
             S3Client.list_objects(
               client,
               bucket,
               options ++
                 [strict_pagination: true, continuation_token: input["ContinuationToken"]]
             ) do
        {:ok,
         %{
           "Contents" => page.contents,
           "CommonPrefixes" => page.common_prefixes,
           "IsTruncated" => page.is_truncated,
           "NextContinuationToken" => page.next_continuation_token
         }}
      end
    end

    Paginator.pages("ListObjectsV2", %{}, fetch)
    |> Enum.reduce_while(:ok, fn
      {:ok, page}, :ok ->
        :ok = print_page(page["Contents"], page["CommonPrefixes"], options[:prefix])
        {:cont, :ok}

      {:error, _} = error, :ok ->
        {:halt, error}
    end)
  end

  defp print_page(contents, common_prefixes, prefix) do
    contents
    |> Enum.sort_by(& &1.key)
    |> Enum.each(fn obj ->
      datetime_str = Output.format_datetime_local(obj.last_modified)
      size_str = Output.format_bytes_short(obj.size) |> String.pad_leading(6)
      storage_class = if obj.storage_class == "", do: "STANDARD", else: obj.storage_class
      name = strip_prefix(obj.key, prefix)

      IO.puts("#{datetime_str} #{size_str} #{storage_class} #{name}")
    end)

    common_prefixes
    |> Enum.sort()
    |> Enum.each(fn cp ->
      datetime_str = Output.current_datetime_local()
      size_str = "0B" |> String.pad_leading(6)
      name = strip_prefix(cp, prefix)

      IO.puts("#{datetime_str} #{size_str} #{name}")
    end)
  end

  defp parse_target(target) do
    target = String.trim_leading(target, "s3://")

    case String.split(target, "/", parts: 2) do
      [bucket] -> {bucket, ""}
      [bucket, prefix] -> {bucket, prefix}
    end
  end

  defp strip_prefix(path, ""), do: path
  defp strip_prefix(path, nil), do: path

  defp strip_prefix(path, prefix) do
    case String.replace_prefix(path, prefix, "") do
      "" -> path
      relative -> relative
    end
  end
end
