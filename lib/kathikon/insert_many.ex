defmodule Kathikon.InsertMany do
  @moduledoc false

  alias Kathikon.{Config, Job, Queue, Storage, Telemetry, Unique}

  @spec run(Enumerable.t(), keyword()) ::
          {:ok,
           %{
             inserted: non_neg_integer(),
             coalesced: non_neg_integer(),
             ids: [String.t()],
             errors: [{non_neg_integer(), term()}]
           }}
          | {:error, term()}
  def run(specs, opts) when is_list(opts) do
    with {:ok, chunk_size} <- chunk_size(opts) do
      write_specs(specs, chunk_size, opts)
    end
  end

  # ids and errors are collected as one list per chunk, newest first, and
  # flattened once in `summarize/1`, so a large batch is not quadratic.
  defp write_specs(specs, chunk_size, opts) do
    ctx = %{
      per_job?: Keyword.get(opts, :telemetry) == :per_job,
      on_error: Keyword.get(opts, :on_error, :continue),
      storage_opts: Keyword.take(opts, [:chunk_size, :history, :on_error])
    }

    acc = %{ids: [], errors: [], queues: MapSet.new(), coalesced: 0}

    specs
    |> Stream.with_index()
    |> Stream.map(fn {spec, index} -> {index, build_spec(spec)} end)
    |> Stream.chunk_every(chunk_size)
    |> Enum.reduce_while(acc, &reduce_chunk(&1, &2, ctx))
    |> summarize()
  end

  defp reduce_chunk(chunk, acc, ctx) do
    {ready, failed} = split_chunk(chunk)

    if failed != [] and ctx.on_error == :abort do
      {_index, reason} = hd(failed)
      {:halt, {:error, reason}}
    else
      write_ready(ready, %{acc | errors: [failed | acc.errors]}, ctx)
    end
  end

  defp write_ready([], acc, _ctx), do: {:cont, acc}

  defp write_ready(ready, acc, ctx) do
    queues = ensure_queues(ready, acc.queues)
    write_chunk(ready, %{acc | queues: queues}, ctx)
  end

  defp split_chunk(chunk) do
    {ready, failed} =
      Enum.reduce(chunk, {[], []}, fn
        {index, {:ok, job, unique}}, {ready, failed} ->
          {[{index, job, unique} | ready], failed}

        {index, {:error, reason}}, {ready, failed} ->
          {ready, [{index, reason} | failed]}
      end)

    {Enum.reverse(ready), Enum.reverse(failed)}
  end

  defp write_chunk(ready, acc, ctx) do
    jobs = Enum.map(ready, fn {_index, job, _unique} -> job end)
    uniques = Enum.map(ready, fn {_index, _job, unique} -> unique end)
    storage_opts = Keyword.put(ctx.storage_opts, :unique_opts, uniques)

    case Storage.insert_jobs(jobs, storage_opts) do
      {:ok, %{ids: chunk_ids, errors: chunk_errors}} ->
        indexes = ready |> Enum.map(fn {index, _job, _unique} -> index end) |> List.to_tuple()
        results = pair_results(jobs, chunk_ids, chunk_errors)
        coalesced = Enum.count(results, fn {job, id} -> id != job.id end)

        emit_chunk(results, coalesced, ctx.per_job?)

        {:cont,
         %{
           acc
           | ids: [chunk_ids | acc.ids],
             errors: [shift_errors(indexes, chunk_errors) | acc.errors],
             coalesced: acc.coalesced + coalesced
         }}

      {:error, reason} ->
        {:halt, {:error, reason}}
    end
  end

  # Storage returns one id per job that did not error, in input order. A job
  # whose own id comes back was written; any other id is the existing job it
  # coalesced into (earlier in this chunk, or already in storage).
  defp pair_results(jobs, chunk_ids, chunk_errors) do
    failed = MapSet.new(chunk_errors, fn {local_index, _reason} -> local_index end)

    jobs
    |> Enum.with_index()
    |> Enum.reject(fn {_job, local_index} -> MapSet.member?(failed, local_index) end)
    |> Enum.map(fn {job, _local_index} -> job end)
    |> Enum.zip(chunk_ids)
  end

  defp summarize({:error, reason}), do: {:error, reason}

  defp summarize(%{ids: ids, errors: errors, coalesced: coalesced}) do
    ids = ids |> Enum.reverse() |> Enum.concat()
    errors = errors |> Enum.reverse() |> Enum.concat()
    {:ok, %{inserted: length(ids), coalesced: coalesced, ids: ids, errors: errors}}
  end

  defp ensure_queues(ready, queues) do
    Enum.reduce(ready, queues, fn {_index, job, _unique}, queues ->
      if MapSet.member?(queues, job.queue) do
        queues
      else
        :ok = Queue.ensure_started(job.queue)
        MapSet.put(queues, job.queue)
      end
    end)
  end

  defp emit_chunk(results, coalesced, per_job?) do
    Telemetry.event(
      [:job, :inserted_many],
      %{count: length(results) - coalesced, coalesced: coalesced},
      %{}
    )

    if per_job?, do: Enum.each(results, &emit_job/1)
  end

  defp emit_job({%Job{id: id} = job, id}) do
    Telemetry.event([:job, :inserted], %{}, job_metadata(job, id))
  end

  defp emit_job({job, existing_id}) do
    Telemetry.event(
      [:job, :coalesced],
      %{count: 1},
      Map.put(job_metadata(job, existing_id), :submitted_queue, job.queue)
    )
  end

  defp job_metadata(job, id) do
    %{job_id: id, queue: job.queue, worker: job.worker, state: job.state}
  end

  defp shift_errors(indexes, errors) do
    Enum.map(errors, fn {local_index, reason} -> {elem(indexes, local_index), reason} end)
  end

  defp build_spec({worker, args}) when is_atom(worker) and is_map(args) do
    build_entry(worker, args, [])
  end

  defp build_spec({worker, args, opts}) when is_atom(worker) and is_map(args) and is_list(opts) do
    build_entry(worker, args, opts)
  end

  defp build_spec(%{worker: worker} = spec) when is_atom(worker) do
    args = Map.get(spec, :args, %{})
    opts = spec |> Map.drop([:worker, :args]) |> Map.to_list()
    build_entry(worker, args, opts)
  end

  defp build_spec(other), do: {:error, {:invalid_spec, other}}

  defp build_entry(worker, args, opts) do
    with {:ok, unique} <- resolve_unique(worker, opts),
         {:ok, opts} <- Kathikon.Timezone.normalize_opts(Keyword.delete(opts, :unique)),
         job = Job.build(worker, args, opts),
         {:ok, prepared} <- Unique.prepare(job, unique) do
      {:ok, job, prepared}
    end
  end

  # `insert/3` raises on invalid `unique:` options. Here one bad spec must not
  # lose the rest of the batch, so the error becomes a per-index result.
  defp resolve_unique(worker, opts) do
    {:ok, Unique.resolve(worker, opts)}
  rescue
    e in ArgumentError -> {:error, {:invalid_unique, Exception.message(e)}}
  end

  defp chunk_size(opts) do
    case Keyword.get(opts, :chunk_size, Config.insert_many_chunk_size()) do
      size when is_integer(size) and size > 0 -> {:ok, size}
      other -> {:error, {:invalid_chunk_size, other}}
    end
  end
end
