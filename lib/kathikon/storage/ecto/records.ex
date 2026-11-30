if Code.ensure_loaded?(Ecto.Schema) do
  defmodule Kathikon.Storage.Ecto.JobRecord do
    @moduledoc false
    use Ecto.Schema

    @primary_key {:id, :string, autogenerate: false}
    schema "kathikon_jobs" do
      field(:queue, :string)
      field(:worker, :string)
      field(:state, :string)
      field(:priority, :integer, default: 0)
      field(:available_at, :utc_datetime_usec)
      field(:scheduled_at, :utc_datetime_usec)
      field(:inserted_at, :utc_datetime_usec)
      field(:finished_at, :utc_datetime_usec)
      field(:batch_id, :string)
      field(:parent_job_id, :string)
      field(:unique_fingerprint, :string)
      field(:payload, :binary)
    end
  end

  defmodule Kathikon.Storage.Ecto.HistoryRecord do
    @moduledoc false
    use Ecto.Schema

    @primary_key {:id, :string, autogenerate: false}
    schema "kathikon_history" do
      field(:job_id, :string)
      field(:inserted_at, :utc_datetime_usec)
      field(:payload, :binary)
    end
  end

  defmodule Kathikon.Storage.Ecto.BatchRecord do
    @moduledoc false
    use Ecto.Schema

    @primary_key {:batch_id, :string, autogenerate: false}
    schema "kathikon_batches" do
      field(:parent_job_id, :string)
      field(:status, :string)
      field(:payload, :binary)
    end
  end

  defmodule Kathikon.Storage.Ecto.ScheduleRecord do
    @moduledoc false
    use Ecto.Schema

    @primary_key {:id, :string, autogenerate: false}
    schema "kathikon_schedules" do
      field(:last_fired_at, :utc_datetime_usec)
      field(:payload, :binary)
    end
  end
end
