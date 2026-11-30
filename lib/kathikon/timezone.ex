defmodule Kathikon.Timezone do
  @moduledoc """
  Time zone helpers for scheduling.

  Kathikon has one application time zone, an IANA name read from

      config :kathikon, timezone: "America/New_York"

  The default is `"Etc/UTC"`. Any other zone needs a time zone database:

      config :elixir, :time_zone_database, Tzdata.TimeZoneDatabase

  Kathikon depends on `tzdata`, so the database is available but is not set
  for you.

  ## Where the zone applies

    * Cron expressions and presets such as `@daily` match against the local
      time in this zone, see `Kathikon.Cron.Expression`.
    * A `NaiveDateTime` given as `:schedule_at` to `Kathikon.insert/3`, or as
      `:at` to `Kathikon.Scheduler.schedule/3`, is read as wall clock time in
      this zone. A `DateTime` keeps its own zone and is converted to UTC.
    * `:schedule_in` and `:in` are durations from the current UTC instant and
      do not depend on the zone.
    * Stored timestamps (`inserted_at`, `scheduled_at` and so on) are always
      UTC.

  The functions below read the zone on every call, so a change of the
  application environment takes effect at once. A name that the time zone
  database does not know makes `local_now/0` and `to_local/1` raise
  `ArgumentError`, and makes `to_utc/1` raise `CaseClauseError` for a naive time.

  ## Examples

      iex> Kathikon.Timezone.configured()
      "Etc/UTC"

      iex> Kathikon.Timezone.to_utc(~N[2026-12-25 09:00:00])
      {:ok, ~U[2026-12-25 09:00:00Z]}
  """

  @utc "Etc/UTC"

  @doc """
  Returns the configured IANA time zone name.

  Reads `config :kathikon, timezone: name`. The default is `"Etc/UTC"`.

  ## Examples

      iex> Kathikon.Timezone.configured()
      "Etc/UTC"

      iex> Application.put_env(:kathikon, :timezone, "Europe/Athens")
      iex> Kathikon.Timezone.configured()
      "Europe/Athens"
      iex> Application.delete_env(:kathikon, :timezone)
  """
  @spec configured() :: String.t()
  def configured, do: Kathikon.Config.timezone()

  @doc """
  Returns the current instant in UTC.

  ## Examples

      iex> Kathikon.Timezone.utc_now().time_zone
      "Etc/UTC"
  """
  @spec utc_now() :: DateTime.t()
  def utc_now, do: DateTime.utc_now()

  @doc """
  Returns the current time in the configured time zone.

  ## Raises

  `ArgumentError` when the configured zone is unknown to the time zone database.

  ## Examples

      iex> Kathikon.Timezone.local_now().time_zone
      "Etc/UTC"

      iex> Application.put_env(:kathikon, :timezone, "America/New_York")
      iex> Kathikon.Timezone.local_now().time_zone
      "America/New_York"
      iex> Application.delete_env(:kathikon, :timezone)
  """
  @spec local_now() :: DateTime.t()
  def local_now do
    case DateTime.now(configured()) do
      {:ok, dt} -> dt
      {:error, reason} -> raise ArgumentError, invalid_timezone_message(configured(), reason)
    end
  end

  @doc """
  Converts a `DateTime` to the configured time zone.

  The instant stays the same, only the wall clock representation changes.

  ## Arguments

    * `utc` - a `DateTime` in any zone. UTC is the usual input.

  ## Raises

  `ArgumentError` when the configured zone is unknown to the time zone database.

  ## Examples

      iex> Application.put_env(:kathikon, :timezone, "America/New_York")
      iex> local = Kathikon.Timezone.to_local(~U[2026-12-25 14:00:00Z])
      iex> {local.hour, local.time_zone}
      {9, "America/New_York"}
      iex> Application.delete_env(:kathikon, :timezone)

      iex> Application.put_env(:kathikon, :timezone, "Not/AZone")
      iex> Kathikon.Timezone.to_local(~U[2026-12-25 14:00:00Z])
      ** (ArgumentError) invalid Kathikon timezone "Not/AZone": :time_zone_not_found
  """
  @spec to_local(DateTime.t()) :: DateTime.t()
  def to_local(%DateTime{} = utc) do
    case DateTime.shift_zone(utc, configured()) do
      {:ok, local} -> local
      {:error, reason} -> raise ArgumentError, invalid_timezone_message(configured(), reason)
    end
  end

  @doc """
  Converts a wall clock time or a `DateTime` to UTC.

  A `NaiveDateTime` is read as wall clock time in the configured zone. A
  `DateTime` is shifted from its own zone, so the configured zone does not
  matter for it.

  ## Arguments

    * `time` - a `NaiveDateTime` or a `DateTime`.

  ## Returns

    * `{:ok, utc}` with a `DateTime` in `"Etc/UTC"`.
    * `{:error, :ambiguous_local_time}` for a naive time that does not exist in
      the configured zone because clocks skip it (a daylight saving gap). The
      name is misleading: the time is missing, not ambiguous.
    * `{:error, reason}` when a `DateTime` cannot be shifted to UTC, for
      example when the time zone database lacks its zone.

  A naive time that occurs twice, when clocks go back, is not an error. The
  first occurrence (the one before the change) is used.

  ## Examples

      iex> Kathikon.Timezone.to_utc(~N[2026-12-25 09:00:00])
      {:ok, ~U[2026-12-25 09:00:00Z]}

      iex> Application.put_env(:kathikon, :timezone, "America/New_York")
      iex> Kathikon.Timezone.to_utc(~N[2026-12-25 09:00:00])
      {:ok, ~U[2026-12-25 14:00:00Z]}
      iex> Kathikon.Timezone.to_utc(~N[2026-11-01 01:30:00])
      {:ok, ~U[2026-11-01 05:30:00Z]}
      iex> Kathikon.Timezone.to_utc(~N[2026-03-08 02:30:00])
      {:error, :ambiguous_local_time}
      iex> Application.delete_env(:kathikon, :timezone)

      iex> {:ok, athens} = DateTime.new(~D[2026-07-01], ~T[12:00:00], "Europe/Athens")
      iex> Kathikon.Timezone.to_utc(athens)
      {:ok, ~U[2026-07-01 09:00:00Z]}
  """
  @spec to_utc(NaiveDateTime.t() | DateTime.t()) :: {:ok, DateTime.t()} | {:error, term()}
  def to_utc(%NaiveDateTime{} = naive) do
    case DateTime.from_naive(naive, configured()) do
      {:ok, local} ->
        shift_to_utc(local)

      {:ambiguous, dt, _other} ->
        shift_to_utc(dt)

      {:gap, _start, _ending} ->
        {:error, :ambiguous_local_time}
    end
  end

  def to_utc(%DateTime{} = dt), do: shift_to_utc(dt)

  @doc """
  Converts the `:schedule_at` option to UTC and leaves other options alone.

  `Kathikon.insert/3` and the built-in scheduler call this before they build a
  job.

  ## Arguments

    * `opts` - a keyword list of insert options.

  ## Returns

    * `{:ok, opts}` with `:schedule_at` replaced by a UTC `DateTime`. Without
      `:schedule_at`, or with `nil`, the options come back unchanged.
    * `{:error, {:invalid_schedule_at, reason}}` when the value cannot be
      converted, with the `reason` of `to_utc/1`.

  ## Raises

  `FunctionClauseError` when `:schedule_at` is neither `nil`, a `DateTime` nor a
  `NaiveDateTime`.

  ## Examples

      iex> Kathikon.Timezone.normalize_opts(queue: :default, schedule_at: ~N[2026-12-25 09:00:00])
      {:ok, [schedule_at: ~U[2026-12-25 09:00:00Z], queue: :default]}

      iex> Kathikon.Timezone.normalize_opts(queue: :default)
      {:ok, [queue: :default]}

      iex> Application.put_env(:kathikon, :timezone, "America/New_York")
      iex> Kathikon.Timezone.normalize_opts(schedule_at: ~N[2026-03-08 02:30:00])
      {:error, {:invalid_schedule_at, :ambiguous_local_time}}
      iex> Application.delete_env(:kathikon, :timezone)
  """
  @spec normalize_opts(keyword()) :: {:ok, keyword()} | {:error, {:invalid_schedule_at, term()}}
  def normalize_opts(opts) do
    case Keyword.get(opts, :schedule_at) do
      nil ->
        {:ok, opts}

      at ->
        case normalize_schedule_at(at) do
          {:ok, utc} -> {:ok, Keyword.put(opts, :schedule_at, utc)}
          {:error, reason} -> {:error, {:invalid_schedule_at, reason}}
        end
    end
  end

  @doc """
  Converts a schedule target to UTC for storage and comparison.

  The same as `to_utc/1`, restricted to the two types that `:schedule_at`
  accepts.

  ## Arguments

    * `at` - a `NaiveDateTime` (wall clock in the configured zone) or a
      `DateTime`.

  ## Returns

  `{:ok, utc}` or `{:error, reason}`, see `to_utc/1`.

  ## Examples

      iex> Kathikon.Timezone.normalize_schedule_at(~N[2026-12-25 09:00:00])
      {:ok, ~U[2026-12-25 09:00:00Z]}

      iex> Kathikon.Timezone.normalize_schedule_at(~U[2026-12-25 09:00:00Z])
      {:ok, ~U[2026-12-25 09:00:00Z]}
  """
  @spec normalize_schedule_at(term()) :: {:ok, DateTime.t()} | {:error, term()}
  def normalize_schedule_at(%NaiveDateTime{} = naive), do: to_utc(naive)
  def normalize_schedule_at(%DateTime{} = dt), do: shift_to_utc(dt)
  def normalize_schedule_at(other), do: {:error, {:not_a_datetime, other}}

  defp shift_to_utc(%DateTime{} = dt) do
    case DateTime.shift_zone(dt, @utc) do
      {:ok, utc} -> {:ok, utc}
      {:error, reason} -> {:error, reason}
    end
  end

  defp invalid_timezone_message(tz, reason) do
    "invalid Kathikon timezone #{inspect(tz)}: #{inspect(reason)}"
  end
end
