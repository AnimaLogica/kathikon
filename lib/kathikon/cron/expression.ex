defmodule Kathikon.Cron.Expression do
  @moduledoc """
  Parser and matcher for the cron expressions of `Kathikon.Cron`.

  The built-in scheduler uses this module to validate expressions at
  registration and to decide, on every tick, whether a schedule is due.
  `Kathikon.Scheduler.Quantum` uses it to validate expressions before it hands
  them to Quantum.

  ## Syntax

  An expression has five fields separated by whitespace:

  | Field         | Position | Allowed values                      |
  | ------------- | -------- | ----------------------------------- |
  | minute        | 1        | `*` or an integer from 0 to 59      |
  | hour          | 2        | `*` or an integer from 0 to 23      |
  | day of month  | 3        | `*` or an integer from 1 to 31      |
  | month         | 4        | `*` or an integer from 1 to 12      |
  | day of week   | 5        | `*` or an integer from 0 to 6       |

  Day of week 0 is Sunday and 6 is Saturday. Day 7 is rejected.

  Each field is either `*` (any value) or one integer. Ranges (`1-5`), steps
  (`*/15`), lists (`1,15`), month and weekday names (`JAN`, `MON`) and the
  `@reboot` macro are not supported and make the expression invalid. Leading
  whitespace, trailing whitespace and runs of whitespace are ignored. Integers
  such as `09` or `+9` are accepted and read as `9`. Use
  `Kathikon.Scheduler.Quantum` or your own adapter when you need the richer
  syntax.

  All five fields must match. This differs from Vixie cron, where a restricted
  day of month and a restricted day of week match when either one matches.

  ## Presets

  A preset expands to a five-field expression before parsing. Presets are case
  insensitive and ignore surrounding whitespace, so `"@Daily"` and `" @daily "`
  are the same as `"@daily"`.

  | Preset                  | Expands to    |
  | ----------------------- | ------------- |
  | `@hourly`               | `0 * * * *`   |
  | `@daily`, `@midnight`   | `0 0 * * *`   |
  | `@weekly`               | `0 0 * * 0`   |
  | `@monthly`              | `0 0 1 * *`   |
  | `@yearly`, `@annually`  | `0 0 1 1 *`   |

  ## Time zone

  Fields are matched against the current time in the zone set with
  `config :kathikon, timezone: "America/New_York"`, which defaults to
  `"Etc/UTC"`. See `Kathikon.Timezone`. A schedule fires at most once per
  minute. Around daylight saving changes:

    * When clocks go forward, a time in the skipped hour does not exist, so a
      schedule for that time does not fire that day.
    * When clocks go back, a time in the repeated hour occurs twice, and the
      schedule fires both times.

  ## Examples

      iex> Kathikon.Cron.Expression.parse("30 9 * * 1")
      {:ok, {30, 9, :any, :any, 1}}

      iex> Kathikon.Cron.Expression.valid?("*/5 * * * *")
      false

      iex> Kathikon.Cron.Expression.due?("30 9 * * *", nil, ~U[2026-11-27 09:30:15Z])
      true
  """

  @typedoc """
  One parsed cron field: `:any` for `*`, or the integer that must match.

  Examples: `:any`, `30`.
  """
  @type field :: :any | non_neg_integer()

  @typedoc """
  A parsed cron expression, a tuple of `{minute, hour, day_of_month, month,
  day_of_week}`.

  Example: `{0, 9, :any, :any, 1}` for `"0 9 * * 1"`, nine o'clock every Monday.
  """
  @type parsed ::
          {minute :: field(), hour :: field(), dom :: field(), mon :: field(), dow :: field()}

  @presets %{
    "@hourly" => "0 * * * *",
    "@daily" => "0 0 * * *",
    "@midnight" => "0 0 * * *",
    "@weekly" => "0 0 * * 0",
    "@monthly" => "0 0 1 * *",
    "@yearly" => "0 0 1 1 *",
    "@annually" => "0 0 1 1 *"
  }

  @doc """
  Expands a preset such as `@daily` to its five-field expression.

  Any string that is not a preset is returned unchanged, without trimming.
  A preset is matched case-insensitively and with surrounding whitespace
  removed.

  ## Arguments

    * `expression` - a string.

  ## Raises

  `FunctionClauseError` when `expression` is not a string.

  ## Examples

      iex> Kathikon.Cron.Expression.expand("@daily")
      "0 0 * * *"

      iex> Kathikon.Cron.Expression.expand(" @WEEKLY ")
      "0 0 * * 0"

      iex> Kathikon.Cron.Expression.expand("15 3 * * *")
      "15 3 * * *"

      iex> Kathikon.Cron.Expression.expand("@reboot")
      "@reboot"
  """
  @spec expand(String.t()) :: String.t()
  def expand(expression) when is_binary(expression) do
    Map.get(@presets, normalize_key(expression), expression)
  end

  @doc """
  Parses a cron expression into its five fields.

  Presets are expanded first. See the moduledoc for the accepted syntax.

  ## Arguments

    * `expression` - a string, a five-field expression or a preset.

  ## Returns

    * `{:ok, parsed}` with a `t:parsed/0` tuple.
    * `{:error, :invalid_cron}` for every rejected input: a field count other
      than five, a value that is not `*` or an integer (ranges, steps, lists,
      names), or an integer outside the field's range. It is the only error
      reason.

  ## Raises

  `FunctionClauseError` when `expression` is not a string.

  ## Examples

      iex> Kathikon.Cron.Expression.parse("0 9 * * *")
      {:ok, {0, 9, :any, :any, :any}}

      iex> Kathikon.Cron.Expression.parse("@monthly")
      {:ok, {0, 0, 1, :any, :any}}

      iex> Kathikon.Cron.Expression.parse("  5   4 *  * 0 ")
      {:ok, {5, 4, :any, :any, 0}}

      iex> Kathikon.Cron.Expression.parse("0 9 * *")
      {:error, :invalid_cron}

      iex> Kathikon.Cron.Expression.parse("60 * * * *")
      {:error, :invalid_cron}

      iex> Kathikon.Cron.Expression.parse("0 9 * * 7")
      {:error, :invalid_cron}

      iex> Kathikon.Cron.Expression.parse("0 9 * * MON")
      {:error, :invalid_cron}

      iex> Kathikon.Cron.Expression.parse("0 9 1,15 * *")
      {:error, :invalid_cron}
  """
  @spec parse(String.t()) :: {:ok, parsed()} | {:error, :invalid_cron}
  def parse(expression) when is_binary(expression) do
    expression
    |> expand()
    |> parse_fields()
  end

  @doc """
  Returns whether an expression parses.

  ## Arguments

    * `expression` - a string.

  ## Raises

  `FunctionClauseError` when `expression` is not a string.

  ## Examples

      iex> Kathikon.Cron.Expression.valid?("0 9 * * *")
      true

      iex> Kathikon.Cron.Expression.valid?("@yearly")
      true

      iex> Kathikon.Cron.Expression.valid?("not a cron")
      false
  """
  @spec valid?(String.t()) :: boolean()
  def valid?(expression) when is_binary(expression) do
    match?({:ok, _}, parse(expression))
  end

  @doc """
  Returns whether a schedule with this expression is due at `now`.

  A schedule is due when every field of the expression matches the minute of
  `now` in the configured timezone, and it did not already fire in that minute.
  The seconds of `now` are ignored.

  ## Arguments

    * `cron` - an expression string. An invalid expression is never due.
    * `last_fired` - the `DateTime` the schedule last fired at, or `nil`. Any
      other value is treated as `nil`.
    * `now` - the current `DateTime`, in any time zone.

  ## Raises

    * `FunctionClauseError` when `cron` is not a string or `now` is not a
      `DateTime`.
    * `ArgumentError` when the configured timezone is not a valid zone name.

  ## Examples

      iex> Kathikon.Cron.Expression.due?("0 9 * * *", nil, ~U[2026-11-27 09:00:42Z])
      true

      iex> Kathikon.Cron.Expression.due?("0 9 * * *", nil, ~U[2026-11-27 09:01:00Z])
      false

      iex> last = ~U[2026-11-27 09:00:01Z]
      iex> Kathikon.Cron.Expression.due?("0 9 * * *", last, ~U[2026-11-27 09:00:30Z])
      false
      iex> Kathikon.Cron.Expression.due?("0 9 * * *", last, ~U[2026-11-28 09:00:30Z])
      true

      iex> Kathikon.Cron.Expression.due?("* * * * 6", nil, ~U[2026-11-28 12:00:00Z])
      true
      iex> Kathikon.Cron.Expression.due?("* * * * 0", nil, ~U[2026-11-28 12:00:00Z])
      false

      iex> Kathikon.Cron.Expression.due?("bad", nil, ~U[2026-11-28 12:00:00Z])
      false
  """
  @spec due?(String.t(), DateTime.t() | nil, DateTime.t()) :: boolean()
  def due?(cron, last_fired, %DateTime{} = now) do
    case parse(cron) do
      {:ok, parsed} ->
        local_now = Kathikon.Timezone.to_local(now)

        last_minute =
          case last_fired do
            %DateTime{} = dt -> dt |> Kathikon.Timezone.to_local() |> to_minute()
            _ -> nil
          end

        current =
          {local_now.minute, local_now.hour, local_now.day, local_now.month, weekday(local_now)}

        now_minute = to_minute(local_now)

        matches?(current, parsed) and
          (is_nil(last_minute) or DateTime.compare(last_minute, now_minute) == :lt)

      _ ->
        false
    end
  end

  defp normalize_key(expression) do
    expression |> String.trim() |> String.downcase()
  end

  defp parse_fields(expression) do
    parts = String.split(expression, ~r/\s+/, trim: true)

    with true <- length(parts) == 5,
         [minute, hour, dom, mon, dow] <- Enum.map(parts, &parse_field/1),
         true <- valid_field?(minute, 0, 59),
         true <- valid_field?(hour, 0, 23),
         true <- valid_field?(dom, 1, 31),
         true <- valid_field?(mon, 1, 12),
         true <- valid_field?(dow, 0, 6) do
      {:ok, {minute, hour, dom, mon, dow}}
    else
      _ -> {:error, :invalid_cron}
    end
  end

  defp parse_field("*"), do: :any

  defp parse_field(value) do
    case Integer.parse(value) do
      {int, ""} -> int
      _ -> :invalid
    end
  end

  defp valid_field?(:any, _min, _max), do: true
  defp valid_field?(:invalid, _, _), do: false
  defp valid_field?(value, min, max) when is_integer(value), do: value >= min and value <= max
  defp valid_field?(_, _, _), do: false

  defp matches?({m, h, d, mo, w}, {cm, ch, cd, cmo, cw}) do
    field_match?(m, cm) and field_match?(h, ch) and field_match?(d, cd) and
      field_match?(mo, cmo) and field_match?(w, cw)
  end

  defp field_match?(_, :any), do: true
  defp field_match?(value, value), do: true
  defp field_match?(_, _), do: false

  defp weekday(%DateTime{} = dt) do
    case Date.day_of_week(DateTime.to_date(dt)) do
      7 -> 0
      day -> day
    end
  end

  defp to_minute(%DateTime{} = dt), do: %{dt | second: 0, microsecond: {0, 0}}
end
