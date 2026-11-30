# Optional: compiled only when Phoenix LiveDashboard is present.
if Code.ensure_loaded?(Phoenix.LiveDashboard.PageBuilder) do
  defmodule Kathikon.LiveDashboard.Page do
    @moduledoc """
    A Phoenix LiveDashboard page that shows Kathikon queue health and controls jobs.

    The page adds a **Kathikon** tab to LiveDashboard. It reads and changes state
    only through `Kathikon.Dashboard`, so it has no control path of its own and runs
    in whichever VM serves the LiveDashboard. Use it when the Phoenix app and
    Kathikon run on the same node. For another node, use `mix kathikon.ops --node`
    or `Kathikon.Dashboard.RPC`.

    ## Availability

    The module is defined only when `Phoenix.LiveDashboard.PageBuilder` is loaded
    while Kathikon compiles. `phoenix_live_dashboard` is an optional dependency of
    Kathikon: the host application must list it, and it must be compiled before
    Kathikon. If you add it to an app that already compiled Kathikon, run
    `mix deps.compile kathikon --force`. Without the dependency the rest of
    Kathikon is unchanged and `Kathikon.LiveDashboard.Page` does not exist.

    ## Setup

    Register the page in the router next to the `live_dashboard/2` call:

        live_dashboard "/dashboard",
          metrics: MyAppWeb.Telemetry,
          additional_pages: [kathikon: Kathikon.LiveDashboard.Page],
          allow_destructive_actions: true

    Open `/dashboard/kathikon`. Put the route behind the same authentication as the
    rest of `/dashboard`.

    ## Options

    The page takes no options of its own. It follows one LiveDashboard option:

      * `:allow_destructive_actions` - boolean, default `false` (LiveDashboard's
        default). When `false`, the controls that change state are disabled:
        **Pause all** or **Resume all**, **Kill all**, the per-queue **Pause** or
        **Resume** buttons and the per-job **Retry** buttons. Browsing, filtering and
        the job detail view work either way.

    The key under `:additional_pages` (`:kathikon` above) sets the URL path segment.
    The menu label is always "Kathikon".

    ## What the page shows

      * **Pause all** or **Resume all**. The label is "Resume all" when every queue
        is paused. The button calls `Kathikon.Dashboard.pause_all/0` or
        `Kathikon.Dashboard.resume_all/0`.
      * **Kill all**. Calls `Kathikon.Dashboard.cancel_jobs/0`: it cancels every job
        in the `:scheduled`, `:available` or `:claimed` state. Jobs in `:running` are
        left alone, and `:retryable` jobs are rejected by the state machine.
      * **Job queue summary**. One row per queue from
        `Kathikon.Dashboard.queue_summary/1`, with counts by tab and a **Pause** or
        **Resume** button that toggles that queue.
      * **Filters**. The tabs `available`, `executing`, `retryable` and `completed`.
        Clicking the active tab clears it. The text box keeps the jobs of the current
        page whose id, state, queue or worker name contains the text (case
        insensitive). It does not search other pages.
      * **Jobs**. Up to 50 jobs per page, newest first, with id (last six characters),
        state, queue, worker, attempts and timestamp. **Previous** and **Next**
        appear when more than 50 jobs match the tab. **Retry** calls
        `Kathikon.Dashboard.retry_job/2`. It is enabled for states where
        `Kathikon.Dashboard.actions_for_state/1` lists `:retry`.
      * **Job detail**. Clicking a row opens a window with every job field, the
        history events and a text box to copy. **Close** or the Escape key closes it.

    LiveDashboard refreshes the page on its refresh interval, which reloads the queue
    table, the jobs and the open detail view.

    ## Examples

    The page renders through `dashboard/1`, which can also be used on its own:

        iex> import Phoenix.LiveViewTest
        iex> html =
        ...>   render_component(&Kathikon.LiveDashboard.Page.dashboard/1, %{
        ...>     queues: [],
        ...>     jobs: []
        ...>   })
        iex> html =~ "Job queue summary" and html =~ "No jobs."
        true

    See `docs/guides/live-dashboard.md` for a step-by-step setup and
    `examples/live_dashboard_ops.exs` for a demo that needs no Phoenix app.
    """

    use Phoenix.LiveDashboard.PageBuilder

    alias Kathikon.Dashboard

    @cache_ttl_ms 2_000
    @job_limit 50
    @filters [:available, :executing, :retryable, :completed]
    @job_fields [
      :id,
      :queue,
      :worker,
      :args,
      :state,
      :result,
      :error,
      :last_error,
      :parent_job_id,
      :batch_id,
      :rerun_of,
      :original_job_id,
      :claimant,
      :priority,
      :max_attempts,
      :attempts,
      :attempt,
      :scheduled_at,
      :available_at,
      :inserted_at,
      :claimed_at,
      :started_at,
      :completed_at,
      :failed_at,
      :discarded_at,
      :cancelled_at,
      :node,
      :errors,
      :result_mode
    ]

    @impl true
    def menu_link(_session, _capabilities) do
      {:ok, "Kathikon"}
    end

    @impl true
    def mount(_params, _session, socket) do
      {:ok,
       socket
       |> assign(filter: nil, query: "", job_offset: 0)
       |> load()}
    end

    @impl true
    def handle_refresh(socket) do
      {:noreply, load(socket)}
    end

    @impl true
    def handle_event("toggle_pause_all", _params, socket) do
      if socket.assigns.all_paused do
        Dashboard.resume_all()
      else
        Dashboard.pause_all()
      end

      {:noreply, load(socket)}
    end

    def handle_event("toggle_queue", %{"queue" => queue}, socket) do
      toggle_queue(queue)
      {:noreply, load(socket)}
    end

    def handle_event("kill_all", _params, socket) do
      _ = Dashboard.cancel_jobs()
      {:noreply, load(socket)}
    end

    def handle_event("filter", %{"tab" => tab}, socket) do
      filter = filter_tab(tab)

      filter =
        if socket.assigns.filter == filter do
          nil
        else
          filter
        end

      {:noreply, socket |> assign(filter: filter, job_offset: 0) |> load()}
    end

    def handle_event("search", %{"query" => query}, socket) do
      {:noreply, socket |> assign(query: query, job_offset: 0) |> load()}
    end

    def handle_event("job_page", %{"offset" => offset}, socket) do
      {:noreply, socket |> assign(job_offset: parse_offset(offset)) |> load()}
    end

    def handle_event("retry", %{"id" => id}, socket) do
      _ = Dashboard.retry_job(id)
      {:noreply, load(socket)}
    end

    def handle_event("show_job", %{"id" => id}, socket) do
      {:noreply, assign(socket, :job_detail, job_detail(id))}
    end

    def handle_event("close_job", _params, socket) do
      {:noreply, assign(socket, :job_detail, nil)}
    end

    @impl true
    def render(assigns) do
      assigns = assign(assigns, :destructive, assigns.page.allow_destructive_actions)

      ~H"""
      <.dashboard
        queues={@queues}
        jobs={@jobs}
        filter={@filter}
        query={@query}
        all_paused={@all_paused}
        destructive={@destructive}
        job_total={@job_total}
        job_offset={@job_offset}
        job_limit={@job_limit}
        job_detail={assigns[:job_detail]}
      />
      """
    end

    @doc """
    Renders the Kathikon dashboard: controls, queue table, filters, jobs and detail view.

    This is a function component. `render/1` builds its attributes from the page
    state. It has no state of its own, so the buttons only send events
    (`toggle_pause_all`, `kill_all`, `toggle_queue`, `filter`, `search`, `job_page`,
    `retry`, `show_job`, `close_job`) to the LiveView that renders it. The page module
    handles them, except `toggle_publisher`.

    A queue row is a map with `:queue`, `:paused`, `:available`, `:executing`,
    `:retryable`, `:completed`, `:cancelled`, `:failed`, `:discarded` and `:total`.
    A job row is a map with `:id`, `:state`, `:queue`, `:worker`, `:attempts_label`
    and `:timestamp`. See `Kathikon.Dashboard.queue_summary/1` and
    `Kathikon.Dashboard.list_jobs/1` for the sources.

    The job detail is `nil` or the map returned by `job_detail/1`.

    ## Examples

        iex> queues = [
        ...>   %{queue: :default, paused: false, available: 1, executing: 0, retryable: 0,
        ...>     completed: 0, cancelled: 0, failed: 0, discarded: 0, total: 1}
        ...> ]
        iex> jobs = [
        ...>   %{id: "0123456789abcdef", state: :available, queue: :default,
        ...>     worker: MyApp.EmailWorker, attempts_label: "0/3", timestamp: nil}
        ...> ]
        iex> import Phoenix.LiveViewTest
        iex> html =
        ...>   render_component(&Kathikon.LiveDashboard.Page.dashboard/1, %{
        ...>     queues: queues,
        ...>     jobs: jobs,
        ...>     job_total: 1
        ...>   })
        iex> html =~ "Pause all" and html =~ "abcdef" and html =~ "EmailWorker"
        true
        iex> disabled =
        ...>   render_component(&Kathikon.LiveDashboard.Page.dashboard/1, %{
        ...>     queues: queues,
        ...>     jobs: jobs,
        ...>     destructive: false
        ...>   })
        iex> disabled =~ "disabled"
        true
    """
    @spec dashboard(map()) :: Phoenix.LiveView.Rendered.t()
    attr(:queues, :list, required: true, doc: "Queue rows for the summary table.")

    attr(:jobs, :list,
      required: true,
      doc: "Job rows for the jobs table, already filtered and paged."
    )

    attr(:filter, :any,
      default: nil,
      doc: "The active tab: `nil`, `:available`, `:executing`, `:retryable` or `:completed`."
    )

    attr(:query, :string, default: "", doc: "The text in the search box.")

    attr(:all_paused, :boolean,
      default: false,
      doc: "When `true`, the first button reads \"Resume all\" instead of \"Pause all\"."
    )

    attr(:destructive, :boolean,
      default: true,
      doc:
        "When `false`, the pause, kill and retry buttons are disabled. `render/1` sets it from `:allow_destructive_actions`."
    )

    attr(:show_publisher, :boolean,
      default: false,
      doc:
        "When `true`, shows a publisher button that sends `toggle_publisher`. The page module does not handle that event."
    )

    attr(:publisher_on, :boolean,
      default: false,
      doc:
        "With `:show_publisher`, labels the button \"Stop publisher\" instead of \"Start publisher\"."
    )

    attr(:job_total, :integer,
      default: 0,
      doc: "Number of jobs that match the tab, across all pages."
    )

    attr(:job_offset, :integer, default: 0, doc: "Number of jobs skipped before this page.")
    attr(:job_limit, :integer, default: 50, doc: "Page size.")

    attr(:job_detail, :any,
      default: nil,
      doc: "`nil` or the map from `job_detail/1`. A map opens the detail window."
    )

    def dashboard(assigns) do
      assigns = assign(assigns, :filters, @filters)

      ~H"""
      <section class="kathikon-dash">
        <div class="kathikon-actions">
          <button
            type="button"
            phx-click="toggle_pause_all"
            class={if(@all_paused, do: "kathikon-btn resume", else: "kathikon-btn pause")}
            disabled={!@destructive}
          >
            {if @all_paused, do: "Resume all", else: "Pause all"}
          </button>
          <button
            type="button"
            phx-click="kill_all"
            class="kathikon-btn kill"
            disabled={!@destructive}
          >
            Kill all
          </button>
          <button
            :if={@show_publisher}
            type="button"
            phx-click="toggle_publisher"
            class={if(@publisher_on, do: "kathikon-btn kill", else: "kathikon-btn resume")}
          >
            {if @publisher_on, do: "Stop publisher", else: "Start publisher"}
          </button>
        </div>

        <h2>Job queue summary</h2>
        <div class="kathikon-table-wrap">
          <table>
            <thead>
              <tr>
                <th>Queue</th>
                <th>Paused</th>
                <th class="num">Available</th>
                <th class="num">Executing</th>
                <th class="num">Retryable</th>
                <th class="num">Completed</th>
                <th class="num">Cancelled</th>
                <th class="num">Failed</th>
                <th class="num">Discarded</th>
                <th class="num">Total</th>
                <th></th>
              </tr>
            </thead>
            <tbody>
              <tr :for={row <- @queues}>
                <td>{row.queue}</td>
                <td>{row.paused}</td>
                <td class="num">{row.available}</td>
                <td class="num">{row.executing}</td>
                <td class="num">{row.retryable}</td>
                <td class="num">{row.completed}</td>
                <td class="num">{row.cancelled}</td>
                <td class="num">{row.failed}</td>
                <td class="num">{row.discarded}</td>
                <td class="num">{row.total}</td>
                <td>
                  <button
                    type="button"
                    phx-click="toggle_queue"
                    phx-value-queue={row.queue}
                    class={if(row.paused, do: "kathikon-btn resume", else: "kathikon-btn pause")}
                    disabled={!@destructive}
                  >
                    {if row.paused, do: "Resume", else: "Pause"}
                  </button>
                </td>
              </tr>
            </tbody>
          </table>
        </div>

        <nav class="kathikon-filters">
          <button
            :for={tab <- @filters}
            type="button"
            phx-click="filter"
            phx-value-tab={tab}
            class={if(@filter == tab, do: "on", else: nil)}
          >
            {tab}
          </button>
          <form phx-change="search" class="kathikon-search">
            <input
              type="text"
              name="query"
              value={@query}
              placeholder="Filter jobs"
              phx-debounce="200"
            />
          </form>
        </nav>

        <h2>Jobs</h2>
        <div class="kathikon-table-wrap">
          <table>
            <thead>
              <tr>
                <th>ID</th>
                <th>State</th>
                <th>Queue</th>
                <th>Worker</th>
                <th>Attempts</th>
                <th>Timestamp</th>
                <th></th>
              </tr>
            </thead>
            <tbody>
              <tr :for={job <- @jobs} class="kathikon-job" phx-click="show_job" phx-value-id={job.id}>
                <td class="mono" title={job.id}>{short_id(job.id)}</td>
                <td>{job.state}</td>
                <td>{job.queue}</td>
                <td>{worker_label(job.worker)}</td>
                <td>{job.attempts_label}</td>
                <td>{format_timestamp(job.timestamp)}</td>
                <td>
                  <button
                    type="button"
                    phx-click="retry"
                    phx-value-id={job.id}
                    class="kathikon-btn retry"
                    disabled={!@destructive or :retry not in Dashboard.actions_for_state(job.state)}
                  >
                    Retry
                  </button>
                </td>
              </tr>
            </tbody>
          </table>
          <p :if={@jobs == []} class="kathikon-empty">No jobs.</p>
        </div>
        <div :if={@job_total > @job_limit} class="kathikon-pager">
          <span>
            Showing {@job_offset + 1}–{min(@job_offset + @job_limit, @job_total)} of {@job_total}
          </span>
          <button
            type="button"
            phx-click="job_page"
            phx-value-offset={max(@job_offset - @job_limit, 0)}
            disabled={@job_offset == 0}
          >
            Previous
          </button>
          <button
            type="button"
            phx-click="job_page"
            phx-value-offset={@job_offset + @job_limit}
            disabled={@job_offset + @job_limit >= @job_total}
          >
            Next
          </button>
        </div>
        <div :if={@job_detail} class="kathikon-modal" phx-window-keydown="close_job" phx-key="escape">
          <button type="button" class="kathikon-modal-backdrop" phx-click="close_job" aria-label="Close">
          </button>
          <div class="kathikon-modal-card">
            <div class="kathikon-modal-head">
              <h2>Job {@job_detail.job.id}</h2>
              <button type="button" class="kathikon-btn retry" phx-click="close_job">Close</button>
            </div>
            <table class="kathikon-detail-fields">
              <tbody>
                <tr :for={{key, value} <- detail_fields(@job_detail.job)}>
                  <th>{key}</th>
                  <td>{value}</td>
                </tr>
              </tbody>
            </table>
            <h3>History</h3>
            <p :if={@job_detail.history == []} class="kathikon-empty">No history events.</p>
            <pre :for={event <- @job_detail.history} class="kathikon-detail-event">{format_detail_value(event)}</pre>
            <h3>Copy</h3>
            <textarea class="kathikon-detail-copy" readonly rows="14" spellcheck="false">{@job_detail.text}</textarea>
          </div>
        </div>
      </section>

      <style type="text/css">
        .kathikon-dash { font-family: ui-sans-serif, system-ui, sans-serif; color: #1a1a1a; }
        .kathikon-dash h2 { font-size: 1.15rem; margin: 1.25rem 0 0.5rem; }
        .kathikon-actions { display: flex; gap: 0.5rem; flex-wrap: wrap; margin-bottom: 0.75rem; }
        .kathikon-btn { border: 0; color: #fff; font-weight: 700; letter-spacing: 0.04em; text-transform: uppercase; font-size: 0.75rem; padding: 0.45rem 0.7rem; cursor: pointer; }
        .kathikon-btn:disabled { opacity: 0.45; cursor: not-allowed; }
        .kathikon-btn.pause { background: #e67e22; }
        .kathikon-btn.resume { background: #1e8449; }
        .kathikon-btn.kill { background: #c0392b; }
        .kathikon-btn.retry { background: #1a5276; text-transform: none; letter-spacing: 0; font-weight: 600; }
        .kathikon-filters { display: flex; gap: 0.85rem; align-items: center; flex-wrap: wrap; margin: 0.85rem 0; }
        .kathikon-filters button { background: none; border: 0; color: #1a5276; cursor: pointer; padding: 0; font-size: 0.95rem; }
        .kathikon-filters button.on { font-weight: 700; text-decoration: underline; }
        .kathikon-search input { border: 1px solid #c5cdd6; padding: 0.3rem 0.5rem; min-width: 14rem; }
        .kathikon-table-wrap { overflow: auto; border: 1px solid #d5dbe3; background: #fff; }
        .kathikon-dash table { width: 100%; border-collapse: collapse; font-size: 0.92rem; }
        .kathikon-dash th, .kathikon-dash td { padding: 0.45rem 0.7rem; border-bottom: 1px solid #e6ebf1; text-align: left; }
        .kathikon-dash th { background: #f7f9fb; font-weight: 600; }
        .kathikon-dash .num { text-align: right; }
        .kathikon-dash .mono { font-family: ui-monospace, monospace; }
        .kathikon-empty { margin: 0.5rem 0.7rem; color: #5c5c5c; }
        .kathikon-pager { display: flex; gap: 0.75rem; align-items: center; margin-top: 0.6rem; color: #3d3d3d; }
        .kathikon-pager button { border: 1px solid #c5cdd6; background: #fff; padding: 0.3rem 0.6rem; cursor: pointer; }
        .kathikon-pager button:disabled { opacity: 0.45; cursor: not-allowed; }
        .kathikon-job { cursor: pointer; }
        .kathikon-job:hover { background: #f4f8fb; }
        .kathikon-modal { position: fixed; inset: 0; z-index: 40; display: flex; align-items: flex-start; justify-content: center; padding: 2rem 1rem; }
        .kathikon-modal-backdrop { position: absolute; inset: 0; border: 0; background: rgba(20, 24, 28, 0.45); cursor: pointer; }
        .kathikon-modal-card { position: relative; z-index: 1; width: min(46rem, 100%); max-height: calc(100vh - 4rem); overflow: auto; background: #fff; border: 1px solid #d5dbe3; padding: 1rem 1.1rem 1.25rem; user-select: text; -webkit-user-select: text; }
        .kathikon-modal-head { display: flex; justify-content: space-between; gap: 1rem; align-items: center; }
        .kathikon-modal-head h2 { margin: 0; word-break: break-all; }
        .kathikon-detail-fields { margin-top: 0.75rem; }
        .kathikon-detail-fields th { width: 11rem; vertical-align: top; }
        .kathikon-detail-fields td, .kathikon-detail-event, .kathikon-detail-copy { font-family: ui-monospace, monospace; white-space: pre-wrap; word-break: break-word; user-select: text; -webkit-user-select: text; }
        .kathikon-detail-event { margin: 0 0 0.5rem; padding: 0.45rem 0.6rem; background: #f7f9fb; border: 1px solid #e6ebf1; }
        .kathikon-detail-copy { width: 100%; box-sizing: border-box; margin-top: 0.35rem; border: 1px solid #c5cdd6; padding: 0.5rem; }
      </style>
      """
    end

    @typedoc """
    A row of the queue table.

    It has the fields of `t:Kathikon.Dashboard.queue_row/0` that the page shows,
    flattened:

      * `:queue`: the queue name.
      * `:paused`: `true` when the queue is paused.
      * `:ui_counts`: the counts by tab, as in `t:Kathikon.Dashboard.ui_counts/0`.
      * `:available`, `:executing`, `:retryable`, `:completed`, `:cancelled`,
        `:failed`, `:discarded`: the same counts, one key each.
      * `:total`: all jobs in the queue.

    Example:

        %{
          queue: :default,
          paused: false,
          ui_counts: %{available: 2, executing: 0, completed: 10, retryable: 0,
                       cancelled: 0, failed: 0, discarded: 0},
          available: 2,
          executing: 0,
          retryable: 0,
          completed: 10,
          cancelled: 0,
          failed: 0,
          discarded: 0,
          total: 12
        }
    """
    @type queue_table_row :: %{
            queue: atom(),
            paused: boolean(),
            ui_counts: Dashboard.ui_counts(),
            available: non_neg_integer(),
            executing: non_neg_integer(),
            retryable: non_neg_integer(),
            completed: non_neg_integer(),
            cancelled: non_neg_integer(),
            failed: non_neg_integer(),
            discarded: non_neg_integer(),
            total: non_neg_integer()
          }

    @typedoc """
    A page of jobs for the jobs table, returned by `visible_jobs/3`.

      * `:jobs`: the rows, as in `t:Kathikon.Dashboard.job_row/0`.
      * `:total`: number of jobs that match the tab, before the text filter.
      * `:offset`: the offset used.
      * `:limit`: the page size, `50`.

    Example: `%{jobs: [], total: 0, offset: 0, limit: 50}`.
    """
    @type job_page :: %{
            jobs: [Dashboard.job_row()],
            total: non_neg_integer(),
            offset: non_neg_integer(),
            limit: pos_integer()
          }

    @typedoc """
    The job detail shown in the detail window, returned by `job_detail/1`.

      * `:job`: the job as a map, see `t:Kathikon.Dashboard.job_map/0`.
      * `:history`: the job's history events.
      * `:text`: the job and history formatted for copying.

    Example: `%{job: %{attempt: 0, id: "5b0c7f1e8a2d4c36b9e1f07a3d5c8e24"}, history: [], text: "..."}`
    (job map shortened).
    """
    @type job_detail :: %{job: Dashboard.job_map(), history: [map()], text: String.t()}

    @doc """
    Returns the queue table rows, sorted and limited, with a short cache.

    The rows come from `Kathikon.Dashboard.queue_summary/1`. LiveDashboard table
    components can use this as a row fetcher. The page itself reads fresh rows on
    every load and does not call it.

    ## Arguments

      * `params` - a map with the optional keys `:sort_by` (a key of
        `t:queue_table_row/0`, default `:queue`), `:sort_dir` (`:asc` or `:desc`, or the
        strings `"asc"` and `"desc"`, default `:asc`) and `:limit` (a positive integer,
        default: all rows). The keys may be atoms or strings. Any other value for
        `params` is treated as an empty map.
      * `node` - ignored. LiveDashboard passes the selected node.
      * `state` - `nil`, or the state returned by an earlier call. Rows younger than
        2 seconds are reused instead of read again.

    ## Returns

    `{rows, total, state}`: the sorted and limited `t:queue_table_row/0` list, the
    number of rows before `:limit` was applied, and the state to pass to the next
    call. If the queue summary cannot be read, `rows` is empty and `total` is `0`.

    ## Examples

        iex> alias Kathikon.LiveDashboard.Page
        iex> {rows, total, {cached, _fetched_at}} =
        ...>   Page.fetch_queues(%{sort_by: :queue, sort_dir: :desc, limit: 2}, node(), nil)
        iex> {Enum.map(rows, & &1.queue), total, length(cached)}
        {[:priority, :integration], 3, 3}
        iex> {all_rows, 3, _state} = Page.fetch_queues(%{}, node(), {cached, System.monotonic_time(:millisecond)})
        iex> Enum.map(all_rows, & &1.queue)
        [:default, :integration, :priority]
    """
    @spec fetch_queues(term(), node(), nil | {[queue_table_row()], integer()}) ::
            {[queue_table_row()], non_neg_integer(), {[queue_table_row()], integer()}}
    def fetch_queues(params, _node, state) do
      {rows, state} = cached_rows(state)
      sorted = sort_rows(rows, params)

      {Enum.take(sorted, row_limit(params, length(sorted))), length(sorted), state}
    end

    @doc """
    Shortens a job id to its last six characters, for the jobs table.

    ## Arguments

      * `id` - the job id. A string, or any value that implements `String.Chars`
        (it is converted with `to_string/1`).

    ## Returns

    The last six characters of the id, or the whole id when it is shorter.

    ## Examples

        iex> Kathikon.LiveDashboard.Page.short_id("5b0c7f1e8a2d4c36b9e1f07a3d5c8e24")
        "5c8e24"
        iex> Kathikon.LiveDashboard.Page.short_id("abc")
        "abc"
        iex> Kathikon.LiveDashboard.Page.short_id(123_456_789)
        "456789"
    """
    @spec short_id(String.t() | String.Chars.t()) :: String.t()
    def short_id(id) when is_binary(id), do: String.slice(id, -6, 6)
    def short_id(id), do: id |> to_string() |> short_id()

    @doc """
    Returns the display name of a worker: the last segment of the module name.

    ## Arguments

      * `worker` - the worker module, or any other term.

    ## Returns

    The last segment of the module name as a string. Any term that is not an atom
    gives `inspect/1` of the term.

    ## Raises

    `ArgumentError` when `worker` is an atom that is not an Elixir module name, for
    example `:my_worker`.

    ## Examples

        iex> Kathikon.LiveDashboard.Page.worker_label(MyApp.EmailWorker)
        "EmailWorker"
        iex> Kathikon.LiveDashboard.Page.worker_label("not-a-module")
        "\\"not-a-module\\""
    """
    @spec worker_label(term()) :: String.t()
    def worker_label(worker) when is_atom(worker) do
      worker |> Module.split() |> List.last()
    end

    def worker_label(worker), do: inspect(worker)

    @doc """
    Formats a timestamp for the jobs table as `YYYY-MM-DD HH:MM:SS`.

    The time is shown as stored, in UTC, with no time zone conversion.

    ## Arguments

      * `datetime` - a `t:DateTime.t/0`, or any other value for a missing timestamp.

    ## Returns

    The formatted string. Any value that is not a `DateTime`, such as `nil`, gives
    a dash character (U+2014).

    ## Examples

        iex> Kathikon.LiveDashboard.Page.format_timestamp(~U[2026-06-23 19:20:00.123456Z])
        "2026-06-23 19:20:00"
        iex> Kathikon.LiveDashboard.Page.format_timestamp(nil) == "\\u2014"
        true
    """
    @spec format_timestamp(term()) :: String.t()
    def format_timestamp(%DateTime{} = datetime) do
      Calendar.strftime(datetime, "%Y-%m-%d %H:%M:%S")
    end

    def format_timestamp(_), do: "—"

    @doc """
    Returns one page of jobs for the jobs table.

    The page holds at most 50 jobs, newest first. `filter` selects the jobs through
    `Kathikon.Dashboard.list_jobs/1`. `query` then removes rows from that page: it
    does not search other pages, and `:total` counts the jobs before it was applied.

    ## Arguments

      * `filter` - `nil` for all jobs, or a tab from `Kathikon.Dashboard.state_tabs/0`
        (the page offers `:available`, `:executing`, `:retryable` and `:completed`).
      * `query` - a string. Keeps rows whose id, state, queue or worker name contains
        it, ignoring case. `""` keeps all rows.
      * `offset` - number of jobs to skip. A non-negative integer, or a string that
        holds one. Anything else counts as `0`. Default `0`.

    ## Returns

    A `t:job_page/0`. When the jobs cannot be read, it has no jobs, `total: 0` and
    `limit: 50`.

    ## Raises

    `FunctionClauseError` when `query` is not a string.

    ## Examples

        iex> {:ok, job} = Kathikon.insert(MyApp.EmailWorker, %{})
        iex> {:ok, _other} = Kathikon.insert(MyApp.ReportWorker, %{})
        iex> page = Kathikon.LiveDashboard.Page.visible_jobs(nil, "")
        iex> {length(page.jobs), page.total, page.offset, page.limit}
        {2, 2, 0, 50}
        iex> %{jobs: [match], total: 2} = Kathikon.LiveDashboard.Page.visible_jobs(:available, "EMAIL")
        iex> match.id == job.id
        true
        iex> Kathikon.LiveDashboard.Page.visible_jobs(:completed, "").total
        0
        iex> Kathikon.LiveDashboard.Page.visible_jobs(nil, "", "1").offset
        1
        iex> Kathikon.LiveDashboard.Page.visible_jobs(nil, "", -1).offset
        0
    """
    @spec visible_jobs(atom() | nil, String.t(), non_neg_integer() | String.t()) :: job_page()
    def visible_jobs(filter, query, offset \\ 0) when is_binary(query) do
      offset = parse_offset(offset)

      opts =
        [limit: @job_limit, offset: offset, order: :newest]
        |> then(fn opts ->
          if filter, do: Keyword.put(opts, :tab, filter), else: opts
        end)

      case Dashboard.list_jobs(opts) do
        {:ok, %{jobs: jobs, total: total, offset: offset, limit: limit}} ->
          %{
            jobs: Enum.filter(jobs, &query_match?(&1, query)),
            total: total,
            offset: offset,
            limit: limit
          }

        _ ->
          %{jobs: [], total: 0, offset: offset, limit: @job_limit}
      end
    end

    defp load(socket) do
      queues = current_queues()
      page = visible_jobs(socket.assigns.filter, socket.assigns.query, socket.assigns.job_offset)

      assign(socket,
        queues: queues,
        all_paused: queues != [] and Enum.all?(queues, & &1.paused),
        jobs: page.jobs,
        job_total: page.total,
        job_offset: page.offset,
        job_limit: page.limit
      )
      |> refresh_open_detail()
    end

    defp parse_offset(offset) when is_integer(offset) and offset >= 0, do: offset

    defp parse_offset(offset) when is_binary(offset) do
      case Integer.parse(offset) do
        {n, ""} when n >= 0 -> n
        _ -> 0
      end
    end

    defp parse_offset(_), do: 0

    @doc """
    Loads the data for the job detail window.

    ## Arguments

      * `id` - the job id (`t:String.t/0`).

    ## Returns

    A `t:job_detail/0`, or `nil` when the job cannot be fetched (it does not exist,
    or storage failed).

    ## Examples

        iex> {:ok, job} = Kathikon.insert(MyApp.EmailWorker, %{"to" => "a@example.com"})
        iex> detail = Kathikon.LiveDashboard.Page.job_detail(job.id)
        iex> {detail.job.id == job.id, detail.text =~ "a@example.com"}
        {true, true}
        iex> Kathikon.LiveDashboard.Page.job_detail("missing")
        nil
    """
    @spec job_detail(String.t()) :: job_detail() | nil
    def job_detail(id) when is_binary(id) do
      case Dashboard.fetch_job(id) do
        {:ok, %{job: job, history: history}} ->
          %{
            job: job,
            history: history,
            text: detail_text(job, history)
          }

        _ ->
          nil
      end
    end

    @doc """
    Lists the fields of a job map as `{key, text}` pairs for the detail window.

    The known job fields come first, in a fixed order. Keys that are not known
    fields follow. A field the map lacks is listed with the text `"nil"`. Values are
    formatted with `format_detail_value/1`.

    ## Arguments

      * `job` - a job map, as in `t:Kathikon.Dashboard.job_map/0`.

    ## Returns

    A list of `{atom(), String.t()}`.

    ## Examples

        iex> {:ok, job} = Kathikon.insert(MyApp.EmailWorker, %{})
        iex> %{job: job_map} = Kathikon.LiveDashboard.Page.job_detail(job.id)
        iex> fields = Kathikon.LiveDashboard.Page.detail_fields(job_map)
        iex> {hd(fields), List.keyfind(fields, :state, 0), List.keyfind(fields, :queue, 0)}
        {{:id, job.id}, {:state, "available"}, {:queue, "default"}}
        iex> Kathikon.LiveDashboard.Page.detail_fields(%{extra: 1}) |> List.last()
        {:extra, "1"}
    """
    @spec detail_fields(map()) :: [{atom(), String.t()}]
    def detail_fields(job) when is_map(job) do
      keys = @job_fields ++ (Map.keys(job) -- @job_fields)

      Enum.map(keys, fn key ->
        {key, format_detail_value(Map.get(job, key))}
      end)
    end

    @doc """
    Formats one job field value as text for the detail window.

    ## Arguments

      * `value` - any term.

    ## Returns

    A string. `nil` gives `"nil"`. A `t:DateTime.t/0` gives ISO 8601. A string is
    returned unchanged. An atom gives its name, and an integer its digits. Any other
    term (maps, lists, floats, tuples) is formatted with `inspect/2` using
    `pretty: true` and no size limit.

    ## Examples

        iex> alias Kathikon.LiveDashboard.Page
        iex> Page.format_detail_value(nil)
        "nil"
        iex> Page.format_detail_value(~U[2026-06-23 19:20:00Z])
        "2026-06-23T19:20:00Z"
        iex> Page.format_detail_value("text")
        "text"
        iex> Page.format_detail_value(:available)
        "available"
        iex> Page.format_detail_value(3)
        "3"
        iex> Page.format_detail_value(%{"to" => "a@example.com"})
        "%{\\"to\\" => \\"a@example.com\\"}"
    """
    @spec format_detail_value(term()) :: String.t()
    def format_detail_value(nil), do: "nil"
    def format_detail_value(%DateTime{} = datetime), do: DateTime.to_iso8601(datetime)
    def format_detail_value(value) when is_binary(value), do: value
    def format_detail_value(value) when is_atom(value), do: Atom.to_string(value)
    def format_detail_value(value) when is_integer(value), do: Integer.to_string(value)

    def format_detail_value(value),
      do: inspect(value, pretty: true, limit: :infinity, printable_limit: :infinity)

    defp detail_text(job, history) do
      """
      #{inspect(job, pretty: true, limit: :infinity, printable_limit: :infinity)}

      history:
      #{inspect(history, pretty: true, limit: :infinity, printable_limit: :infinity)}
      """
    end

    defp refresh_open_detail(socket) do
      case socket.assigns[:job_detail] do
        %{job: %{id: id}} when is_binary(id) -> assign(socket, :job_detail, job_detail(id))
        _ -> socket
      end
    end

    @doc """
    Pauses a queue that is running, or resumes a queue that is paused.

    This is what the per-queue button does.

    ## Arguments

      * `queue` - the queue name, as an atom or a string. A string must name an atom
        that already exists. Anything else, including an unknown name, is ignored.

    ## Returns

    `:ok`.

    ## Examples

        iex> :ok = Kathikon.resume_queue(:integration)
        iex> Kathikon.LiveDashboard.Page.toggle_queue(:integration)
        :ok
        iex> Kathikon.Dashboard.queue_status(:integration).paused
        true
        iex> Kathikon.LiveDashboard.Page.toggle_queue("integration")
        :ok
        iex> Kathikon.Dashboard.queue_status(:integration).paused
        false
        iex> Kathikon.LiveDashboard.Page.toggle_queue("no_such_queue_name_xyz")
        :ok
    """
    @spec toggle_queue(term()) :: :ok
    def toggle_queue(queue) do
      case queue_atom(queue) do
        nil ->
          :ok

        queue ->
          if Dashboard.queue_status(queue).paused do
            Dashboard.resume_queue(queue)
          else
            Dashboard.pause_queue(queue)
          end
      end
    end

    defp queue_atom(queue) when is_atom(queue), do: queue

    defp queue_atom(queue) when is_binary(queue) do
      String.to_existing_atom(queue)
    rescue
      ArgumentError -> nil
    end

    defp queue_atom(_), do: nil

    defp current_queues do
      {rows, _state} = fresh_rows()
      rows
    end

    defp query_match?(_job, ""), do: true

    defp query_match?(job, query) do
      needle = String.downcase(query)

      [job.id, job.state, job.queue, worker_label(job.worker)]
      |> Enum.map(&to_string/1)
      |> Enum.map(&String.downcase/1)
      |> Enum.any?(&String.contains?(&1, needle))
    end

    defp filter_tab(tab) when is_binary(tab) do
      case Enum.find(@filters, &(Atom.to_string(&1) == tab)) do
        nil -> nil
        filter -> filter
      end
    end

    defp cached_rows({rows, fetched_at}) do
      if monotonic_ms() - fetched_at < @cache_ttl_ms do
        {rows, {rows, fetched_at}}
      else
        fresh_rows()
      end
    end

    defp cached_rows(_state), do: fresh_rows()

    defp fresh_rows do
      rows = queue_rows()
      {rows, {rows, monotonic_ms()}}
    end

    defp monotonic_ms, do: System.monotonic_time(:millisecond)

    defp queue_rows do
      case Dashboard.queue_summary() do
        {:ok, rows} -> Enum.map(rows, &table_row/1)
        _ -> []
      end
    end

    defp table_row(row) do
      counts = row.ui_counts

      %{
        queue: row.queue,
        paused: row.paused,
        ui_counts: counts,
        available: counts.available,
        executing: counts.executing,
        retryable: counts.retryable,
        completed: counts.completed,
        cancelled: counts.cancelled,
        failed: counts.failed,
        discarded: counts.discarded,
        total: row.total
      }
    end

    defp sort_rows(rows, params) do
      field = param(params, :sort_by, :queue)
      dir = param(params, :sort_dir, :asc)

      Enum.sort_by(rows, &Map.get(&1, field, &1.queue), sort_sorter(dir))
    end

    defp row_limit(params, default) do
      case param(params, :limit, default) do
        n when is_integer(n) and n > 0 -> n
        _ -> default
      end
    end

    defp param(params, key, default) when is_map(params) do
      Map.get(params, key) || Map.get(params, Atom.to_string(key), default)
    end

    defp param(_params, _key, default), do: default

    defp sort_sorter(:desc), do: :desc
    defp sort_sorter("desc"), do: :desc
    defp sort_sorter(_), do: :asc
  end
end
