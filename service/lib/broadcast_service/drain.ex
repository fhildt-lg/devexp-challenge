defmodule BroadcastService.Drain do
  @moduledoc """
  Coordinates graceful SIGTERM drain without causing a client reconnect storm.

  Placed last in `BroadcastService.Supervisor` so OTP calls `terminate(:shutdown, state)`
  here **first** while `Bandit`, `BroadcastService.Backplane.Redis`, and `BroadcastService.Hub`
  are still running:

  1. Flips a lock-free `:atomics` flag so `GET /healthz` immediately responds `503`
     (`status: "draining"`) and new `GET /ws` upgrades are rejected with `503`.
  2. Waits `readiness_delay_ms` so the load balancer observes `503` and removes this
     replica from rotation while existing WebSockets keep receiving broadcasts.
  3. Snapshots active WebSocket PIDs from `Hub`, shuffles them, and schedules
     staggered RFC 6455 `1001` ("going away") closes evenly across `window_ms`.
  4. Waits until all local WebSockets close (or `window_ms + close_grace` elapses),
     then returns so OTP tears down `Bandit`, `Redis` (`Presence` HDEL), and `Hub`.
  """

  use GenServer

  require Logger

  alias BroadcastService.Hub

  @type flag :: :atomics.atomics_ref()

  @type drain_config :: %{
          readiness_delay_ms: non_neg_integer(),
          window_ms: pos_integer(),
          close_grace_ms: pos_integer()
        }

  @default_poll_interval_ms 25

  @doc """
  Creates an isolated, lock-free drain flag initialized to healthy (`false`).
  """
  @spec new_flag() :: flag()
  def new_flag do
    :atomics.new(1, signed: false)
  end

  @doc """
  Returns `true` if the replica is currently draining.
  """
  @spec draining?(flag() | nil) :: boolean()
  def draining?(nil), do: false
  def draining?(flag), do: :atomics.get(flag, 1) == 1

  @doc """
  Marks the drain flag as active (`true`).
  """
  @spec mark_draining(flag()) :: :ok
  def mark_draining(flag) do
    :atomics.put(flag, 1, 1)
  end

  @doc """
  Computes evenly spaced close delays (in milliseconds) across `[0, window_ms]`
  for `count` connections.
  """
  @spec compute_delays(non_neg_integer(), pos_integer()) :: [non_neg_integer()]
  def compute_delays(0, _window_ms), do: []
  def compute_delays(1, _window_ms), do: [0]

  def compute_delays(count, window_ms)
      when is_integer(count) and count >= 2 and is_integer(window_ms) and window_ms > 0 do
    for idx <- 0..(count - 1) do
      div(idx * window_ms, count - 1)
    end
  end

  @doc """
  Returns a supervisor child spec whose `:shutdown` timeout accommodates the
  configured drain sequence so OTP does not forcefully kill the drainer.
  """
  @spec child_spec(keyword()) :: Supervisor.child_spec()
  def child_spec(opts) do
    config = Keyword.fetch!(opts, :config)
    id = Keyword.get(opts, :id, Keyword.get(opts, :name, __MODULE__))

    shutdown_timeout =
      config.readiness_delay_ms + config.window_ms + config.close_grace_ms + 1_000

    %{
      id: id,
      start: {__MODULE__, :start_link, [opts]},
      restart: :permanent,
      shutdown: shutdown_timeout,
      type: :worker
    }
  end

  @doc """
  Starts the graceful drain coordinator linked to the caller.
  """
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    {gen_opts, init_opts} = Keyword.split(opts, [:name])
    GenServer.start_link(__MODULE__, init_opts, gen_opts)
  end

  @doc """
  Synchronously executes the drain sequence on a running `Drain` process.

  Idempotent: subsequent calls (including supervisor `:shutdown` teardown)
  become no-ops once drain has completed.
  """
  @spec drain_now(GenServer.server()) :: :ok
  def drain_now(server \\ __MODULE__) do
    GenServer.call(server, :drain_now, :infinity)
  end

  @impl GenServer
  def init(opts) do
    Process.flag(:trap_exit, true)
    config = Keyword.fetch!(opts, :config)

    state = %{
      flag: Keyword.fetch!(opts, :flag),
      hub: Keyword.fetch!(opts, :hub),
      node_id: Keyword.fetch!(opts, :node_id),
      readiness_delay_ms: config.readiness_delay_ms,
      window_ms: config.window_ms,
      close_grace_ms: config.close_grace_ms,
      poll_interval_ms: Keyword.get(opts, :poll_interval_ms, @default_poll_interval_ms),
      shuffle_fn: Keyword.get(opts, :shuffle_fn, &Enum.shuffle/1),
      drained?: false
    }

    {:ok, state}
  end

  @impl GenServer
  def handle_call(:drain_now, _from, %{drained?: true} = state) do
    {:reply, :ok, state}
  end

  def handle_call(:drain_now, _from, state) do
    execute_drain(state)
    {:reply, :ok, %{state | drained?: true}}
  end

  @impl GenServer
  def terminate(reason, %{drained?: false} = state) do
    if shutdown_reason?(reason) do
      execute_drain(state)
    end

    :ok
  end

  def terminate(_reason, _state), do: :ok

  defp shutdown_reason?(:shutdown), do: true
  defp shutdown_reason?({:shutdown, _}), do: true
  defp shutdown_reason?(_), do: false

  defp execute_drain(state) do
    started_at = System.monotonic_time(:millisecond)
    mark_draining(state.flag)

    Logger.info(
      "Graceful drain started for node #{state.node_id} " <>
        "(readiness_delay_ms=#{state.readiness_delay_ms}, window_ms=#{state.window_ms})"
    )

    if state.readiness_delay_ms > 0 do
      Process.sleep(state.readiness_delay_ms)
    end

    pids = state.hub |> Hub.list_pids() |> state.shuffle_fn.()
    count = length(pids)

    if count == 0 do
      elapsed = System.monotonic_time(:millisecond) - started_at

      Logger.info(
        "Graceful drain complete for node #{state.node_id} in #{elapsed}ms (no active sockets)"
      )
    else
      schedule_staggered_closes(pids, state.window_ms)
      close_wait_grace = max(div(state.close_grace_ms, 2), 1)
      deadline = System.monotonic_time(:millisecond) + state.window_ms + close_wait_grace
      remaining = await_connections_closed(state.hub, deadline, state.poll_interval_ms)
      elapsed = System.monotonic_time(:millisecond) - started_at

      Logger.info(
        "Graceful drain complete for node #{state.node_id} in #{elapsed}ms " <>
          "(scheduled=#{count}, remaining=#{remaining})"
      )
    end

    :ok
  end

  defp schedule_staggered_closes(pids, window_ms) do
    pids
    |> Enum.zip(compute_delays(length(pids), window_ms))
    |> Enum.each(fn {pid, delay_ms} ->
      send(pid, {:drain_close, delay_ms})
    end)
  end

  defp await_connections_closed(hub, deadline, poll_interval_ms) do
    remaining = Hub.connection_count(hub)

    cond do
      remaining == 0 ->
        0

      System.monotonic_time(:millisecond) >= deadline ->
        remaining

      true ->
        sleep_ms = min(poll_interval_ms, max(deadline - System.monotonic_time(:millisecond), 1))
        Process.sleep(sleep_ms)
        await_connections_closed(hub, deadline, poll_interval_ms)
    end
  end
end
