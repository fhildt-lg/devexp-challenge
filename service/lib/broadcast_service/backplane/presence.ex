defmodule BroadcastService.Backplane.Presence do
  @moduledoc """
  Periodically publishes this replica's local WebSocket connection count to a
  Redis/Valkey hash as `"<count>:<unix_ts>"` and deletes its entry on graceful
  shutdown (`terminate/2`).

  Transient Redis/Valkey errors are logged and retried on the next heartbeat
  without crashing the process or its supervisor.
  """

  use GenServer

  require Logger

  alias BroadcastService.Hub
  alias BroadcastService.Protocol

  @doc """
  Starts the presence heartbeat process linked to the caller.
  """
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    {gen_opts, init_opts} = Keyword.split(opts, [:name])
    GenServer.start_link(__MODULE__, init_opts, gen_opts)
  end

  @impl true
  def init(opts) do
    Process.flag(:trap_exit, true)

    state = %{
      cmd_conn: Keyword.fetch!(opts, :cmd_conn),
      hub: Keyword.fetch!(opts, :hub),
      node_id: Keyword.fetch!(opts, :node_id),
      presence_key: Keyword.fetch!(opts, :presence_key),
      heartbeat_interval_ms: Keyword.fetch!(opts, :heartbeat_interval_ms),
      command_timeout_ms: Keyword.fetch!(opts, :command_timeout_ms),
      command_fn: Keyword.get(opts, :command_fn, &Redix.command/3),
      clock_fn: Keyword.get(opts, :clock_fn, fn -> System.system_time(:second) end)
    }

    {:ok, state, {:continue, :heartbeat}}
  end

  @impl true
  def handle_continue(:heartbeat, state) do
    write_heartbeat(state)
    schedule_heartbeat(state.heartbeat_interval_ms)
    {:noreply, state}
  end

  @impl true
  def handle_info(:heartbeat, state) do
    write_heartbeat(state)
    schedule_heartbeat(state.heartbeat_interval_ms)
    {:noreply, state}
  end

  def handle_info(_other, state) do
    {:noreply, state}
  end

  @impl true
  def terminate(_reason, state) do
    case safe_command(state, ["HDEL", state.presence_key, state.node_id]) do
      {:ok, _} ->
        :ok

      {:error, reason} ->
        Logger.warning(
          "Failed to remove presence entry for node #{state.node_id} on shutdown: #{format_error(reason)}"
        )

        :ok
    end
  end

  defp write_heartbeat(state) do
    count = Hub.connection_count(state.hub)
    value = Protocol.encode_presence_value(count, state.clock_fn.())

    case safe_command(state, ["HSET", state.presence_key, state.node_id, value]) do
      {:ok, _} ->
        :ok

      {:error, reason} ->
        Logger.warning(
          "Presence heartbeat failed for node #{state.node_id}: #{format_error(reason)}"
        )

        :ok
    end
  end

  defp safe_command(state, command) do
    state.command_fn.(state.cmd_conn, command, timeout: state.command_timeout_ms)
  catch
    :exit, reason -> {:error, {:exit, reason}}
  end

  defp schedule_heartbeat(interval_ms) do
    Process.send_after(self(), :heartbeat, interval_ms)
  end

  defp format_error(%{__exception__: true} = err), do: Exception.message(err)
  defp format_error(other), do: inspect(other)
end
