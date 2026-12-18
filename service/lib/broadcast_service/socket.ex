defmodule BroadcastService.Socket do
  @moduledoc """
  `WebSock` handler for `GET /ws`.

  Registers the connection in `BroadcastService.Hub`, immediately pushes a
  `welcome` frame, forwards every broadcast frame received from the hub,
  periodically sends RFC 6455 `:ping` frames when configured, and ignores
  all client data frames.
  """

  @behaviour WebSock

  alias BroadcastService.Drain
  alias BroadcastService.Hub
  alias BroadcastService.Protocol

  @drain_close_detail {1001, "going away"}

  @type state :: %{
          required(:hub) => Registry.registry(),
          required(:node_id) => String.t(),
          required(:ping_interval_ms) => non_neg_integer(),
          optional(:drain_flag) => Drain.flag() | nil,
          optional(:drain_scheduled?) => boolean()
        }

  @impl WebSock
  def init(%{hub: hub, node_id: node_id, ping_interval_ms: ping_interval_ms} = state) do
    {:ok, _pid} = Hub.register(hub)

    if Drain.draining?(Map.get(state, :drain_flag)) do
      {:stop, :normal, @drain_close_detail, state}
    else
      maybe_schedule_ping(ping_interval_ms)
      welcome_frame = Protocol.encode_welcome(node_id)
      {:push, {:text, welcome_frame}, state}
    end
  end

  @impl WebSock
  def handle_in(_frame, state) do
    # Broadcast-only service: any client-sent data frame is ignored.
    {:ok, state}
  end

  @impl WebSock
  def handle_control(_frame, state) do
    {:ok, state}
  end

  @impl WebSock
  def handle_info({:broadcast, frame}, state) when is_binary(frame) do
    {:push, {:text, frame}, state}
  end

  def handle_info(:send_ping, %{ping_interval_ms: interval} = state) when interval > 0 do
    maybe_schedule_ping(interval)
    {:push, {:ping, ""}, state}
  end

  def handle_info({:drain_close, 0}, state) do
    {:stop, :normal, @drain_close_detail, state}
  end

  def handle_info({:drain_close, delay_ms}, state) when is_integer(delay_ms) and delay_ms > 0 do
    if Map.get(state, :drain_scheduled?, false) do
      {:ok, state}
    else
      Process.send_after(self(), :drain_close, delay_ms)
      {:ok, Map.put(state, :drain_scheduled?, true)}
    end
  end

  def handle_info(:drain_close, state) do
    {:stop, :normal, @drain_close_detail, state}
  end

  def handle_info(_other, state) do
    {:ok, state}
  end

  @impl WebSock
  def terminate(_reason, _state) do
    # Registry automatically monitors and removes this process upon exit.
    :ok
  end

  defp maybe_schedule_ping(interval) when is_integer(interval) and interval > 0 do
    Process.send_after(self(), :send_ping, interval)
  end

  defp maybe_schedule_ping(_), do: :ok
end
