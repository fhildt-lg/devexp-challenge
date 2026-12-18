defmodule BroadcastService.Socket do
  @moduledoc """
  `WebSock` handler for `GET /ws`.

  Registers the connection in `BroadcastService.Hub`, immediately pushes a
  `welcome` frame, forwards every broadcast frame received from the hub,
  periodically sends RFC 6455 `:ping` frames when configured, and ignores
  all client data frames.
  """

  @behaviour WebSock

  alias BroadcastService.Hub
  alias BroadcastService.Protocol

  @type state :: %{
          hub: Registry.registry(),
          node_id: String.t(),
          ping_interval_ms: non_neg_integer()
        }

  @impl WebSock
  def init(%{hub: hub, node_id: node_id, ping_interval_ms: ping_interval_ms} = state) do
    {:ok, _pid} = Hub.register(hub)
    maybe_schedule_ping(ping_interval_ms)
    welcome_frame = Protocol.encode_welcome(node_id)
    {:push, {:text, welcome_frame}, state}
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
