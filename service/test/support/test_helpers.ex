defmodule BroadcastService.TestHelpers do
  @moduledoc """
  Shared builders for configuration and test helpers.
  """

  alias BroadcastService.Config

  @spec sample_config_map(map()) :: map()
  def sample_config_map(overrides \\ %{}) do
    base = %{
      "server" => %{
        "host" => "127.0.0.1",
        "port" => 8080
      },
      "limits" => %{
        "max_payload_bytes" => 65_536
      },
      "websocket" => %{
        "idle_timeout_ms" => 60_000,
        "ping_interval_ms" => 25_000
      },
      "backplane" => %{
        "host" => "127.0.0.1",
        "port" => 6379,
        "channel" => "broadcast:messages",
        "connect_timeout_ms" => 5_000,
        "command_timeout_ms" => 2_000
      },
      "presence" => %{
        "key" => "broadcast:presence",
        "heartbeat_interval_ms" => 5_000,
        "ttl_ms" => 15_000
      },
      "drain" => %{
        "readiness_delay_ms" => 5_000,
        "window_ms" => 10_000,
        "close_grace_ms" => 5_000
      }
    }

    deep_merge(base, overrides)
  end

  @spec sample_config_json(map()) :: binary()
  def sample_config_json(overrides \\ %{}) do
    overrides
    |> sample_config_map()
    |> Jason.encode!()
  end

  @spec sample_config(keyword()) :: Config.t()
  def sample_config(opts \\ []) do
    node_id = Keyword.get(opts, :node_id, "replica-test")
    publish_token = Keyword.get(opts, :publish_token, "secret-token")
    json_overrides = Keyword.get(opts, :json_overrides, %{})

    {:ok, config} =
      Config.from_json(sample_config_json(json_overrides), %{
        node_id: node_id,
        publish_token: publish_token
      })

    config
  end

  defp deep_merge(left, right) when is_map(left) and is_map(right) do
    Map.merge(left, right, fn _key, left_val, right_val ->
      deep_merge(left_val, right_val)
    end)
  end

  defp deep_merge(_left, right), do: right
end

defmodule BroadcastService.TestBackplane do
  @moduledoc """
  In-memory `BroadcastService.Backplane` implementation for deterministic tests.

  Fans out published frames to one or more `BroadcastService.Hub` registries
  and allows injecting publish or presence estimation errors.
  """

  use Agent

  @behaviour BroadcastService.Backplane

  alias BroadcastService.Hub

  @spec start_link(keyword()) :: Agent.on_start()
  def start_link(opts \\ []) do
    state = %{
      hubs: Keyword.get(opts, :hubs, []),
      publish_result: Keyword.get(opts, :publish_result, :ok),
      estimate_result: Keyword.get(opts, :estimate_result, :auto),
      published_frames: []
    }

    Agent.start_link(fn -> state end)
  end

  @spec add_hub(pid(), Registry.registry()) :: :ok
  def add_hub(pid, hub) do
    Agent.update(pid, fn state -> %{state | hubs: [hub | state.hubs]} end)
  end

  @spec set_publish_result(pid(), :ok | {:error, term()}) :: :ok
  def set_publish_result(pid, result) do
    Agent.update(pid, fn state -> %{state | publish_result: result} end)
  end

  @spec set_estimate_result(pid(), :auto | {:ok, non_neg_integer()} | {:error, term()}) :: :ok
  def set_estimate_result(pid, result) do
    Agent.update(pid, fn state -> %{state | estimate_result: result} end)
  end

  @spec published_frames(pid()) :: [binary()]
  def published_frames(pid) do
    Agent.get(pid, fn state -> Enum.reverse(state.published_frames) end)
  end

  @impl BroadcastService.Backplane
  def publish(pid, frame) when is_binary(frame) do
    {result, hubs} =
      Agent.get_and_update(pid, fn state ->
        case state.publish_result do
          :ok ->
            next = %{state | published_frames: [frame | state.published_frames]}
            {{:ok, state.hubs}, next}

          {:error, _} = err ->
            {{err, []}, state}
        end
      end)

    case result do
      :ok ->
        Enum.each(hubs, &Hub.fanout(&1, frame))
        :ok

      {:error, _} = err ->
        err
    end
  end

  @impl BroadcastService.Backplane
  def estimate_recipients(pid) do
    {estimate_result, hubs} = Agent.get(pid, fn state -> {state.estimate_result, state.hubs} end)

    case estimate_result do
      :auto -> {:ok, sum_hub_connections(hubs)}
      other -> other
    end
  end

  defp sum_hub_connections(hubs) do
    Enum.reduce(hubs, 0, fn hub, acc -> acc + Hub.connection_count(hub) end)
  end
end

defmodule BroadcastService.TestWsClient do
  @moduledoc """
  Tiny `GenServer` wrapping `Mint.HTTP` + `Mint.WebSocket` so each test
  WebSocket client owns its own active TCP socket with zero mailbox interference.
  """

  use GenServer

  alias Mint.HTTP
  alias Mint.WebSocket

  @spec connect(pos_integer(), String.t()) :: {:ok, pid()}
  def connect(port, path \\ "/ws") do
    GenServer.start_link(__MODULE__, {port, path})
  end

  @spec recv_frame(pid(), timeout()) :: {:ok, term()} | {:closed, term()} | :timeout
  def recv_frame(pid, timeout \\ 2_000) do
    GenServer.call(pid, {:recv_frame, timeout}, timeout + 500)
  end

  @spec send_frame(pid(), WebSocket.shorthand_frame()) :: :ok | {:error, term()}
  def send_frame(pid, frame) do
    GenServer.call(pid, {:send_frame, frame})
  end

  @spec close(pid()) :: :ok
  def close(pid) do
    if Process.alive?(pid) do
      GenServer.stop(pid, :normal)
    else
      :ok
    end
  end

  @impl GenServer
  def init({port, path}) do
    {:ok, conn} = HTTP.connect(:http, "127.0.0.1", port, protocols: [:http1])
    {:ok, conn, ref} = WebSocket.upgrade(:ws, conn, path, [])
    {conn, status, headers, extra} = await_upgrade(conn, ref, nil, [], [])
    {:ok, conn, websocket} = WebSocket.new(conn, ref, status, headers)
    {websocket, frames} = decode_pending(websocket, ref, extra)

    state = %{
      conn: conn,
      ref: ref,
      websocket: websocket,
      queue: :queue.from_list(frames),
      waiter: nil,
      closed: nil
    }

    {:ok, state}
  end

  @impl GenServer
  def handle_call({:recv_frame, timeout}, from, state) do
    case :queue.out(state.queue) do
      {{:value, frame}, queue} ->
        {:reply, {:ok, frame}, %{state | queue: queue}}

      {:empty, _} ->
        if state.closed do
          {:reply, {:closed, state.closed}, state}
        else
          timer = Process.send_after(self(), :recv_timeout, timeout)
          {:noreply, %{state | waiter: {from, timer}}}
        end
    end
  end

  def handle_call({:send_frame, frame}, _from, state) do
    {:ok, websocket, data} = WebSocket.encode(state.websocket, frame)

    case WebSocket.stream_request_body(state.conn, state.ref, data) do
      {:ok, conn} ->
        {:reply, :ok, %{state | conn: conn, websocket: websocket}}

      {:error, conn, reason} ->
        {:reply, {:error, reason}, %{state | conn: conn, websocket: websocket}}
    end
  end

  @impl GenServer
  def handle_info(:recv_timeout, %{waiter: {from, _timer}} = state) do
    GenServer.reply(from, :timeout)
    {:noreply, %{state | waiter: nil}}
  end

  def handle_info(:recv_timeout, state) do
    {:noreply, state}
  end

  def handle_info(message, state) do
    case WebSocket.stream(state.conn, message) do
      {:ok, conn, responses} ->
        {websocket, frames} = decode_pending(state.websocket, state.ref, responses)
        state = %{state | conn: conn, websocket: websocket}
        {:noreply, enqueue_frames(state, frames)}

      {:error, conn, reason, _responses} ->
        state = %{state | conn: conn, closed: reason}
        {:noreply, notify_closed(state, reason)}

      :unknown ->
        {:noreply, state}
    end
  end

  @impl GenServer
  def terminate(_reason, state) do
    with {:ok, _ws, data} <- WebSocket.encode(state.websocket, :close),
         {:ok, conn} <- WebSocket.stream_request_body(state.conn, state.ref, data) do
      HTTP.close(conn)
    else
      _ -> HTTP.close(state.conn)
    end

    :ok
  end

  defp enqueue_frames(state, []), do: state

  defp enqueue_frames(%{waiter: {from, timer}} = state, [frame | rest]) do
    Process.cancel_timer(timer)
    GenServer.reply(from, {:ok, frame})
    queue = Enum.reduce(rest, state.queue, &:queue.in/2)
    %{state | waiter: nil, queue: queue}
  end

  defp enqueue_frames(state, frames) do
    queue = Enum.reduce(frames, state.queue, &:queue.in/2)
    %{state | queue: queue}
  end

  defp notify_closed(%{waiter: {from, timer}} = state, reason) do
    Process.cancel_timer(timer)
    GenServer.reply(from, {:closed, reason})
    %{state | waiter: nil}
  end

  defp notify_closed(state, _reason), do: state

  defp await_upgrade(conn, ref, status, headers, extra) do
    receive do
      message ->
        {:ok, conn, responses} = WebSocket.stream(conn, message)

        {status, headers, done?, extra} =
          Enum.reduce(responses, {status, headers, false, extra}, fn
            {:status, ^ref, s}, {_s, h, d, ex} -> {s, h, d, ex}
            {:headers, ^ref, h}, {s, _h, d, ex} -> {s, h, d, ex}
            {:done, ^ref}, {s, h, _d, ex} -> {s, h, true, ex}
            other, {s, h, d, ex} -> {s, h, d, ex ++ [other]}
          end)

        if done? do
          {conn, status, headers, extra}
        else
          await_upgrade(conn, ref, status, headers, extra)
        end
    after
      2_000 -> raise "Timed out waiting for WebSocket upgrade"
    end
  end

  defp decode_pending(websocket, ref, responses) do
    Enum.reduce(responses, {websocket, []}, fn
      {:data, ^ref, data}, {ws, acc} ->
        {:ok, ws, frames} = WebSocket.decode(ws, data)
        {ws, acc ++ frames}

      {:done, ^ref}, {ws, acc} ->
        {ws, acc ++ [:eof]}

      _other, acc ->
        acc
    end)
  end
end
