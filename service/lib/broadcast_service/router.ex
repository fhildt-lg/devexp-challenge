defmodule BroadcastService.Router do
  @moduledoc """
  HTTP and WebSocket router implementing the broadcast service wire contract:

  - `GET /healthz`
  - `GET /ws`
  - `POST /publish`
  """

  use Plug.Router

  require Logger

  alias BroadcastService.Backplane
  alias BroadcastService.Config
  alias BroadcastService.Drain
  alias BroadcastService.Hub
  alias BroadcastService.Protocol
  alias BroadcastService.Socket

  plug :match
  plug :dispatch

  @impl Plug
  def init(opts) when is_list(opts) do
    %{
      config: Keyword.fetch!(opts, :config),
      hub: Keyword.fetch!(opts, :hub),
      backplane: Keyword.fetch!(opts, :backplane),
      drain_flag: Keyword.get(opts, :drain_flag)
    }
  end

  def init(opts) when is_map(opts), do: opts

  @impl Plug
  def call(conn, opts) do
    conn
    |> Plug.Conn.put_private(:broadcast_service, opts)
    |> super(opts)
  end

  get "/healthz" do
    %{config: %Config{node_id: node_id}, hub: hub, drain_flag: drain_flag} = ctx(conn)
    connections = Hub.connection_count(hub)

    if Drain.draining?(drain_flag) do
      conn
      |> Plug.Conn.put_resp_header("connection", "close")
      |> send_json(503, %{
        status: "draining",
        node: node_id,
        connections: connections
      })
    else
      send_json(conn, 200, %{
        status: "ok",
        node: node_id,
        connections: connections
      })
    end
  end

  get "/ws" do
    %{config: %Config{} = config, hub: hub, drain_flag: drain_flag} = ctx(conn)

    if Drain.draining?(drain_flag) do
      conn
      |> Plug.Conn.put_resp_header("connection", "close")
      |> send_json(503, %{error: "draining"})
    else
      socket_state = %{
        hub: hub,
        node_id: config.node_id,
        ping_interval_ms: config.websocket.ping_interval_ms,
        drain_flag: drain_flag
      }

      WebSockAdapter.upgrade(conn, Socket, socket_state,
        timeout: config.websocket.idle_timeout_ms,
        max_frame_size: config.limits.max_payload_bytes
      )
    end
  end

  post "/publish" do
    %{config: %Config{} = config} = context = ctx(conn)

    with :ok <- authorize(conn, config.publish_token),
         {:ok, raw_body, conn} <- read_body_with_limit(conn, config.limits.max_payload_bytes),
         {:ok, data} <- Protocol.decode_publish_body(raw_body) do
      publish_message(conn, context, data)
    else
      {:error, :unauthorized} ->
        send_json(conn, 401, %{error: "unauthorized"})

      {:error, :payload_too_large, conn} ->
        send_json(conn, 413, %{error: "payload_too_large"})

      {:error, :invalid_json} ->
        send_json(conn, 400, %{error: "invalid_json"})

      {:error, :missing_data} ->
        send_json(conn, 400, %{error: "missing_data"})

      {:error, {:read_error, _reason}, conn} ->
        send_json(conn, 400, %{error: "bad_request"})
    end
  end

  match _ do
    send_json(conn, 404, %{error: "not_found"})
  end

  defp ctx(conn), do: conn.private.broadcast_service

  defp authorize(conn, expected_token) do
    expected_header = "Bearer " <> expected_token

    case Plug.Conn.get_req_header(conn, "authorization") do
      [provided] ->
        if Plug.Crypto.secure_compare(provided, expected_header) do
          :ok
        else
          {:error, :unauthorized}
        end

      _ ->
        {:error, :unauthorized}
    end
  end

  defp read_body_with_limit(conn, max_bytes) do
    case check_content_length(conn, max_bytes) do
      :ok -> read_body_chunks(conn, max_bytes, [], 0)
      {:error, :payload_too_large} -> {:error, :payload_too_large, conn}
    end
  end

  defp check_content_length(conn, max_bytes) do
    case Plug.Conn.get_req_header(conn, "content-length") do
      [raw_len] ->
        case Integer.parse(raw_len) do
          {len, ""} when len > max_bytes -> {:error, :payload_too_large}
          _ -> :ok
        end

      _ ->
        :ok
    end
  end

  defp read_body_chunks(conn, max_bytes, acc, size) do
    remaining = max_bytes - size + 1

    case Plug.Conn.read_body(conn, length: remaining, read_length: min(remaining, 65_536)) do
      {:ok, chunk, conn} ->
        finish_or_reject(conn, max_bytes, acc, chunk, size)

      {:more, chunk, conn} ->
        continue_or_reject(conn, max_bytes, acc, chunk, size)

      {:error, reason} ->
        {:error, {:read_error, reason}, conn}
    end
  end

  defp finish_or_reject(conn, max_bytes, acc, chunk, size) do
    if size + byte_size(chunk) > max_bytes do
      {:error, :payload_too_large, conn}
    else
      body = [chunk | acc] |> Enum.reverse() |> IO.iodata_to_binary()
      {:ok, body, conn}
    end
  end

  defp continue_or_reject(conn, max_bytes, acc, chunk, size) do
    new_size = size + byte_size(chunk)

    if new_size > max_bytes do
      {:error, :payload_too_large, conn}
    else
      read_body_chunks(conn, max_bytes, [chunk | acc], new_size)
    end
  end

  defp publish_message(conn, %{backplane: backplane, hub: hub}, data) do
    {id, frame} = Protocol.build_message_envelope(data)

    case Backplane.publish(backplane, frame) do
      :ok ->
        recipients = resolve_recipients(backplane, hub, id)
        send_json(conn, 202, %{id: id, recipients: recipients})

      {:error, reason} ->
        Logger.error("Failed to publish message #{id} to backplane: #{inspect(reason)}")
        send_json(conn, 503, %{error: "backplane_unavailable"})
    end
  end

  defp resolve_recipients(backplane, hub, id) do
    case Backplane.estimate_recipients(backplane) do
      {:ok, count} ->
        count

      {:error, reason} ->
        Logger.warning(
          "Failed to estimate cluster recipients after publish #{id}, falling back to local count: #{inspect(reason)}"
        )

        Hub.connection_count(hub)
    end
  end

  defp send_json(conn, status, payload) do
    body = Jason.encode!(payload)

    conn
    |> Plug.Conn.put_resp_content_type("application/json")
    |> Plug.Conn.send_resp(status, body)
  end
end
