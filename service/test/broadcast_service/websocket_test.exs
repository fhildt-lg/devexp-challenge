defmodule BroadcastService.WebSocketTest do
  use ExUnit.Case, async: true

  alias BroadcastService.Hub
  alias BroadcastService.Router
  alias BroadcastService.TestBackplane
  alias BroadcastService.TestHelpers
  alias BroadcastService.TestWsClient
  alias Mint.HTTP

  @uuid_v4_regex ~r/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/

  describe "WebSocket lifecycle and cross-replica broadcast" do
    test "sends welcome frame, updates /healthz connections, broadcasts across replicas, and ignores client frames" do
      hub_a = unique_atom(:hub_a)
      hub_b = unique_atom(:hub_b)
      start_supervised!({Hub, name: hub_a, partitions: 1}, id: hub_a)
      start_supervised!({Hub, name: hub_b, partitions: 1}, id: hub_b)
      bp = start_supervised!({TestBackplane, hubs: [hub_a, hub_b]})

      port_a = start_replica("replica-a", hub_a, bp)
      port_b = start_replica("replica-b", hub_b, bp)

      assert {200, %{"status" => "ok", "node" => "replica-a", "connections" => 0}} =
               http_request(port_a, "GET", "/healthz")

      {:ok, client_a} = TestWsClient.connect(port_a)
      {:ok, {:text, welcome_a_raw}} = TestWsClient.recv_frame(client_a)
      welcome_a = Jason.decode!(welcome_a_raw)

      assert welcome_a["type"] == "welcome"
      assert welcome_a["node"] == "replica-a"
      assert {:ok, %DateTime{}, 0} = DateTime.from_iso8601(welcome_a["ts"])

      {:ok, client_b} = TestWsClient.connect(port_b)
      {:ok, {:text, welcome_b_raw}} = TestWsClient.recv_frame(client_b)
      welcome_b = Jason.decode!(welcome_b_raw)

      assert welcome_b["type"] == "welcome"
      assert welcome_b["node"] == "replica-b"
      assert {:ok, %DateTime{}, 0} = DateTime.from_iso8601(welcome_b["ts"])

      assert {200, %{"connections" => 1}} = http_request(port_a, "GET", "/healthz")
      assert {200, %{"connections" => 1}} = http_request(port_b, "GET", "/healthz")

      # Client-sent text and binary frames must be ignored without closing the socket
      :ok = TestWsClient.send_frame(client_a, {:text, "hello from client"})
      :ok = TestWsClient.send_frame(client_a, {:binary, <<1, 2, 3, 4>>})

      # Publish to replica A; both replica A and replica B clients must receive it
      {202, publish_resp} =
        http_request(
          port_a,
          "POST",
          "/publish",
          [{"authorization", "Bearer ws-secret"}, {"content-type", "application/json"}],
          Jason.encode!(%{data: %{match: "final", score: [2, 1]}})
        )

      assert publish_resp["id"] =~ @uuid_v4_regex
      assert publish_resp["recipients"] == 2

      {:ok, {:text, msg_a_raw}} = TestWsClient.recv_frame(client_a)
      {:ok, {:text, msg_b_raw}} = TestWsClient.recv_frame(client_b)

      # Exact same pre-serialized JSON frame delivered to both replicas
      assert msg_a_raw == msg_b_raw
      msg = Jason.decode!(msg_a_raw)
      assert msg["type"] == "message"
      assert msg["id"] == publish_resp["id"]
      assert {:ok, %DateTime{}, 0} = DateTime.from_iso8601(msg["ts"])
      assert msg["data"] == %{"match" => "final", "score" => [2, 1]}

      # Closing client_a updates /healthz connections back to 0
      :ok = TestWsClient.close(client_a)

      eventually(fn ->
        match?({200, %{"connections" => 0}}, http_request(port_a, "GET", "/healthz"))
      end)

      :ok = TestWsClient.close(client_b)

      eventually(fn ->
        match?({200, %{"connections" => 0}}, http_request(port_b, "GET", "/healthz"))
      end)
    end

    test "enforces max_frame_size on client-sent WebSocket frames" do
      hub = unique_atom(:hub_ws_limit)
      start_supervised!({Hub, name: hub, partitions: 1}, id: hub)
      bp = start_supervised!({TestBackplane, hubs: [hub]})

      port =
        start_replica("replica-limit", hub, bp,
          json_overrides: %{"limits" => %{"max_payload_bytes" => 1_024}}
        )

      {:ok, client} = TestWsClient.connect(port)
      {:ok, {:text, _welcome}} = TestWsClient.recv_frame(client)

      # Send a frame exceeding max_payload_bytes (1024 bytes)
      oversized = String.duplicate("x", 2_048)
      :ok = TestWsClient.send_frame(client, {:text, oversized})

      # Server must close the connection (close frame or EOF/tcp closed)
      result = await_close_or_eof(client, 2_000)
      assert result in [:closed, :eof]
      :ok = TestWsClient.close(client)

      eventually(fn ->
        match?({200, %{"connections" => 0}}, http_request(port, "GET", "/healthz"))
      end)
    end

    test "sends periodic ping frames when ping_interval_ms is configured" do
      hub = unique_atom(:hub_ws_ping)
      start_supervised!({Hub, name: hub, partitions: 1}, id: hub)
      bp = start_supervised!({TestBackplane, hubs: [hub]})

      port =
        start_replica("replica-ping", hub, bp,
          json_overrides: %{
            "websocket" => %{"idle_timeout_ms" => 5_000, "ping_interval_ms" => 50}
          }
        )

      {:ok, client} = TestWsClient.connect(port)
      {:ok, {:text, _welcome}} = TestWsClient.recv_frame(client)
      assert {:ok, {:ping, ""}} = TestWsClient.recv_frame(client, 1_000)
      :ok = TestWsClient.close(client)
    end

    test "enforces 64 KiB body limit over real HTTP including chunked requests without content-length" do
      hub = unique_atom(:hub_http_limit)
      start_supervised!({Hub, name: hub, partitions: 1}, id: hub)
      bp = start_supervised!({TestBackplane, hubs: [hub]})
      port = start_replica("replica-http", hub, bp)

      prefix = ~s({"data":")
      suffix = ~s("})
      overhead = byte_size(prefix) + byte_size(suffix)

      exact_body = prefix <> String.duplicate("a", 65_536 - overhead) <> suffix
      over_body = prefix <> String.duplicate("b", 65_537 - overhead) <> suffix

      # Exact 64 KiB with Content-Length -> 202
      assert {202, %{"id" => _}} =
               http_request(
                 port,
                 "POST",
                 "/publish",
                 [{"authorization", "Bearer ws-secret"}, {"content-type", "application/json"}],
                 exact_body
               )

      # 64 KiB + 1 byte with Content-Length -> 413
      assert {413, %{"error" => "payload_too_large"}} =
               http_request(
                 port,
                 "POST",
                 "/publish",
                 [{"authorization", "Bearer ws-secret"}, {"content-type", "application/json"}],
                 over_body
               )

      # Exact 64 KiB with Transfer-Encoding: chunked (no Content-Length) -> 202
      assert {202, %{"id" => _}} =
               http_chunked_post(
                 port,
                 "/publish",
                 [{"authorization", "Bearer ws-secret"}, {"transfer-encoding", "chunked"}],
                 exact_body
               )

      # 64 KiB + 1 byte with Transfer-Encoding: chunked (no Content-Length) -> 413
      assert {413, %{"error" => "payload_too_large"}} =
               http_chunked_post(
                 port,
                 "/publish",
                 [{"authorization", "Bearer ws-secret"}, {"transfer-encoding", "chunked"}],
                 over_body
               )
    end
  end

  defp start_replica(node_id, hub, backplane_pid, extra_opts \\ []) do
    config =
      TestHelpers.sample_config(
        Keyword.merge([node_id: node_id, publish_token: "ws-secret"], extra_opts)
      )

    bandit_pid =
      start_supervised!(
        {Bandit,
         plug: {Router, config: config, hub: hub, backplane: {TestBackplane, backplane_pid}},
         scheme: :http,
         ip: {127, 0, 0, 1},
         port: 0,
         startup_log: false},
        id: unique_atom(:bandit)
      )

    {:ok, {_ip, port}} = ThousandIsland.listener_info(bandit_pid)
    port
  end

  defp http_request(port, method, path, headers \\ [], body \\ nil) do
    Task.async(fn ->
      {:ok, conn} = HTTP.connect(:http, "127.0.0.1", port, protocols: [:http1])
      {:ok, conn, ref} = HTTP.request(conn, method, path, headers, body)
      {status, resp_body, conn} = collect_http_response(conn, ref, nil, [])
      HTTP.close(conn)
      {status, Jason.decode!(resp_body)}
    end)
    |> Task.await(5_000)
  end

  defp http_chunked_post(port, path, headers, body) do
    Task.async(fn ->
      {:ok, conn} = HTTP.connect(:http, "127.0.0.1", port, protocols: [:http1])
      {:ok, conn, ref} = HTTP.request(conn, "POST", path, headers, :stream)
      {:ok, conn} = stream_in_chunks(conn, ref, body, 16_384)
      {status, resp_body, conn} = collect_http_response(conn, ref, nil, [])
      HTTP.close(conn)
      {status, Jason.decode!(resp_body)}
    end)
    |> Task.await(5_000)
  end

  defp stream_in_chunks(conn, ref, <<>>, _chunk_size) do
    send_chunk_end(conn, ref)
  end

  defp stream_in_chunks(conn, ref, data, chunk_size) when byte_size(data) > chunk_size do
    <<chunk::binary-size(chunk_size), rest::binary>> = data
    framed = encode_http_chunk(chunk)

    case HTTP.stream_request_body(conn, ref, framed) do
      {:ok, conn} -> stream_in_chunks(conn, ref, rest, chunk_size)
      {:error, conn, _reason} -> {:ok, conn}
    end
  end

  defp stream_in_chunks(conn, ref, data, _chunk_size) do
    framed = encode_http_chunk(data)

    case HTTP.stream_request_body(conn, ref, framed) do
      {:ok, conn} -> send_chunk_end(conn, ref)
      {:error, conn, _reason} -> {:ok, conn}
    end
  end

  defp send_chunk_end(conn, ref) do
    with {:ok, conn} <- HTTP.stream_request_body(conn, ref, "0\r\n\r\n"),
         {:ok, conn} <- HTTP.stream_request_body(conn, ref, :eof) do
      {:ok, conn}
    else
      {:error, conn, _reason} -> {:ok, conn}
    end
  end

  defp encode_http_chunk(chunk) do
    hex_size = Integer.to_string(byte_size(chunk), 16)
    hex_size <> "\r\n" <> chunk <> "\r\n"
  end

  defp collect_http_response(conn, ref, status, chunks) do
    receive do
      message ->
        {:ok, conn, responses} = HTTP.stream(conn, message)

        {status, chunks, done?} =
          Enum.reduce(responses, {status, chunks, false}, fn
            {:status, ^ref, s}, {_s, c, d} -> {s, c, d}
            {:data, ^ref, data}, {s, c, d} -> {s, [data | c], d}
            {:done, ^ref}, {s, c, _d} -> {s, c, true}
            _other, acc -> acc
          end)

        if done? do
          {status, chunks |> Enum.reverse() |> IO.iodata_to_binary(), conn}
        else
          collect_http_response(conn, ref, status, chunks)
        end
    after
      2_000 -> raise "Timed out waiting for HTTP response"
    end
  end

  defp await_close_or_eof(client, timeout) do
    case TestWsClient.recv_frame(client, timeout) do
      {:ok, {:close, _code, _reason}} -> :closed
      {:ok, :close} -> :closed
      {:ok, :eof} -> :eof
      {:closed, _reason} -> :closed
      {:ok, _other} -> await_close_or_eof(client, timeout)
      :timeout -> :timeout
    end
  end

  defp eventually(fun, attempts \\ 40)
  defp eventually(fun, 0), do: assert(fun.())

  defp eventually(fun, attempts) do
    if fun.() do
      :ok
    else
      Process.sleep(25)
      eventually(fun, attempts - 1)
    end
  end

  defp unique_atom(prefix), do: :"#{prefix}_#{System.unique_integer([:positive])}"
end
