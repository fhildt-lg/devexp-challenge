defmodule BroadcastService.DrainTest do
  use ExUnit.Case, async: true

  alias BroadcastService.Drain
  alias BroadcastService.Hub
  alias BroadcastService.Router
  alias BroadcastService.TestBackplane
  alias BroadcastService.TestHelpers
  alias BroadcastService.TestWsClient
  alias Mint.HTTP

  describe "Drain helpers" do
    test "compute_delays/2 distributes close delays evenly across the window" do
      assert Drain.compute_delays(0, 10_000) == []
      assert Drain.compute_delays(1, 10_000) == [0]
      assert Drain.compute_delays(2, 10_000) == [0, 10_000]
      assert Drain.compute_delays(5, 10_000) == [0, 2_500, 5_000, 7_500, 10_000]

      delays = Drain.compute_delays(10, 1_000)
      assert length(delays) == 10
      assert hd(delays) == 0
      assert List.last(delays) == 1_000
      assert delays == Enum.sort(delays)
    end

    test "child_spec/1 sets OTP shutdown timeout above total drain budget" do
      spec =
        Drain.child_spec(
          flag: Drain.new_flag(),
          hub: :dummy_hub,
          node_id: "replica-1",
          config: %{readiness_delay_ms: 5_000, window_ms: 10_000, close_grace_ms: 5_000}
        )

      assert spec.shutdown > 20_000
    end

    test "flag transitions cleanly from false to true" do
      flag = Drain.new_flag()
      refute Drain.draining?(nil)
      refute Drain.draining?(flag)
      assert :ok = Drain.mark_draining(flag)
      assert Drain.draining?(flag)
    end

    test "Socket.init/1 immediately stops with 1001 if drain flag flips right before registration" do
      hub = unique_atom(:hub_socket_race)
      start_supervised!({Hub, name: hub, partitions: 1}, id: hub)
      flag = Drain.new_flag()
      Drain.mark_draining(flag)

      state = %{hub: hub, node_id: "replica-race", ping_interval_ms: 0, drain_flag: flag}
      assert {:stop, :normal, {1001, "going away"}, ^state} = BroadcastService.Socket.init(state)
    end
  end

  describe "graceful supervisor shutdown (SIGTERM path)" do
    test "flips /healthz to 503, rejects new /ws, delivers broadcasts during readiness delay, and staggers 1001 closes" do
      drain_cfg = %{readiness_delay_ms: 180, window_ms: 480, close_grace_ms: 500}
      %{sup: sup, port: port} = start_supervised_replica("replica-drain", drain_cfg)

      assert {200, %{"status" => "ok", "node" => "replica-drain", "connections" => 0}} =
               http_request(port, "GET", "/healthz")

      client_count = 8

      clients =
        for _ <- 1..client_count do
          {:ok, client} = TestWsClient.connect(port)
          {:ok, {:text, welcome}} = TestWsClient.recv_frame(client)
          assert Jason.decode!(welcome)["type"] == "welcome"
          client
        end

      on_exit(fn -> Enum.each(clients, &TestWsClient.close/1) end)

      assert {200, %{"status" => "ok", "connections" => ^client_count}} =
               http_request(port, "GET", "/healthz")

      # Trigger real OTP reverse-order shutdown (supervisor sends :shutdown to children in reverse order).
      shutdown_started_at = System.monotonic_time(:millisecond)
      shutdown_task = Task.async(fn -> Supervisor.stop(sup, :normal) end)

      # 1. /healthz immediately flips to 503 draining while sockets are still open.
      eventually(fn ->
        match?(
          {503,
           %{
             "status" => "draining",
             "node" => "replica-drain",
             "connections" => ^client_count
           }},
          http_request(port, "GET", "/healthz")
        )
      end)

      # 2. New WebSocket upgrade attempts are rejected with 503 during drain.
      assert {503, %{"error" => "draining"}} = http_request(port, "GET", "/ws")

      # 3. In-flight /publish still succeeds and reaches every open client during readiness delay.
      {202, %{"id" => msg_id, "recipients" => ^client_count}} =
        http_request(
          port,
          "POST",
          "/publish",
          [{"authorization", "Bearer drain-secret"}, {"content-type", "application/json"}],
          Jason.encode!(%{data: %{event: "during_readiness_delay"}})
        )

      for client <- clients do
        assert {:ok, {:text, raw_msg}} = TestWsClient.recv_frame(client, 1_000)
        assert Jason.decode!(raw_msg)["id"] == msg_id
      end

      # 4. Collect close code and timestamp for every client in parallel.
      close_results =
        clients
        |> Enum.map(fn client ->
          Task.async(fn -> await_close_with_timestamp(client, 3_000) end)
        end)
        |> Enum.map(&Task.await(&1, 3_500))

      # Every client must receive RFC 6455 1001 ("going away").
      for {code, reason, _ts} <- close_results do
        assert code == 1001
        assert reason == "going away"
      end

      offsets =
        close_results
        |> Enum.map(fn {_code, _reason, ts} -> ts - shutdown_started_at end)
        |> Enum.sort()

      min_offset = hd(offsets)
      max_offset = List.last(offsets)
      spread = max_offset - min_offset

      # No socket should close before the readiness delay elapses.
      assert min_offset >= drain_cfg.readiness_delay_ms - 25

      # Closures must be spread over the drain window rather than bursting simultaneously.
      assert spread >= round(drain_cfg.window_ms * 0.65)

      # Verify clients closed across early, middle, and late thirds of the window.
      window_offsets = Enum.map(offsets, &(&1 - min_offset))
      third = drain_cfg.window_ms / 3
      assert Enum.any?(window_offsets, &(&1 < third))
      assert Enum.any?(window_offsets, &(&1 >= third and &1 < 2 * third))
      assert Enum.any?(window_offsets, &(&1 >= 2 * third))

      # Supervisor completes cleanly after all sockets have drained.
      assert :ok = Task.await(shutdown_task, 3_000)
    end

    test "skips waiting for the drain window when there are no active connections" do
      drain_cfg = %{readiness_delay_ms: 80, window_ms: 2_000, close_grace_ms: 500}
      %{sup: sup} = start_supervised_replica("replica-empty", drain_cfg)

      started_at = System.monotonic_time(:millisecond)
      assert :ok = Supervisor.stop(sup, :normal)
      elapsed = System.monotonic_time(:millisecond) - started_at

      assert elapsed >= 60
      assert elapsed < 800
    end
  end

  defp start_supervised_replica(node_id, drain_cfg) do
    hub = unique_atom(:hub_drain)
    bp = start_supervised!({TestBackplane, hubs: [hub]}, id: unique_atom(:bp))
    drain_flag = Drain.new_flag()

    config =
      TestHelpers.sample_config(
        node_id: node_id,
        publish_token: "drain-secret",
        json_overrides: %{
          "drain" => %{
            "readiness_delay_ms" => drain_cfg.readiness_delay_ms,
            "window_ms" => drain_cfg.window_ms,
            "close_grace_ms" => drain_cfg.close_grace_ms
          }
        }
      )

    bandit_name = unique_atom(:bandit_drain)

    children = [
      {Hub, name: hub, partitions: 1},
      Supervisor.child_spec(
        {Bandit,
         plug:
           {Router,
            config: config, hub: hub, backplane: {TestBackplane, bp}, drain_flag: drain_flag},
         scheme: :http,
         ip: {127, 0, 0, 1},
         port: 0,
         startup_log: false,
         thousand_island_options: [supervisor_options: [name: bandit_name]]},
        id: bandit_name
      ),
      {Drain,
       id: unique_atom(:drain),
       flag: drain_flag,
       hub: hub,
       node_id: node_id,
       config: config.drain,
       poll_interval_ms: 10}
    ]

    {:ok, sup} = Supervisor.start_link(children, strategy: :one_for_one)

    on_exit(fn ->
      if Process.alive?(sup) do
        Supervisor.stop(sup, :normal)
      end
    end)

    {_id, bandit_pid, _type, _modules} =
      sup
      |> Supervisor.which_children()
      |> Enum.find(fn {id, _pid, _type, _mods} -> id == bandit_name end)

    {:ok, {_ip, port}} = ThousandIsland.listener_info(bandit_pid)
    %{sup: sup, port: port, hub: hub, drain_flag: drain_flag}
  end

  defp await_close_with_timestamp(client, timeout) do
    case TestWsClient.recv_frame(client, timeout) do
      {:ok, {:close, code, reason}} ->
        {code, reason, System.monotonic_time(:millisecond)}

      {:ok, _other} ->
        await_close_with_timestamp(client, timeout)

      other ->
        flunk("Expected WebSocket close frame 1001, got: #{inspect(other)}")
    end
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

  defp eventually(fun, attempts \\ 40)
  defp eventually(fun, 0), do: assert(fun.())

  defp eventually(fun, attempts) do
    if fun.() do
      :ok
    else
      Process.sleep(10)
      eventually(fun, attempts - 1)
    end
  end

  defp unique_atom(prefix), do: :"#{prefix}_#{System.unique_integer([:positive])}"
end
