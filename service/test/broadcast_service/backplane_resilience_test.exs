defmodule BroadcastService.BackplaneResilienceTest do
  use ExUnit.Case, async: true

  alias BroadcastService.Backplane.Presence
  alias BroadcastService.Backplane.Subscriber
  alias BroadcastService.Hub

  describe "Subscriber resilience" do
    test "survives PubSub disconnect/reconnect cycle and keeps fanning out messages" do
      hub = :"hub_sub_res_#{System.unique_integer([:positive])}"
      start_supervised!({Hub, name: hub, partitions: 1})
      {:ok, _} = Hub.register(hub)

      sub_ref = make_ref()

      sub_pid =
        start_supervised!(
          {Subscriber,
           pubsub: :fake_pubsub,
           channel: "broadcast:messages",
           hub: hub,
           subscribe_fn: fn :fake_pubsub, "broadcast:messages", _pid -> {:ok, sub_ref} end}
        )

      # Initial subscribe confirmation
      send(
        sub_pid,
        {:redix_pubsub, :fake_pubsub, sub_ref, :subscribed, %{channel: "broadcast:messages"}}
      )

      # Simulated Redis restart / disconnection
      send(
        sub_pid,
        {:redix_pubsub, :fake_pubsub, sub_ref, :disconnected,
         %{error: %Redix.ConnectionError{reason: :closed}}}
      )

      # Unexpected message must also be tolerated
      send(sub_pid, :unexpected_noise)

      # Reconnection confirmation
      send(
        sub_pid,
        {:redix_pubsub, :fake_pubsub, sub_ref, :subscribed, %{channel: "broadcast:messages"}}
      )

      # Message published after reconnect reaches Hub
      frame = ~s({"type":"message","id":"abc","ts":"2026-12-18T20:00:00.000Z","data":42})

      send(
        sub_pid,
        {:redix_pubsub, :fake_pubsub, sub_ref, :message,
         %{channel: "broadcast:messages", payload: frame}}
      )

      assert_receive {:broadcast, ^frame}, 1_000
      assert Process.alive?(sub_pid)
    end
  end

  describe "Presence resilience and graceful cleanup" do
    test "survives Redis errors and exits during heartbeats, recovers, and calls HDEL on shutdown" do
      hub = :"hub_pres_res_#{System.unique_integer([:positive])}"
      start_supervised!({Hub, name: hub, partitions: 1})
      {:ok, _} = Hub.register(hub)

      test_pid = self()
      counter = start_supervised!({Agent, fn -> 0 end})

      command_fn = fn _conn, cmd, _opts ->
        send(test_pid, {:redis_cmd, cmd})

        case cmd do
          ["HSET", _, _, _] ->
            attempt = Agent.get_and_update(counter, fn n -> {n + 1, n + 1} end)

            case attempt do
              1 -> {:error, %Redix.ConnectionError{reason: :closed}}
              2 -> exit(:timeout)
              _ -> {:ok, 1}
            end

          ["HDEL", _, _] ->
            {:ok, 1}
        end
      end

      {:ok, presence_pid} =
        Presence.start_link(
          cmd_conn: :fake_cmd,
          hub: hub,
          node_id: "replica-a",
          presence_key: "broadcast:presence",
          heartbeat_interval_ms: 30,
          command_timeout_ms: 500,
          command_fn: command_fn,
          clock_fn: fn -> 1_766_088_000 end
        )

      # Attempt 1 (error), attempt 2 (exit), attempt 3 (recovery) — process stays alive!
      assert_receive {:redis_cmd, ["HSET", "broadcast:presence", "replica-a", "1:1766088000"]},
                     1_000

      assert_receive {:redis_cmd, ["HSET", "broadcast:presence", "replica-a", "1:1766088000"]},
                     1_000

      assert_receive {:redis_cmd, ["HSET", "broadcast:presence", "replica-a", "1:1766088000"]},
                     1_000

      assert Process.alive?(presence_pid)

      # Graceful shutdown triggers HDEL
      :ok = GenServer.stop(presence_pid)
      assert_receive {:redis_cmd, ["HDEL", "broadcast:presence", "replica-a"]}, 1_000
    end

    test "does not crash on terminate if HDEL fails" do
      hub = :"hub_pres_term_#{System.unique_integer([:positive])}"
      start_supervised!({Hub, name: hub, partitions: 1})

      command_fn = fn _conn, _cmd, _opts ->
        {:error, %Redix.ConnectionError{reason: :closed}}
      end

      {:ok, presence_pid} =
        Presence.start_link(
          cmd_conn: :fake_cmd,
          hub: hub,
          node_id: "replica-down",
          presence_key: "broadcast:presence",
          heartbeat_interval_ms: 5_000,
          command_timeout_ms: 500,
          command_fn: command_fn
        )

      assert :ok == GenServer.stop(presence_pid)
    end
  end
end
