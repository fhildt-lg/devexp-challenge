defmodule BroadcastService.RedisIntegrationTest do
  use ExUnit.Case, async: false

  @moduletag :redis

  alias BroadcastService.Backplane
  alias BroadcastService.Backplane.Redis
  alias BroadcastService.Hub
  alias BroadcastService.TestHelpers

  test "publishes across two replicas via real Valkey/Redis PubSub and tracks presence" do
    host = System.get_env("REDIS_HOST", "127.0.0.1")
    port = System.get_env("REDIS_PORT", "6379") |> String.to_integer()
    suffix = System.unique_integer([:positive])
    channel = "broadcast:test:#{suffix}"
    presence_key = "broadcast:presence:test:#{suffix}"

    overrides = %{
      "backplane" => %{"host" => host, "port" => port, "channel" => channel},
      "presence" => %{"key" => presence_key, "heartbeat_interval_ms" => 100, "ttl_ms" => 5_000}
    }

    cfg_a = TestHelpers.sample_config(node_id: "replica-a", json_overrides: overrides)
    cfg_b = TestHelpers.sample_config(node_id: "replica-b", json_overrides: overrides)

    hub_a = :"redis_hub_a_#{suffix}"
    hub_b = :"redis_hub_b_#{suffix}"
    start_supervised!({Hub, name: hub_a, partitions: 1}, id: hub_a)
    start_supervised!({Hub, name: hub_b, partitions: 1}, id: hub_b)

    cmd_a = :"redis_cmd_a_#{suffix}"
    pubsub_a = :"redis_pubsub_a_#{suffix}"
    cmd_b = :"redis_cmd_b_#{suffix}"
    pubsub_b = :"redis_pubsub_b_#{suffix}"

    start_supervised!(
      {Redis,
       name: :"redis_sup_a_#{suffix}",
       config: cfg_a,
       hub: hub_a,
       cmd_name: cmd_a,
       pubsub_name: pubsub_a,
       subscriber_name: :"redis_sub_a_#{suffix}",
       presence_name: :"redis_pres_a_#{suffix}"},
      id: :redis_a
    )

    sup_b =
      start_supervised!(
        {Redis,
         name: :"redis_sup_b_#{suffix}",
         config: cfg_b,
         hub: hub_b,
         cmd_name: cmd_b,
         pubsub_name: pubsub_b,
         subscriber_name: :"redis_sub_b_#{suffix}",
         presence_name: :"redis_pres_b_#{suffix}"},
        id: :redis_b
      )

    {:ok, _} = Hub.register(hub_a)
    {:ok, _} = Hub.register(hub_b)

    ctx_a = Redis.build_context(cfg_a, cmd_a)
    bp_a = {Redis, ctx_a}

    # Wait briefly for async connect + subscribe + heartbeat
    Process.sleep(300)

    assert {:ok, 2} = Backplane.estimate_recipients(bp_a)

    frame = ~s({"type":"message","id":"redis-test-1","ts":"2026-12-18T20:00:00.000Z","data":"ok"})
    assert :ok = Backplane.publish(bp_a, frame)

    # Both hubs registered this test process, so we receive the frame twice (once per replica)
    assert_receive {:broadcast, ^frame}, 2_000
    assert_receive {:broadcast, ^frame}, 2_000

    # Stopping replica B removes its presence entry via HDEL
    :ok = Supervisor.stop(sup_b)
    Process.sleep(150)
    assert {:ok, 1} = Backplane.estimate_recipients(bp_a)
  end
end
