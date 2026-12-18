defmodule BroadcastService.ConfigTest do
  use ExUnit.Case, async: true

  alias BroadcastService.Config
  alias BroadcastService.TestHelpers

  describe "load/1 and load!/1" do
    test "loads valid config.json and merges NODE_ID and PUBLISH_TOKEN" do
      path = write_tmp_config!(TestHelpers.sample_config_json())

      env = %{
        "CONFIG_PATH" => path,
        "NODE_ID" => "replica-a",
        "PUBLISH_TOKEN" => "super-secret"
      }

      assert {:ok, %Config{} = config} = Config.load(&Map.get(env, &1))
      assert config.node_id == "replica-a"
      assert config.publish_token == "super-secret"
      assert config.server == %{host: "127.0.0.1", ip: {127, 0, 0, 1}, port: 8080}
      assert config.limits == %{max_payload_bytes: 65_536}
      assert config.websocket == %{idle_timeout_ms: 60_000, ping_interval_ms: 25_000}

      assert config.backplane == %{
               host: "127.0.0.1",
               port: 6379,
               channel: "broadcast:messages",
               connect_timeout_ms: 5_000,
               command_timeout_ms: 2_000
             }

      assert config.presence == %{
               key: "broadcast:presence",
               heartbeat_interval_ms: 5_000,
               ttl_ms: 15_000
             }

      assert config.drain == %{
               readiness_delay_ms: 5_000,
               window_ms: 10_000,
               close_grace_ms: 5_000
             }
    end

    test "falls back to system hostname when NODE_ID is missing or empty" do
      path = write_tmp_config!(TestHelpers.sample_config_json())

      env = %{"CONFIG_PATH" => path, "NODE_ID" => "", "PUBLISH_TOKEN" => "tok"}
      assert {:ok, %Config{node_id: node_id}} = Config.load(&Map.get(env, &1))
      assert node_id == Config.default_node_id()
    end

    test "fails when CONFIG_PATH or PUBLISH_TOKEN is missing" do
      assert {:error, msg} = Config.load(fn _ -> nil end)
      assert msg =~ "CONFIG_PATH"

      path = write_tmp_config!(TestHelpers.sample_config_json())
      assert {:error, msg} = Config.load(&Map.get(%{"CONFIG_PATH" => path}, &1))
      assert msg =~ "PUBLISH_TOKEN"

      assert_raise ArgumentError, ~r/PUBLISH_TOKEN/, fn ->
        Config.load!(&Map.get(%{"CONFIG_PATH" => path}, &1))
      end
    end

    test "fails when CONFIG_PATH points to a missing file" do
      env = %{"CONFIG_PATH" => "/nonexistent/broadcast_config.json", "PUBLISH_TOKEN" => "tok"}
      assert {:error, msg} = Config.load(&Map.get(env, &1))
      assert msg =~ "could not read CONFIG_PATH"
    end
  end

  describe "from_json/2 validation" do
    test "accepts localhost and IPv4/IPv6 server hosts" do
      overrides = %{node_id: "n1", publish_token: "t1"}

      assert {:ok, cfg} =
               Config.from_json(
                 TestHelpers.sample_config_json(%{"server" => %{"host" => "localhost"}}),
                 overrides
               )

      assert cfg.server.ip == {127, 0, 0, 1}

      assert {:ok, cfg} =
               Config.from_json(
                 TestHelpers.sample_config_json(%{"server" => %{"host" => "0.0.0.0"}}),
                 overrides
               )

      assert cfg.server.ip == {0, 0, 0, 0}

      assert {:ok, cfg} =
               Config.from_json(
                 TestHelpers.sample_config_json(%{"server" => %{"host" => "::"}}),
                 overrides
               )

      assert cfg.server.ip == {0, 0, 0, 0, 0, 0, 0, 0}
    end

    test "allows ping_interval_ms = 0 to disable periodic pings" do
      json = TestHelpers.sample_config_json(%{"websocket" => %{"ping_interval_ms" => 0}})

      assert {:ok, cfg} = Config.from_json(json, %{node_id: "n1", publish_token: "t1"})
      assert cfg.websocket.ping_interval_ms == 0
    end

    test "rejects invalid JSON and non-object root" do
      overrides = %{node_id: "n1", publish_token: "t1"}

      assert {:error, msg} = Config.from_json("{bad json", overrides)
      assert msg =~ "invalid config JSON"

      assert {:error, msg} = Config.from_json("[]", overrides)
      assert msg =~ "JSON object"
    end

    test "rejects invalid ports, limits, ping/idle, and presence ttl constraints" do
      overrides = %{node_id: "n1", publish_token: "t1"}

      cases = [
        {%{"server" => %{"port" => 0}}, "server.port"},
        {%{"server" => %{"port" => 70_000}}, "server.port"},
        {%{"server" => %{"host" => "not-an-ip"}}, "server.host"},
        {%{"limits" => %{"max_payload_bytes" => 0}}, "limits.max_payload_bytes"},
        {%{"websocket" => %{"idle_timeout_ms" => 10_000, "ping_interval_ms" => 10_000}},
         "ping_interval_ms"},
        {%{"backplane" => %{"channel" => ""}}, "backplane.channel"},
        {%{"presence" => %{"heartbeat_interval_ms" => 5_000, "ttl_ms" => 5_000}},
         "presence.ttl_ms"},
        {%{"drain" => %{"readiness_delay_ms" => -1}}, "drain.readiness_delay_ms"},
        {%{"drain" => %{"window_ms" => 0}}, "drain.window_ms"},
        {%{"drain" => %{"close_grace_ms" => 0}}, "drain.close_grace_ms"}
      ]

      for {patch, expected_substr} <- cases do
        json = TestHelpers.sample_config_json(patch)
        assert {:error, msg} = Config.from_json(json, overrides)
        assert msg =~ expected_substr
      end
    end
  end

  defp write_tmp_config!(content) do
    dir = Path.join(System.tmp_dir!(), "broadcast_cfg_#{System.unique_integer([:positive])}")
    File.mkdir_p!(dir)
    path = Path.join(dir, "config.json")
    File.write!(path, content)
    on_exit(fn -> File.rm_rf!(dir) end)
    path
  end
end
