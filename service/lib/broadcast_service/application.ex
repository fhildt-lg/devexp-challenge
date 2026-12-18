defmodule BroadcastService.Application do
  @moduledoc """
  OTP application and root supervision tree for `BroadcastService`.

  Children are started in dependency order so OTP shuts them down in reverse:
  1. `BroadcastService.Drain` flips `/healthz` to `503`, waits `readiness_delay_ms`, and closes WebSockets staggered over `window_ms`
  2. `Bandit` stops accepting HTTP/WebSocket traffic and drains any remaining HTTP requests
  3. `BroadcastService.Backplane.Redis` removes this replica's presence entry and closes Redis connections
  4. `BroadcastService.Hub` tears down the partitioned WebSocket `Registry`
  """

  use Application

  alias BroadcastService.Backplane.Redis
  alias BroadcastService.Config
  alias BroadcastService.Drain
  alias BroadcastService.Hub
  alias BroadcastService.Router

  @impl Application
  def start(_type, _args) do
    children =
      if Application.get_env(:broadcast_service, :start_server, true) do
        build_runtime_children(Config.load!())
      else
        []
      end

    Supervisor.start_link(children,
      strategy: :one_for_one,
      name: BroadcastService.Supervisor
    )
  end

  defp build_runtime_children(%Config{} = config) do
    cmd_name = BroadcastService.Backplane.RedixCmd
    pubsub_name = BroadcastService.Backplane.RedixPubSub
    backplane_ctx = Redis.build_context(config, cmd_name)
    drain_flag = Drain.new_flag()

    router_opts = [
      config: config,
      hub: Hub,
      backplane: {Redis, backplane_ctx},
      drain_flag: drain_flag
    ]

    [
      {Hub, name: Hub},
      {Redis,
       name: Redis, config: config, hub: Hub, cmd_name: cmd_name, pubsub_name: pubsub_name},
      {Bandit,
       plug: {Router, router_opts}, scheme: :http, ip: config.server.ip, port: config.server.port},
      {Drain,
       name: Drain, flag: drain_flag, hub: Hub, node_id: config.node_id, config: config.drain}
    ]
  end
end
