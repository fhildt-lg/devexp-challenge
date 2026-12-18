defmodule BroadcastService.Application do
  @moduledoc """
  OTP application and root supervision tree for `BroadcastService`.

  Children are started in dependency order so OTP shuts them down in reverse:
  1. `Bandit` stops accepting HTTP/WebSocket traffic and closes sockets
  2. `BroadcastService.Backplane.Redis` removes this replica's presence entry and closes Redis connections
  3. `BroadcastService.Hub` tears down the partitioned WebSocket `Registry`
  """

  use Application

  alias BroadcastService.Backplane.Redis
  alias BroadcastService.Config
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

    router_opts = [
      config: config,
      hub: Hub,
      backplane: {Redis, backplane_ctx}
    ]

    [
      {Hub, name: Hub},
      {Redis,
       name: Redis, config: config, hub: Hub, cmd_name: cmd_name, pubsub_name: pubsub_name},
      {Bandit,
       plug: {Router, router_opts}, scheme: :http, ip: config.server.ip, port: config.server.port}
    ]
  end
end
