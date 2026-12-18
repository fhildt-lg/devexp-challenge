defmodule BroadcastService.Backplane.Redis do
  @moduledoc """
  Valkey/Redis backplane supervisor and `BroadcastService.Backplane` implementation.

  Uses two dedicated connections:
  - `Redix` for `PUBLISH`, `HSET`, `HDEL`, and `HGETALL`
  - `Redix.PubSub` for subscribing to the broadcast channel

  Both connections run with `sync_connect: false` and `exit_on_disconnection: false`
  so temporary Valkey/Redis restarts never crash the supervision tree.
  """

  use Supervisor

  @behaviour BroadcastService.Backplane

  alias BroadcastService.Backplane.Presence
  alias BroadcastService.Backplane.Subscriber
  alias BroadcastService.Config
  alias BroadcastService.Protocol

  @type context :: %{
          cmd_conn: Redix.connection(),
          channel: String.t(),
          presence_key: String.t(),
          presence_ttl_ms: pos_integer(),
          command_timeout_ms: pos_integer()
        }

  @doc """
  Starts the Redis/Valkey backplane supervision subtree.
  """
  @spec start_link(keyword()) :: Supervisor.on_start()
  def start_link(opts) do
    {sup_opts, init_opts} = Keyword.split(opts, [:name])
    Supervisor.start_link(__MODULE__, init_opts, sup_opts)
  end

  @doc """
  Builds the context map passed to `BroadcastService.Backplane` callbacks.
  """
  @spec build_context(Config.t(), Redix.connection()) :: context()
  def build_context(%Config{} = config, cmd_conn) do
    %{
      cmd_conn: cmd_conn,
      channel: config.backplane.channel,
      presence_key: config.presence.key,
      presence_ttl_ms: config.presence.ttl_ms,
      command_timeout_ms: config.backplane.command_timeout_ms
    }
  end

  @impl Supervisor
  def init(opts) do
    %Config{} = config = Keyword.fetch!(opts, :config)
    hub = Keyword.fetch!(opts, :hub)
    cmd_name = Keyword.get(opts, :cmd_name, BroadcastService.Backplane.RedixCmd)
    pubsub_name = Keyword.get(opts, :pubsub_name, BroadcastService.Backplane.RedixPubSub)
    subscriber_name = Keyword.get(opts, :subscriber_name, BroadcastService.Backplane.Subscriber)
    presence_name = Keyword.get(opts, :presence_name, BroadcastService.Backplane.Presence)

    common_redix_opts = [
      host: config.backplane.host,
      port: config.backplane.port,
      timeout: config.backplane.connect_timeout_ms,
      sync_connect: false,
      exit_on_disconnection: false
    ]

    children = [
      Supervisor.child_spec(
        {Redix, Keyword.put(common_redix_opts, :name, cmd_name)},
        id: {:redix_cmd, cmd_name}
      ),
      %{
        id: {:redix_pubsub, pubsub_name},
        start: {Redix.PubSub, :start_link, [Keyword.put(common_redix_opts, :name, pubsub_name)]}
      },
      {Subscriber,
       name: subscriber_name, pubsub: pubsub_name, channel: config.backplane.channel, hub: hub},
      {Presence,
       name: presence_name,
       cmd_conn: cmd_name,
       hub: hub,
       node_id: config.node_id,
       presence_key: config.presence.key,
       heartbeat_interval_ms: config.presence.heartbeat_interval_ms,
       command_timeout_ms: config.backplane.command_timeout_ms}
    ]

    Supervisor.init(children, strategy: :rest_for_one)
  end

  @impl BroadcastService.Backplane
  def publish(ctx, frame) when is_binary(frame) do
    case safe_command(ctx.cmd_conn, ["PUBLISH", ctx.channel, frame], ctx.command_timeout_ms) do
      {:ok, _subscribers} -> :ok
      {:error, reason} -> {:error, reason}
    end
  end

  @impl BroadcastService.Backplane
  def estimate_recipients(ctx) do
    case safe_command(ctx.cmd_conn, ["HGETALL", ctx.presence_key], ctx.command_timeout_ms) do
      {:ok, entries} when is_list(entries) ->
        now_sec = System.system_time(:second)
        {:ok, Protocol.sum_fresh_recipients(entries, now_sec, ctx.presence_ttl_ms)}

      {:ok, other} ->
        {:error, {:unexpected_reply, other}}

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp safe_command(conn, command, timeout) do
    Redix.command(conn, command, timeout: timeout)
  catch
    :exit, reason -> {:error, {:exit, reason}}
  end
end
