defmodule BroadcastService.Backplane.Subscriber do
  @moduledoc """
  Subscribes to the Valkey/Redis PubSub channel and forwards every incoming
  pre-serialized broadcast frame to the local `BroadcastService.Hub`.

  Designed to survive transient Redis/Valkey disconnections and restarts
  without crashing its supervisor.
  """

  use GenServer

  require Logger

  alias BroadcastService.Hub

  @type state :: %{
          pubsub: Redix.PubSub.connection(),
          channel: String.t(),
          hub: Registry.registry(),
          subscribe_fn: (Redix.PubSub.connection(), String.t(), pid() -> {:ok, reference()}),
          ref: reference() | nil,
          connected: boolean()
        }

  @doc """
  Starts the subscriber process linked to the caller.
  """
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    {gen_opts, init_opts} = Keyword.split(opts, [:name])
    GenServer.start_link(__MODULE__, init_opts, gen_opts)
  end

  @impl true
  def init(opts) do
    state = %{
      pubsub: Keyword.fetch!(opts, :pubsub),
      channel: Keyword.fetch!(opts, :channel),
      hub: Keyword.fetch!(opts, :hub),
      subscribe_fn: Keyword.get(opts, :subscribe_fn, &Redix.PubSub.subscribe/3),
      ref: nil,
      connected: false
    }

    {:ok, state, {:continue, :subscribe}}
  end

  @impl true
  def handle_continue(:subscribe, state) do
    case safe_subscribe(state) do
      {:ok, ref} ->
        {:noreply, %{state | ref: ref}}

      {:error, reason} ->
        Logger.warning("Failed to register PubSub subscription, retrying: #{inspect(reason)}")
        Process.send_after(self(), :retry_subscribe, 1_000)
        {:noreply, state}
    end
  end

  @impl true
  def handle_info(:retry_subscribe, state) do
    handle_continue(:subscribe, state)
  end

  def handle_info(
        {:redix_pubsub, _pubsub, ref, :subscribed, %{channel: channel}},
        %{ref: ref} = state
      ) do
    Logger.info("Subscribed to backplane channel #{channel}")
    {:noreply, %{state | connected: true}}
  end

  def handle_info(
        {:redix_pubsub, _pubsub, ref, :disconnected, %{error: error}},
        %{ref: ref} = state
      ) do
    Logger.warning("Backplane PubSub disconnected: #{format_error(error)}")
    {:noreply, %{state | connected: false}}
  end

  def handle_info(
        {:redix_pubsub, _pubsub, ref, :unsubscribed, %{channel: channel}},
        %{ref: ref} = state
      ) do
    Logger.info("Unsubscribed from backplane channel #{channel}")
    {:noreply, %{state | connected: false}}
  end

  def handle_info(
        {:redix_pubsub, _pubsub, ref, :message, %{channel: channel, payload: frame}},
        %{ref: ref, channel: channel} = state
      )
      when is_binary(frame) do
    Hub.fanout(state.hub, frame)
    {:noreply, state}
  end

  def handle_info(other, state) do
    Logger.debug("Ignoring unexpected message in Subscriber: #{inspect(other)}")
    {:noreply, state}
  end

  defp safe_subscribe(state) do
    state.subscribe_fn.(state.pubsub, state.channel, self())
  catch
    :exit, reason -> {:error, {:exit, reason}}
  end

  defp format_error(%{__exception__: true} = err), do: Exception.message(err)
  defp format_error(other), do: inspect(other)
end
