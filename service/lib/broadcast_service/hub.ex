defmodule BroadcastService.Hub do
  @moduledoc """
  Partitioned `Registry` (`keys: :duplicate`) tracking local WebSocket processes
  and fanning out pre-serialized JSON frames with zero per-client encoding.
  """

  @topic :clients

  @doc """
  Returns a child spec for the partitioned WebSocket `Registry`.
  """
  @spec child_spec(keyword()) :: Supervisor.child_spec()
  def child_spec(opts) do
    name = Keyword.get(opts, :name, __MODULE__)
    partitions = Keyword.get(opts, :partitions, System.schedulers_online())

    Registry.child_spec(
      keys: :duplicate,
      name: name,
      partitions: partitions
    )
  end

  @doc """
  Registers the calling WebSocket process for broadcast fanout.
  """
  @spec register(Registry.registry()) :: {:ok, pid()} | {:error, {:already_registered, pid()}}
  def register(registry \\ __MODULE__) do
    Registry.register(registry, @topic, :ok)
  end

  @doc """
  Returns the current number of locally connected WebSocket processes.
  """
  @spec connection_count(Registry.registry()) :: non_neg_integer()
  def connection_count(registry \\ __MODULE__) do
    Registry.count(registry)
  end

  @doc """
  Returns a snapshot of all locally registered WebSocket process PIDs.
  """
  @spec list_pids(Registry.registry()) :: [pid()]
  def list_pids(registry \\ __MODULE__) do
    Registry.select(registry, [{{@topic, :"$1", :_}, [], [:"$1"]}])
  end

  @doc """
  Sends a pre-serialized JSON binary frame to every locally registered WebSocket process.
  """
  @spec fanout(Registry.registry(), binary()) :: :ok
  def fanout(registry \\ __MODULE__, frame) when is_binary(frame) do
    Registry.dispatch(registry, @topic, fn entries ->
      for {pid, _value} <- entries do
        send(pid, {:broadcast, frame})
      end
    end)
  end
end
