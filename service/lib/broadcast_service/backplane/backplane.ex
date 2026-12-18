defmodule BroadcastService.Backplane do
  @moduledoc """
  Behaviour for the cross-replica pub/sub and presence backplane.
  """

  @type context :: term()

  @callback publish(context(), binary()) :: :ok | {:error, term()}
  @callback estimate_recipients(context()) :: {:ok, non_neg_integer()} | {:error, term()}

  @doc """
  Publishes a pre-serialized broadcast JSON frame to the backplane.
  """
  @spec publish({module(), context()}, binary()) :: :ok | {:error, term()}
  def publish({module, ctx}, frame) when is_atom(module) and is_binary(frame) do
    module.publish(ctx, frame)
  end

  @doc """
  Returns the estimated total recipients across active replicas.
  """
  @spec estimate_recipients({module(), context()}) :: {:ok, non_neg_integer()} | {:error, term()}
  def estimate_recipients({module, ctx}) when is_atom(module) do
    module.estimate_recipients(ctx)
  end
end
