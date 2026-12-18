defmodule BroadcastService do
  @moduledoc """
  Horizontal WebSocket broadcast service.
  """

  @doc """
  Returns the service application name.
  """
  @spec app_name() :: atom()
  def app_name, do: :broadcast_service
end
