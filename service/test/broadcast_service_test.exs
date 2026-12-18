defmodule BroadcastServiceTest do
  use ExUnit.Case, async: true

  test "returns the application name" do
    assert BroadcastService.app_name() == :broadcast_service
  end
end
