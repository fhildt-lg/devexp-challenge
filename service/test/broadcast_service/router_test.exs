defmodule BroadcastService.RouterTest do
  use ExUnit.Case, async: true

  import Plug.Conn
  import Plug.Test

  alias BroadcastService.Hub
  alias BroadcastService.Router
  alias BroadcastService.TestBackplane
  alias BroadcastService.TestHelpers

  setup do
    hub = :"hub_router_test_#{System.unique_integer([:positive])}"
    start_supervised!({Hub, name: hub, partitions: 1})
    backplane_pid = start_supervised!({TestBackplane, hubs: [hub]})
    config = TestHelpers.sample_config(node_id: "replica-a", publish_token: "secret-123")

    router_opts =
      Router.init(
        config: config,
        hub: hub,
        backplane: {TestBackplane, backplane_pid}
      )

    %{hub: hub, backplane_pid: backplane_pid, router_opts: router_opts, config: config}
  end

  describe "GET /healthz" do
    test "returns status ok, node id, and live local connection count", %{
      hub: hub,
      router_opts: opts
    } do
      conn = :get |> conn("/healthz") |> Router.call(opts)
      assert conn.status == 200
      assert get_resp_header(conn, "content-type") == ["application/json; charset=utf-8"]

      assert Jason.decode!(conn.resp_body) == %{
               "status" => "ok",
               "node" => "replica-a",
               "connections" => 0
             }

      {:ok, _} = Hub.register(hub)
      conn = :get |> conn("/healthz") |> Router.call(opts)

      assert Jason.decode!(conn.resp_body) == %{
               "status" => "ok",
               "node" => "replica-a",
               "connections" => 1
             }
    end
  end

  describe "POST /publish authentication" do
    test "rejects missing or invalid Bearer tokens with 401", %{router_opts: opts} do
      invalid_headers = [
        nil,
        "",
        "secret-123",
        "Basic secret-123",
        "Bearer wrong-token",
        "bearer secret-123",
        "Bearer secret-1234"
      ]

      for header <- invalid_headers do
        conn =
          :post
          |> conn("/publish", ~s({"data":1}))
          |> maybe_put_auth(header)
          |> Router.call(opts)

        assert conn.status == 401
        assert Jason.decode!(conn.resp_body) == %{"error" => "unauthorized"}
      end
    end
  end

  describe "POST /publish payload validation and size limits" do
    test "accepts valid JSON including data: null and data: false", %{
      backplane_pid: bp,
      router_opts: opts
    } do
      for {raw, expected_data} <- [
            {~s({"data":{"hello":"world"}}), %{"hello" => "world"}},
            {~s({"data":null}), nil},
            {~s({"data":false}), false}
          ] do
        conn =
          :post
          |> conn("/publish", raw)
          |> put_req_header("authorization", "Bearer secret-123")
          |> Router.call(opts)

        assert conn.status == 202
        body = Jason.decode!(conn.resp_body)
        assert is_binary(body["id"])
        assert body["recipients"] == 0

        last_frame = bp |> TestBackplane.published_frames() |> List.last() |> Jason.decode!()
        assert last_frame["type"] == "message"
        assert last_frame["id"] == body["id"]
        assert last_frame["data"] == expected_data
      end
    end

    test "returns 400 invalid_json for malformed JSON", %{router_opts: opts} do
      conn =
        :post
        |> conn("/publish", "{not valid")
        |> put_req_header("authorization", "Bearer secret-123")
        |> Router.call(opts)

      assert conn.status == 400
      assert Jason.decode!(conn.resp_body) == %{"error" => "invalid_json"}
    end

    test "returns 400 missing_data when data key is absent or root is not an object", %{
      router_opts: opts
    } do
      for raw <- ["{}", ~s({"foo":"bar"}), "null", "[]", "123"] do
        conn =
          :post
          |> conn("/publish", raw)
          |> put_req_header("authorization", "Bearer secret-123")
          |> Router.call(opts)

        assert conn.status == 400
        assert Jason.decode!(conn.resp_body) == %{"error" => "missing_data"}
      end
    end

    test "enforces strict 64 KiB body limit (65536 accepted, 65537 rejected with 413)", %{
      router_opts: opts
    } do
      prefix = ~s({"data":")
      suffix = ~s("})
      overhead = byte_size(prefix) + byte_size(suffix)

      exact_body = prefix <> String.duplicate("a", 65_536 - overhead) <> suffix
      assert byte_size(exact_body) == 65_536

      ok_conn =
        :post
        |> conn("/publish", exact_body)
        |> put_req_header("authorization", "Bearer secret-123")
        |> Router.call(opts)

      assert ok_conn.status == 202

      over_body = prefix <> String.duplicate("a", 65_537 - overhead) <> suffix
      assert byte_size(over_body) == 65_537

      too_large_conn =
        :post
        |> conn("/publish", over_body)
        |> put_req_header("authorization", "Bearer secret-123")
        |> Router.call(opts)

      assert too_large_conn.status == 413
      assert Jason.decode!(too_large_conn.resp_body) == %{"error" => "payload_too_large"}
    end

    test "rejects early with 413 when content-length header exceeds max_payload_bytes", %{
      router_opts: opts
    } do
      conn =
        :post
        |> conn("/publish", ~s({"data":"small"}))
        |> put_req_header("authorization", "Bearer secret-123")
        |> put_req_header("content-length", "65537")
        |> Router.call(opts)

      assert conn.status == 413
      assert Jason.decode!(conn.resp_body) == %{"error" => "payload_too_large"}
    end
  end

  describe "POST /publish backplane failure handling" do
    test "returns 503 and performs zero local fanout when backplane publish fails", %{
      hub: hub,
      backplane_pid: bp,
      router_opts: opts
    } do
      {:ok, _} = Hub.register(hub)
      TestBackplane.set_publish_result(bp, {:error, :closed})

      conn =
        :post
        |> conn("/publish", ~s({"data":"important"}))
        |> put_req_header("authorization", "Bearer secret-123")
        |> Router.call(opts)

      assert conn.status == 503
      assert Jason.decode!(conn.resp_body) == %{"error" => "backplane_unavailable"}
      refute_receive {:broadcast, _}, 50
    end

    test "returns 202 with local connection count fallback if estimate_recipients fails after publish",
         %{hub: hub, backplane_pid: bp, router_opts: opts} do
      {:ok, _} = Hub.register(hub)
      TestBackplane.set_estimate_result(bp, {:error, :timeout})

      conn =
        :post
        |> conn("/publish", ~s({"data":"delivered"}))
        |> put_req_header("authorization", "Bearer secret-123")
        |> Router.call(opts)

      assert conn.status == 202
      assert %{"id" => id, "recipients" => 1} = Jason.decode!(conn.resp_body)
      assert_receive {:broadcast, frame}
      assert Jason.decode!(frame)["id"] == id
    end
  end

  describe "unknown routes" do
    test "returns 404 not_found", %{router_opts: opts} do
      conn = :get |> conn("/nope") |> Router.call(opts)
      assert conn.status == 404
      assert Jason.decode!(conn.resp_body) == %{"error" => "not_found"}
    end
  end

  defp maybe_put_auth(conn, nil), do: conn
  defp maybe_put_auth(conn, value), do: put_req_header(conn, "authorization", value)
end
