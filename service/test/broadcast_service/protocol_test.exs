defmodule BroadcastService.ProtocolTest do
  use ExUnit.Case, async: true

  alias BroadcastService.Protocol

  @uuid_v4_regex ~r/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/

  test "uuid_v4/0 returns unique RFC 4122 version 4 UUIDs" do
    uuids = for _ <- 1..50, do: Protocol.uuid_v4()

    for uuid <- uuids do
      assert uuid =~ @uuid_v4_regex
    end

    assert length(Enum.uniq(uuids)) == 50
  end

  test "iso8601_now/0 returns valid UTC ISO-8601 timestamp" do
    ts = Protocol.iso8601_now()
    assert {:ok, %DateTime{}, 0} = DateTime.from_iso8601(ts)
    assert String.ends_with?(ts, "Z")
  end

  test "encode_welcome/2 encodes welcome frame matching contract" do
    frame = Protocol.encode_welcome("replica-a", "2026-12-18T20:00:00.000Z")

    assert Jason.decode!(frame) == %{
             "type" => "welcome",
             "node" => "replica-a",
             "ts" => "2026-12-18T20:00:00.000Z"
           }
  end

  test "build_message_envelope/1 encodes message frame with id, ts, and data" do
    {id, frame} = Protocol.build_message_envelope(%{"goal" => 1})
    decoded = Jason.decode!(frame)

    assert id =~ @uuid_v4_regex
    assert decoded["type"] == "message"
    assert decoded["id"] == id
    assert {:ok, %DateTime{}, 0} = DateTime.from_iso8601(decoded["ts"])
    assert decoded["data"] == %{"goal" => 1}
  end

  describe "decode_publish_body/1" do
    test "accepts objects with any JSON value under data, including null and false" do
      for {raw, expected} <- [
            {~s({"data":{"a":1}}), %{"a" => 1}},
            {~s({"data":null}), nil},
            {~s({"data":false}), false},
            {~s({"data":true}), true},
            {~s({"data":0}), 0},
            {~s({"data":""}), ""},
            {~s({"data":[1,2,3]}), [1, 2, 3]}
          ] do
        assert {:ok, ^expected} = Protocol.decode_publish_body(raw)
      end
    end

    test "returns missing_data when JSON is valid but lacks the data key or is not an object" do
      for raw <- ["{}", ~s({"payload":1}), "null", "[]", ~s("hello"), "123", "false"] do
        assert {:error, :missing_data} = Protocol.decode_publish_body(raw)
      end
    end

    test "returns invalid_json on malformed JSON" do
      for raw <- ["", "{", ~s({"data":}), "not json"] do
        assert {:error, :invalid_json} = Protocol.decode_publish_body(raw)
      end
    end
  end

  describe "presence helpers" do
    test "encodes and parses valid count:unix_ts entries" do
      encoded = Protocol.encode_presence_value(42, 1_766_088_000)
      assert encoded == "42:1766088000"
      assert {:ok, {42, 1_766_088_000}} = Protocol.parse_presence_value(encoded)

      for invalid <- ["", "42", "-1:100", "42:-1", "42:100:extra", "abc:100", "42:xyz"] do
        assert :error = Protocol.parse_presence_value(invalid)
      end
    end

    test "sum_fresh_recipients/3 sums non-expired entries and ignores stale or malformed values" do
      now = 1_700_000_100
      ttl_ms = 15_000

      hgetall_entries = [
        "replica-a",
        "120:#{now - 2}",
        "replica-b",
        "80:#{now - 15}",
        "replica-c-skew",
        "5:#{now + 1}",
        "replica-stale",
        "999:#{now - 16}",
        "replica-corrupt",
        "bad-value"
      ]

      assert Protocol.sum_fresh_recipients(hgetall_entries, now, ttl_ms) == 205
    end
  end
end
