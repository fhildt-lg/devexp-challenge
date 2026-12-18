defmodule BroadcastService.Protocol do
  @moduledoc """
  Pure wire-protocol helpers for JSON envelopes, publish validation,
  UUID v4 generation, ISO-8601 timestamps, and Redis presence parsing.
  """

  @doc """
  Generates a lowercase RFC 4122 UUID v4 string.
  """
  @spec uuid_v4() :: String.t()
  def uuid_v4 do
    <<u0::48, _::4, u1::12, _::2, u2::62>> = :crypto.strong_rand_bytes(16)

    <<a::binary-size(4), b::binary-size(2), c::binary-size(2), d::binary-size(2),
      e::binary-size(6)>> =
      <<u0::48, 4::4, u1::12, 2::2, u2::62>>

    Enum.map_join([a, b, c, d, e], "-", &Base.encode16(&1, case: :lower))
  end

  @doc """
  Returns the current UTC timestamp formatted as ISO-8601 with millisecond precision.
  """
  @spec iso8601_now() :: String.t()
  def iso8601_now do
    :millisecond
    |> DateTime.utc_now()
    |> DateTime.to_iso8601()
  end

  @doc """
  Encodes the initial `welcome` WebSocket frame.
  """
  @spec encode_welcome(String.t(), String.t()) :: binary()
  def encode_welcome(node_id, ts \\ iso8601_now()) do
    Jason.encode!(%{
      type: "welcome",
      node: node_id,
      ts: ts
    })
  end

  @doc """
  Builds and pre-encodes a broadcast `message` WebSocket frame.

  Returns `{id, json_frame}` so the same binary can be published once and
  fanned out without re-serialization.
  """
  @spec build_message_envelope(term(), String.t(), String.t()) :: {String.t(), binary()}
  def build_message_envelope(data, id \\ uuid_v4(), ts \\ iso8601_now()) do
    frame =
      Jason.encode!(%{
        type: "message",
        id: id,
        ts: ts,
        data: data
      })

    {id, frame}
  end

  @doc """
  Decodes and validates a `POST /publish` JSON body.

  Requires a JSON object containing the `"data"` key (values such as `null`
  or `false` are valid, matching the legacy service contract).
  """
  @spec decode_publish_body(binary()) ::
          {:ok, term()} | {:error, :invalid_json | :missing_data}
  def decode_publish_body(raw_body) when is_binary(raw_body) do
    case Jason.decode(raw_body) do
      {:ok, %{"data" => data}} -> {:ok, data}
      {:ok, _other} -> {:error, :missing_data}
      {:error, _reason} -> {:error, :invalid_json}
    end
  end

  @doc """
  Encodes a replica's connection count and Unix timestamp (seconds) for the
  Redis presence hash (`"<count>:<unix_ts>"`).
  """
  @spec encode_presence_value(non_neg_integer(), integer()) :: String.t()
  def encode_presence_value(count, unix_ts)
      when is_integer(count) and count >= 0 and is_integer(unix_ts) do
    "#{count}:#{unix_ts}"
  end

  @doc """
  Parses a presence hash value formatted as `"<count>:<unix_ts>"`.
  """
  @spec parse_presence_value(binary()) :: {:ok, {non_neg_integer(), integer()}} | :error
  def parse_presence_value(value) when is_binary(value) do
    case String.split(value, ":", parts: 2) do
      [count_str, ts_str] ->
        parse_count_and_ts(count_str, ts_str)

      _ ->
        :error
    end
  end

  def parse_presence_value(_), do: :error

  @doc """
  Sums connection counts from non-expired presence entries.

  Accepts either the flat `[field, value, ...]` list returned by Redis `HGETALL`
  or a `%{field => value}` map. Malformed and expired entries are ignored.
  """
  @spec sum_fresh_recipients([binary()] | map(), integer(), pos_integer()) :: non_neg_integer()
  def sum_fresh_recipients(entries, now_sec, ttl_ms) when is_list(entries) do
    entries
    |> Enum.chunk_every(2)
    |> Enum.reduce(0, fn
      [_field, value], acc -> acc + fresh_count(value, now_sec, ttl_ms)
      _, acc -> acc
    end)
  end

  def sum_fresh_recipients(entries, now_sec, ttl_ms) when is_map(entries) do
    Enum.reduce(entries, 0, fn {_field, value}, acc ->
      acc + fresh_count(value, now_sec, ttl_ms)
    end)
  end

  defp fresh_count(value, now_sec, ttl_ms) do
    case parse_presence_value(value) do
      {:ok, {count, ts}} when (now_sec - ts) * 1_000 <= ttl_ms -> count
      _ -> 0
    end
  end

  defp parse_count_and_ts(count_str, ts_str) do
    with {count, ""} when count >= 0 <- Integer.parse(count_str),
         {ts, ""} when ts >= 0 <- Integer.parse(ts_str) do
      {:ok, {count, ts}}
    else
      _ -> :error
    end
  end
end
