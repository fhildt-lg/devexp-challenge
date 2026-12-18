defmodule BroadcastService.Config do
  @moduledoc """
  Typed runtime configuration loaded from a JSON file (`CONFIG_PATH`)
  and merged with instance/secret environment variables (`NODE_ID`, `PUBLISH_TOKEN`).
  """

  @type server_config :: %{
          host: String.t(),
          ip: :inet.ip_address(),
          port: 1..65_535
        }

  @type limits_config :: %{
          max_payload_bytes: pos_integer()
        }

  @type websocket_config :: %{
          idle_timeout_ms: pos_integer(),
          ping_interval_ms: non_neg_integer()
        }

  @type backplane_config :: %{
          host: String.t(),
          port: 1..65_535,
          channel: String.t(),
          connect_timeout_ms: pos_integer(),
          command_timeout_ms: pos_integer()
        }

  @type presence_config :: %{
          key: String.t(),
          heartbeat_interval_ms: pos_integer(),
          ttl_ms: pos_integer()
        }

  @type drain_config :: %{
          readiness_delay_ms: non_neg_integer(),
          window_ms: pos_integer(),
          close_grace_ms: pos_integer()
        }

  @type t :: %__MODULE__{
          node_id: String.t(),
          publish_token: String.t(),
          server: server_config(),
          limits: limits_config(),
          websocket: websocket_config(),
          backplane: backplane_config(),
          presence: presence_config(),
          drain: drain_config()
        }

  @enforce_keys [
    :node_id,
    :publish_token,
    :server,
    :limits,
    :websocket,
    :backplane,
    :presence,
    :drain
  ]
  defstruct @enforce_keys

  @doc """
  Loads and validates configuration from environment variables and the JSON file
  pointed to by `CONFIG_PATH`. Raises `ArgumentError` if invalid.
  """
  @spec load!((String.t() -> String.t() | nil)) :: t()
  def load!(env_fetcher \\ &System.get_env/1) do
    case load(env_fetcher) do
      {:ok, config} -> config
      {:error, reason} -> raise ArgumentError, "invalid broadcast service config: #{reason}"
    end
  end

  @doc """
  Loads and validates configuration from environment variables and the JSON file
  pointed to by `CONFIG_PATH`.
  """
  @spec load((String.t() -> String.t() | nil)) :: {:ok, t()} | {:error, String.t()}
  def load(env_fetcher \\ &System.get_env/1) do
    with {:ok, path} <- fetch_required_env(env_fetcher, "CONFIG_PATH"),
         {:ok, publish_token} <- fetch_required_env(env_fetcher, "PUBLISH_TOKEN"),
         {:ok, raw_json} <- read_config_file(path) do
      node_id = resolve_node_id(env_fetcher.("NODE_ID"))
      from_json(raw_json, %{node_id: node_id, publish_token: publish_token})
    end
  end

  @doc """
  Parses and validates a JSON configuration binary together with runtime
  overrides (`:node_id`, `:publish_token`).
  """
  @spec from_json(binary(), map()) :: {:ok, t()} | {:error, String.t()}
  def from_json(raw_json, env_overrides) when is_binary(raw_json) and is_map(env_overrides) do
    with {:ok, decoded} <- decode_json(raw_json),
         {:ok, node_id} <- validate_non_empty_string(env_overrides[:node_id], "NODE_ID"),
         {:ok, publish_token} <-
           validate_non_empty_string(env_overrides[:publish_token], "PUBLISH_TOKEN"),
         {:ok, server} <- parse_server(decoded["server"]),
         {:ok, limits} <- parse_limits(decoded["limits"]),
         {:ok, websocket} <- parse_websocket(decoded["websocket"]),
         {:ok, backplane} <- parse_backplane(decoded["backplane"]),
         {:ok, presence} <- parse_presence(decoded["presence"]),
         {:ok, drain} <- parse_drain(decoded["drain"]) do
      {:ok,
       %__MODULE__{
         node_id: node_id,
         publish_token: publish_token,
         server: server,
         limits: limits,
         websocket: websocket,
         backplane: backplane,
         presence: presence,
         drain: drain
       }}
    end
  end

  @doc """
  Returns the host name used as fallback `NODE_ID`.
  """
  @spec default_node_id() :: String.t()
  def default_node_id do
    {:ok, hostname} = :inet.gethostname()
    List.to_string(hostname)
  end

  defp resolve_node_id(nil), do: default_node_id()
  defp resolve_node_id(""), do: default_node_id()
  defp resolve_node_id(node_id), do: node_id

  defp fetch_required_env(env_fetcher, key) do
    case env_fetcher.(key) do
      value when is_binary(value) and byte_size(value) > 0 ->
        {:ok, value}

      _ ->
        {:error, "environment variable #{key} must be set and non-empty"}
    end
  end

  defp read_config_file(path) do
    case File.read(path) do
      {:ok, content} ->
        {:ok, content}

      {:error, reason} ->
        {:error, "could not read CONFIG_PATH #{path}: #{:file.format_error(reason)}"}
    end
  end

  defp decode_json(raw_json) do
    case Jason.decode(raw_json) do
      {:ok, map} when is_map(map) -> {:ok, map}
      {:ok, _other} -> {:error, "config root must be a JSON object"}
      {:error, err} -> {:error, "invalid config JSON: #{Exception.message(err)}"}
    end
  end

  defp parse_server(map) when is_map(map) do
    with {:ok, host} <- validate_non_empty_string(map["host"], "server.host"),
         {:ok, ip} <- parse_ip(host),
         {:ok, port} <- validate_port(map["port"], "server.port") do
      {:ok, %{host: host, ip: ip, port: port}}
    end
  end

  defp parse_server(_), do: {:error, "server must be a JSON object"}

  defp parse_limits(map) when is_map(map) do
    with {:ok, max_payload_bytes} <-
           validate_pos_int(map["max_payload_bytes"], "limits.max_payload_bytes") do
      {:ok, %{max_payload_bytes: max_payload_bytes}}
    end
  end

  defp parse_limits(_), do: {:error, "limits must be a JSON object"}

  defp parse_websocket(map) when is_map(map) do
    with {:ok, idle_timeout_ms} <-
           validate_pos_int(map["idle_timeout_ms"], "websocket.idle_timeout_ms"),
         {:ok, ping_interval_ms} <-
           validate_non_neg_int(map["ping_interval_ms"], "websocket.ping_interval_ms"),
         :ok <- validate_ping_lt_idle(ping_interval_ms, idle_timeout_ms) do
      {:ok, %{idle_timeout_ms: idle_timeout_ms, ping_interval_ms: ping_interval_ms}}
    end
  end

  defp parse_websocket(_), do: {:error, "websocket must be a JSON object"}

  defp parse_backplane(map) when is_map(map) do
    with {:ok, host} <- validate_non_empty_string(map["host"], "backplane.host"),
         {:ok, port} <- validate_port(map["port"], "backplane.port"),
         {:ok, channel} <- validate_non_empty_string(map["channel"], "backplane.channel"),
         {:ok, connect_timeout_ms} <-
           validate_pos_int(map["connect_timeout_ms"], "backplane.connect_timeout_ms"),
         {:ok, command_timeout_ms} <-
           validate_pos_int(map["command_timeout_ms"], "backplane.command_timeout_ms") do
      {:ok,
       %{
         host: host,
         port: port,
         channel: channel,
         connect_timeout_ms: connect_timeout_ms,
         command_timeout_ms: command_timeout_ms
       }}
    end
  end

  defp parse_backplane(_), do: {:error, "backplane must be a JSON object"}

  defp parse_presence(map) when is_map(map) do
    with {:ok, key} <- validate_non_empty_string(map["key"], "presence.key"),
         {:ok, heartbeat_interval_ms} <-
           validate_pos_int(map["heartbeat_interval_ms"], "presence.heartbeat_interval_ms"),
         {:ok, ttl_ms} <- validate_pos_int(map["ttl_ms"], "presence.ttl_ms"),
         :ok <- validate_ttl_gt_heartbeat(ttl_ms, heartbeat_interval_ms) do
      {:ok,
       %{
         key: key,
         heartbeat_interval_ms: heartbeat_interval_ms,
         ttl_ms: ttl_ms
       }}
    end
  end

  defp parse_presence(_), do: {:error, "presence must be a JSON object"}

  defp parse_drain(map) when is_map(map) do
    with {:ok, readiness_delay_ms} <-
           validate_non_neg_int(map["readiness_delay_ms"], "drain.readiness_delay_ms"),
         {:ok, window_ms} <-
           validate_pos_int(map["window_ms"], "drain.window_ms"),
         {:ok, close_grace_ms} <-
           validate_pos_int(map["close_grace_ms"], "drain.close_grace_ms") do
      {:ok,
       %{
         readiness_delay_ms: readiness_delay_ms,
         window_ms: window_ms,
         close_grace_ms: close_grace_ms
       }}
    end
  end

  defp parse_drain(_), do: {:error, "drain must be a JSON object"}

  defp parse_ip("localhost"), do: {:ok, {127, 0, 0, 1}}

  defp parse_ip(host) do
    case :inet.parse_address(String.to_charlist(host)) do
      {:ok, ip} ->
        {:ok, ip}

      {:error, _} ->
        {:error, "server.host must be an IP address or localhost, got: #{inspect(host)}"}
    end
  end

  defp validate_non_empty_string(value, _field)
       when is_binary(value) and byte_size(value) > 0,
       do: {:ok, value}

  defp validate_non_empty_string(_, field),
    do: {:error, "#{field} must be a non-empty string"}

  defp validate_port(port, _field) when is_integer(port) and port >= 1 and port <= 65_535,
    do: {:ok, port}

  defp validate_port(_, field),
    do: {:error, "#{field} must be an integer between 1 and 65535"}

  defp validate_pos_int(value, _field) when is_integer(value) and value > 0,
    do: {:ok, value}

  defp validate_pos_int(_, field),
    do: {:error, "#{field} must be a positive integer"}

  defp validate_non_neg_int(value, _field) when is_integer(value) and value >= 0,
    do: {:ok, value}

  defp validate_non_neg_int(_, field),
    do: {:error, "#{field} must be a non-negative integer"}

  defp validate_ping_lt_idle(0, _idle), do: :ok
  defp validate_ping_lt_idle(ping, idle) when ping < idle, do: :ok

  defp validate_ping_lt_idle(_ping, _idle),
    do: {:error, "websocket.ping_interval_ms must be less than websocket.idle_timeout_ms"}

  defp validate_ttl_gt_heartbeat(ttl, heartbeat) when ttl > heartbeat, do: :ok

  defp validate_ttl_gt_heartbeat(_ttl, _heartbeat),
    do: {:error, "presence.ttl_ms must be greater than presence.heartbeat_interval_ms"}
end
