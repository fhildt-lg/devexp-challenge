{
  pkgs,
  lib,
  config,
  ...
}:

let
  elixirRuntimeInputs = [
    pkgs.git
    config.languages.elixir.package
    config.languages.elixir.erlang.package
  ];

  mixFormatHook = pkgs.writeShellApplication {
    name = "mix-format-service";
    runtimeInputs = elixirRuntimeInputs;
    text = ''
      repo_root="$(git rev-parse --show-toplevel)"
      export MIX_HOME="''${MIX_HOME:-$repo_root/.devenv/state/mix}"
      export ELIXIR_ERL_OPTIONS="''${ELIXIR_ERL_OPTIONS:-+fnu}"
      cd "$repo_root/service"
      exec mix format --check-formatted
    '';
  };

  mixCredoHook = pkgs.writeShellApplication {
    name = "mix-credo-service";
    runtimeInputs = elixirRuntimeInputs;
    text = ''
      repo_root="$(git rev-parse --show-toplevel)"
      export MIX_HOME="''${MIX_HOME:-$repo_root/.devenv/state/mix}"
      export ELIXIR_ERL_OPTIONS="''${ELIXIR_ERL_OPTIONS:-+fnu}"
      cd "$repo_root/service"
      exec mix credo --strict
    '';
  };
in
{
  # Ensure UTF-8 filename encoding in BEAM even when host locales differ from Nix glibc
  env.ELIXIR_ERL_OPTIONS = "+fnu";

  # Packages required across the repo:
  # - pkl: single source of truth for configuration
  # - nodejs_22: required (22+) by tools/broadcast-check.mjs
  packages = [
    pkgs.git
    pkgs.pkl
    pkgs.nodejs_22
  ];

  # Elixir toolchain pointed at service/
  languages.elixir = {
    enable = true;
    directory = "./service";
    mix.deps.enable = true;
  };

  # Git hooks (pre-commit) scoped to service/
  git-hooks.hooks = {
    mix-format = {
      enable = true;
      files = "^service/.*\\.exs?$";
      pass_filenames = false;
      entry = lib.mkForce (lib.getExe mixFormatHook);
    };

    credo = {
      enable = true;
      files = "^service/.*\\.exs?$";
      pass_filenames = false;
      entry = lib.mkForce (lib.getExe mixCredoHook);
    };
  };

  # Required challenge scripts (CHALLENGE.md)
  scripts = {
    "config:render" = {
      description = "Evaluate PKL modules and write generated config files";
      exec = ''
        set -euo pipefail
        repo_root="$(git rev-parse --show-toplevel)"
        tmp_dir="$(mktemp -d)"
        trap 'rm -rf "$tmp_dir"' EXIT

        pkl eval -m "$tmp_dir" "$repo_root/config/render.pkl" >/dev/null

        mkdir -p "$repo_root/generated"
        find "$repo_root/generated" -mindepth 1 -delete
        cp -R "$tmp_dir"/. "$repo_root/generated/"

        echo "Rendered configuration into generated/:"
        (cd "$repo_root" && find generated -maxdepth 2 -type f | sort | sed 's/^/  - /')
      '';
    };

    "stack:up" = {
      description = "Build container images and start the Docker Compose stack";
      exec = ''
        set -euo pipefail
        repo_root="$(git rev-parse --show-toplevel)"

        if [ ! -f "$repo_root/generated/docker-compose.yml" ] || \
           [ ! -f "$repo_root/generated/caddy.json" ] || \
           [ ! -f "$repo_root/generated/service-config.json" ] || \
           [ ! -f "$repo_root/generated/stack.env" ]; then
          config:render
        fi

        set -a
        # shellcheck disable=SC1091
        source "$repo_root/generated/stack.env"
        set +a

        export PUBLISH_TOKEN="''${PUBLISH_TOKEN:-dev-token}"

        docker compose -f "$repo_root/generated/docker-compose.yml" up --build -d --remove-orphans

        echo "Waiting for $REPLICAS healthy replica(s) behind $HEALTHZ_URL..."
        node -e '
          const url = process.env.HEALTHZ_URL;
          const expected = Number.parseInt(process.env.REPLICAS, 10);
          const timeoutMs = 60_000;
          const deadline = Date.now() + timeoutMs;

          const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

          async function main() {
            let lastSeen = [];
            while (Date.now() < deadline) {
              const seen = new Set();
              const maxProbes = Math.max(expected * 8, 16);
              for (let i = 0; i < maxProbes && seen.size < expected; i += 1) {
                try {
                  const res = await fetch(url, { signal: AbortSignal.timeout(2000) });
                  if (res.ok) {
                    const body = await res.json();
                    if (body && body.status === "ok" && typeof body.node === "string") {
                      seen.add(body.node);
                    }
                  }
                } catch {
                  // Stack or upstream still starting
                }
              }
              lastSeen = [...seen].sort();
              if (seen.size >= expected) {
                console.log("Stack is ready. Healthy replicas seen: " + lastSeen.join(", "));
                process.exit(0);
              }
              await sleep(500);
            }
            console.error(
              "Timed out waiting for " + expected + " healthy replica(s) at " + url +
              " (last seen: " + (lastSeen.join(", ") || "none") + ")"
            );
            process.exit(1);
          }

          main();
        '
      '';
    };

    "stack:check" = {
      description = "Run tools/broadcast-check.mjs against the running stack";
      exec = ''
        set -euo pipefail
        repo_root="$(git rev-parse --show-toplevel)"
        env_file="$repo_root/generated/stack.env"

        if [ ! -f "$env_file" ]; then
          echo "Missing generated/stack.env. Run config:render and stack:up first." >&2
          exit 1
        fi

        set -a
        # shellcheck disable=SC1090
        source "$env_file"
        set +a

        export PUBLISH_TOKEN="''${PUBLISH_TOKEN:-dev-token}"

        exec node "$repo_root/tools/broadcast-check.mjs" \
          --ws "$WS_URL" \
          --publish "$PUBLISH_URL" \
          --token "$PUBLISH_TOKEN" \
          --min-nodes "$REPLICAS" \
          "$@"
      '';
    };

    "stack:down" = {
      description = "Stop the Docker Compose stack";
      exec = ''
        set -euo pipefail
        repo_root="$(git rev-parse --show-toplevel)"
        compose_file="$repo_root/generated/docker-compose.yml"

        if [ ! -f "$compose_file" ]; then
          echo "generated/docker-compose.yml not found; nothing to stop."
          exit 0
        fi

        export PUBLISH_TOKEN="''${PUBLISH_TOKEN:-dev-token}"

        docker compose -f "$compose_file" down --remove-orphans
      '';
    };
  };

  enterTest = ''
    elixir --version
    pkl --version
    node --version
    (cd service && mix test)
  '';
}
