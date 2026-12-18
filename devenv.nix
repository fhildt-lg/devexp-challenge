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
        echo "TODO: stack:up not implemented yet" >&2
        exit 1
      '';
    };

    "stack:check" = {
      description = "Run tools/broadcast-check.mjs against the running stack";
      exec = ''
        echo "TODO: stack:check not implemented yet" >&2
        exit 1
      '';
    };

    "stack:down" = {
      description = "Stop the Docker Compose stack";
      exec = ''
        echo "TODO: stack:down not implemented yet" >&2
        exit 1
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
