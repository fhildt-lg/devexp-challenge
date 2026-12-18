# syntax=docker/dockerfile:1

ARG ELIXIR_VERSION=1.18.3
ARG OTP_VERSION=27.3.4
ARG ALPINE_VERSION=3.21.3

ARG BUILDER_IMAGE="hexpm/elixir:${ELIXIR_VERSION}-erlang-${OTP_VERSION}-alpine-${ALPINE_VERSION}"
ARG RUNNER_IMAGE="alpine:${ALPINE_VERSION}"

FROM ${BUILDER_IMAGE} AS builder

ENV MIX_ENV=prod

WORKDIR /app

RUN mix local.hex --force && mix local.rebar --force

COPY mix.exs mix.lock ./
RUN mix deps.get --only prod

COPY config/config.exs config/config.exs
RUN mix deps.compile

COPY lib lib
RUN mix compile && mix release

FROM ${RUNNER_IMAGE} AS runner

RUN apk add --no-cache libstdc++ openssl ncurses-libs ca-certificates

ENV LANG=C.UTF-8 \
    ELIXIR_ERL_OPTIONS="+fnu" \
    RELEASE_DISTRIBUTION=none \
    RELEASE_TMP=/tmp

WORKDIR /app

RUN addgroup -S app && adduser -S -G app -h /app app

COPY --from=builder --chown=app:app /app/_build/prod/rel/broadcast_service ./

USER app

# Listening host/port and runtime settings are injected via CONFIG_PATH at startup.
CMD ["/app/bin/broadcast_service", "start"]
