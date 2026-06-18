FROM elixir:1.15-alpine AS builder

RUN apk add --no-cache build-base npm git python3

WORKDIR /app

ENV MIX_ENV=prod

COPY mix.exs mix.lock* ./
RUN mix local.hex --force && \
    mix local.rebar --force && \
    mix deps.get --only prod

COPY lib ./lib
COPY config ./config
COPY priv ./priv

RUN mix compile

RUN mix release pixel_canvas

FROM elixir:1.15-alpine

RUN apk add --no-cache openssl ncurses-libs libstdc++

WORKDIR /app

ENV MIX_ENV=prod \
    REPLACE_OS_VARS=true \
    SHELL=/bin/sh

COPY --from=builder /app/_build/prod/rel/pixel_canvas ./

EXPOSE 4000

CMD ["bin/pixel_canvas", "start"]
