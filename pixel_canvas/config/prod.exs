import Config

config :pixel_canvas, PixelCanvasWeb.Endpoint,
  server: true,
  http: [port: {:system, "PORT"}],
  url: [host: {:system, "HOST"}, port: {:system, "PORT"}],
  cache_static_manifest: "priv/static/cache_manifest.json"

config :logger, level: :info
