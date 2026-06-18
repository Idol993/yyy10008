import Config

config :pixel_canvas,
  canvas_width: 1000,
  canvas_height: 1000,
  default_canvas_id: "main",
  max_pixels_per_second: 50,
  max_burst_pixels: 200,
  flood_detection_threshold: 100,
  flood_detection_window_ms: 3000,
  auto_rollback_enabled: true,
  operation_history_limit: 100_000

config :libcluster,
  topologies: [
    pixel_canvas_cluster: [
      strategy: Cluster.Strategy.Epmd,
      config: [hosts: [:"pixel1@127.0.0.1", :"pixel2@127.0.0.1"]]
    ]
  ]

config :pixel_canvas, PixelCanvasWeb.Endpoint,
  url: [host: "localhost"],
  http: [ip: {0, 0, 0, 0}, port: 4000],
  secret_key_base: "pixel_canvas_secret_key_base_change_in_production_please_use_a_long_random_string",
  render_errors: [view: PixelCanvasWeb.ErrorView, accepts: ~w(json)],
  pubsub_server: PixelCanvas.PubSub,
  live_view: [signing_salt: "pixel_canvas_live_view_salt"],
  check_origin: false

config :logger, :console,
  format: "$time $metadata[$level] $message\n",
  metadata: [:request_id]

config :phoenix, :json_library, Jason

import_config "#{config_env()}.exs"
