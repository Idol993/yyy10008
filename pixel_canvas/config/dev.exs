import Config

config :pixel_canvas, PixelCanvasWeb.Endpoint,
  http: [ip: {127, 0, 0, 1}, port: 4000],
  check_origin: false,
  code_reloader: false,
  debug_errors: true,
  secret_key_base: "pixel_canvas_dev_secret_key_base_please_change_in_production_1234567890",
  pubsub_server: PixelCanvas.PubSub,
  live_view: [signing_salt: "pixel_canvas_live_view_salt"]

config :logger, :console,
  format: "$time $metadata[$level] $message\n",
  metadata: [:request_id]
