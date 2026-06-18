import Config

config :pixel_canvas, PixelCanvasWeb.Endpoint,
  debug_errors: true,
  code_reloader: true,
  check_origin: false

config :logger, :console, format: "[$level] $message\n"
