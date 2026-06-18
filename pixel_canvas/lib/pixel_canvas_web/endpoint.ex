defmodule PixelCanvasWeb.Endpoint do
  use Phoenix.Endpoint, otp_app: :pixel_canvas

  @session_options [
    store: :cookie,
    key: "_pixel_canvas_key",
    signing_salt: "pixel_canvas_signing_salt"
  ]

  plug Plug.RequestId
  plug Plug.Telemetry, event_prefix: [:phoenix, :endpoint]

  plug Plug.Parsers,
    parsers: [:urlencoded, :multipart, :json],
    pass: ["*/*"],
    json_decoder: Phoenix.json_library()

  plug Plug.MethodOverride
  plug Plug.Head
  plug Plug.Session, @session_options

  plug CORSPlug,
    origin: ["*"],
    methods: ["GET", "POST", "OPTIONS"],
    headers: ["Authorization", "Content-Type", "Accept", "Origin", "User-Agent"]

  plug PixelCanvasWeb.Router
end
