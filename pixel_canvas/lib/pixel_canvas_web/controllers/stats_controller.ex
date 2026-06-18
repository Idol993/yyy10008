defmodule PixelCanvasWeb.StatsController do
  use PixelCanvasWeb, :controller

  alias PixelCanvas.Canvas.RateLimiter
  alias PixelCanvas.Canvas.StateSupervisor

  def index(conn, _params) do
    default_id = Application.get_env(:pixel_canvas, :default_canvas_id, "main")

    canvas_stats = case StateSupervisor.get_canvas_pid(default_id) do
      {:ok, pid} -> GenServer.call(pid, :get_stats)
      _ -> %{canvas_id: default_id, user_count: 0}
    end

    rate_stats = RateLimiter.get_stats()

    json(conn, %{
      canvas: canvas_stats,
      rate_limiter: rate_stats,
      system: %{
        otp_app: :pixel_canvas,
        version: "0.1.0",
        elixir_version: System.version(),
        uptime_ms: :erlang.statistics(:wall_clock) |> elem(0)
      }
    })
  end
end
