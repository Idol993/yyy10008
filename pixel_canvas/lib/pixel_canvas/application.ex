defmodule PixelCanvas.Application do
  @moduledoc false

  use Application

  @impl true
  def start(_type, _args) do
    children = [
      {Registry, keys: :unique, name: PixelCanvas.CanvasRegistry},
      {PixelCanvas.Canvas.StateSupervisor, []},
      {Phoenix.PubSub, name: PixelCanvas.PubSub},
      PixelCanvas.Canvas.RateLimiter,
      PixelCanvasWeb.Endpoint
    ]

    opts = [strategy: :one_for_one, name: PixelCanvas.Supervisor]
    Supervisor.start_link(children, opts)
  end

  @impl true
  def config_change(changed, _new, removed) do
    PixelCanvasWeb.Endpoint.config_change(changed, removed)
    :ok
  end
end
