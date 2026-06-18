defmodule PixelCanvas.Application do
  @moduledoc false

  use Application

  @impl true
  def start(_type, _args) do
    topologies = Application.get_env(:libcluster, :topologies, [])

    children = [
      {Horde.Registry, [name: PixelCanvas.Registry, keys: :unique, members: :auto]},
      {Cluster.Supervisor, [topologies, [name: PixelCanvas.ClusterSupervisor]]},
      {TelemetryPoller, [period: 10_000]},
      PixelCanvasWeb.Telemetry,
      {Phoenix.PubSub, name: PixelCanvas.PubSub},
      PixelCanvas.Canvas.StateSupervisor,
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
