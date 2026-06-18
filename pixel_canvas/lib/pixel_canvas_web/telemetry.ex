defmodule PixelCanvasWeb.Telemetry do
  use Supervisor
  import Telemetry.Metrics

  def start_link(arg) do
    Supervisor.start_link(__MODULE__, arg, name: __MODULE__)
  end

  @impl true
  def init(_arg) do
    children = [
      {Telemetry.Metrics.ConsoleReporter, metrics: metrics()}
    ]
    Supervisor.init(children, strategy: :one_for_one)
  end

  defp metrics do
    [
      counter("phoenix.channel_join.count", tags: [:channel]),
      counter("phoenix.channel_receive.count", tags: [:channel, :event]),
      distribution("phoenix.channel_handled_in.duration",
        tags: [:channel, :event],
        unit: {:native, :millisecond}
      ),
      last_value("pixel_canvas.users.count", tags: [:canvas_id]),
      counter("pixel_canvas.pixels.count", tags: [:user_id, :canvas_id]),
      counter("pixel_canvas.rollback.count", tags: [:reason])
    ]
  end
end
