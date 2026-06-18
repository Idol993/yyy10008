defmodule PixelCanvasWeb do
  def controller do
    quote do
      use Phoenix.Controller, formats: [:json, :html]
      import Plug.Conn
      alias PixelCanvasWeb.Router.Helpers, as: Routes
    end
  end

  def view do
    quote do
      use Phoenix.View,
        root: "lib/pixel_canvas_web/templates",
        namespace: PixelCanvasWeb
    end
  end

  def channel do
    quote do
      use Phoenix.Channel
    end
  end

  defmacro __using__(which) when is_atom(which) do
    apply(__MODULE__, which, [])
  end
end
