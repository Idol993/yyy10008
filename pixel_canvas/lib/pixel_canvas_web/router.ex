defmodule PixelCanvasWeb.Router do
  use PixelCanvasWeb, :router

  pipeline :api do
    plug :accepts, ["json"]
  end

  pipeline :browser do
    plug :accepts, ["html"]
    plug :fetch_session
    plug :fetch_live_flash
    plug :protect_from_forgery
    plug :put_secure_browser_headers
  end

  scope "/", PixelCanvasWeb do
    pipe_through :browser

    get "/", PageController, :index
  end

  scope "/api", PixelCanvasWeb do
    pipe_through :api

    get "/canvas/:id", CanvasController, :show
    get "/canvas/:id/snapshot", CanvasController, :snapshot
    get "/canvas/:id/history", CanvasController, :history
    post "/canvas/:id/rollback", CanvasController, :rollback
    get "/stats", StatsController, :index
  end

  defmodule UserSocket do
    use Phoenix.Socket

    channel "canvas:*", PixelCanvasWeb.CanvasChannel

    @impl true
    def connect(_params, socket, _connect_info) do
      user_id = :crypto.strong_rand_bytes(16) |> Base.encode16(case: :lower)
      {:ok, assign(socket, :user_id, user_id)}
    end

    @impl true
    def id(_socket), do: nil
  end
end
