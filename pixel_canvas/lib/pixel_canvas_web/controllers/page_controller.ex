defmodule PixelCanvasWeb.PageController do
  use PixelCanvasWeb, :controller

  def index(conn, _params) do
    conn
    |> put_resp_header("content-type", "text/html; charset=utf-8")
    |> send_file(200, Path.join(:code.priv_dir(:pixel_canvas), "static/index.html"))
  end
end
