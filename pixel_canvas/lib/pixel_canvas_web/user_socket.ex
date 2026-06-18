defmodule PixelCanvasWeb.UserSocket do
  use Phoenix.Socket

  channel "canvas:*", PixelCanvasWeb.CanvasChannel

  @impl true
  def connect(params, socket, _connect_info) do
    user_id = params["user_id"] || generate_id()
    {:ok, assign(socket, :user_id, user_id)}
  end

  @impl true
  def id(_socket), do: nil

  defp generate_id do
    :crypto.strong_rand_bytes(8) |> Base.encode16(case: :lower)
  end
end
