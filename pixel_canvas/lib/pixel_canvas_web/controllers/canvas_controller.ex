defmodule PixelCanvasWeb.CanvasController do
  use PixelCanvasWeb, :controller

  alias PixelCanvas.Canvas.StateSupervisor

  def show(conn, %{"id" => id}) do
    case StateSupervisor.ensure_canvas(id) do
      {:ok, pid} ->
        stats = GenServer.call(pid, :get_stats)
        json(conn, %{canvas_id: id, stats: stats})
      {:error, reason} ->
        conn
        |> put_status(500)
        |> json(%{error: inspect(reason)})
    end
  end

  def snapshot(conn, %{"id" => id}) do
    case StateSupervisor.get_canvas_pid(id) do
      {:ok, pid} ->
        snapshot = GenServer.call(pid, :get_snapshot)
        conn
        |> put_resp_content_type("application/octet-stream")
        |> send_resp(200, snapshot.compressed)
      {:error, _} ->
        conn
        |> put_status(404)
        |> json(%{error: "canvas not found"})
    end
  end

  def history(conn, %{"id" => id}) do
    case StateSupervisor.get_canvas_pid(id) do
      {:ok, pid} ->
        history = GenServer.call(pid, :get_history)
        recent = Enum.take(history, -100)
        json(conn, %{canvas_id: id, recent_ops: length(recent), total: length(history)})
      {:error, _} ->
        conn
        |> put_status(404)
        |> json(%{error: "canvas not found"})
    end
  end

  def rollback(conn, %{"id" => id} = params) do
    count = Map.get(params, "count", "100") |> String.to_integer()
    user_id = Map.get(params, "user_id")

    case StateSupervisor.get_canvas_pid(id) do
      {:ok, pid} ->
        result = cond do
          user_id != nil and user_id != "" ->
            GenServer.call(pid, {:rollback_user, user_id})
          true ->
            GenServer.call(pid, {:rollback, count})
        end
        json(conn, %{result: inspect(result)})
      {:error, _} ->
        conn
        |> put_status(404)
        |> json(%{error: "canvas not found"})
    end
  end
end
