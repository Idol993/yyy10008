defmodule PixelCanvasWeb.CanvasChannel do
  @moduledoc """
  Phoenix Channel for realtime pixel collaboration.

  Events:
    Outgoing:
      "state_init"    - Initial full canvas snapshot (compressed)
      "pixel_op"      - Single pixel update from another user
      "pixel_batch"   - Batch pixel updates
      "rollback"      - Rollback notification
      "presence_diff" - User count change
      "rate_warning"  - Rate limit warning

    Incoming:
      "draw_pixel"    - User drawing a single pixel
      "draw_batch"    - User drawing multiple pixels
      "ping"          - Keepalive with client-side vector clock
  """
  use Phoenix.Channel

  alias PixelCanvas.Canvas.OT
  alias PixelCanvas.Canvas.StateSupervisor

  @max_batch_size 200

  @impl true
  def join("canvas:" <> canvas_id, _payload, socket) do
    user_id = socket.assigns.user_id

    case StateSupervisor.ensure_canvas(canvas_id) do
      {:ok, pid} ->
        GenServer.call(pid, {:user_joined, user_id})
        {:ok, state_pid} = StateSupervisor.get_canvas_pid(canvas_id)

        snapshot = GenServer.call(state_pid, :get_snapshot)
        stats = GenServer.call(state_pid, :get_stats)

        Phoenix.PubSub.subscribe(PixelCanvas.PubSub, "canvas_ops")

        send(self(), :after_join)

        socket = socket
        |> assign(:canvas_id, canvas_id)
        |> assign(:state_pid, state_pid)
        |> assign(:last_vc, snapshot.vector_clock)
        |> assign(:pending_ops, [])

        {:ok, %{
          snapshot: Base.encode64(snapshot.compressed),
          vector_clock: snapshot.vector_clock,
          dimensions: snapshot.dimensions,
          user_id: user_id,
          stats: stats
        }, socket}

      {:error, reason} ->
        {:error, %{reason: inspect(reason)}}
    end
  end

  @impl true
  def handle_in("draw_pixel", %{"x" => x, "y" => y, "color" => color}, socket) do
    canvas_id = socket.assigns.canvas_id
    user_id = socket.assigns.user_id
    state_pid = socket.assigns.state_pid

    op = OT.new_op(x, y, color, user_id, socket.assigns.last_vc)

    case GenServer.call(state_pid, {:apply_operation, op}) do
      {:ok, new_vc} ->
        broadcast_from!(socket, "pixel_op", %{
          ops: [op_to_map(op)],
          vector_clock: new_vc
        })
        {:reply, :ok, assign(socket, :last_vc, new_vc)}

      {:stale, server_vc} ->
        {:reply, {:error, %{code: "stale", server_vc: server_vc}}, socket}

      {:rate_limited, reason} ->
        push(socket, "rate_warning", %{reason: Atom.to_string(reason)})
        {:noreply, socket}
    end
  end

  @impl true
  def handle_in("draw_batch", %{"ops" => ops}, socket) when is_list(ops) do
    user_id = socket.assigns.user_id
    state_pid = socket.assigns.state_pid

    if length(ops) > @max_batch_size do
      {:reply, {:error, %{code: "batch_too_large", max: @max_batch_size}}, socket}
    else
      full_ops = Enum.map(ops, fn op_data ->
        OT.new_op(
          Map.get(op_data, "x", 0),
          Map.get(op_data, "y", 0),
          Map.get(op_data, "color", "#000000"),
          user_id,
          socket.assigns.last_vc
        )
      end)

      case GenServer.call(state_pid, {:apply_batch, full_ops, user_id}) do
        {:ok, applied_count, new_vc} ->
          if applied_count > 0 do
            applied_ops = Enum.take(full_ops, applied_count)
            broadcast_from!(socket, "pixel_op", %{
              ops: Enum.map(applied_ops, &op_to_map/1),
              vector_clock: new_vc
            })
          end
          {:reply, {:ok, %{applied: applied_count}}, assign(socket, :last_vc, new_vc)}
      end
    end
  end

  @impl true
  def handle_in("ping", %{"vc" => client_vc}, socket) do
    state_pid = socket.assigns.state_pid
    crdt = GenServer.call(state_pid, :get_state)
    server_vc = crdt.vector_clock
    {:reply, {:ok, %{server_vc: server_vc, delta_vc: vc_delta(server_vc, client_vc)}}, socket}
  end

  @impl true
  def handle_in(event, payload, socket) do
    {:reply, {:error, %{code: "unknown_event", event: event}}, socket}
  end

  @impl true
  def handle_info({:pixel_op, op}, socket) do
    push(socket, "pixel_op", %{ops: [op_to_map(op)]})
    {:noreply, socket}
  end

  @impl true
  def handle_info({:pixel_batch, ops}, socket) do
    push(socket, "pixel_op", %{ops: Enum.map(ops, &op_to_map/1)})
    {:noreply, socket}
  end

  @impl true
  def handle_info({:rollback, count}, socket) do
    push(socket, "rollback", %{count: count, action: "reload_snapshot"})
    {:noreply, socket}
  end

  @impl true
  def handle_info(:after_join, socket) do
    push(socket, "welcome", %{message: "Connected to canvas"})
    {:noreply, socket}
  end

  @impl true
  def terminate(_reason, socket) do
    if socket.assigns[:state_pid] do
      GenServer.cast(socket.assigns.state_pid, {:user_left, socket.assigns.user_id})
    end
    :ok
  end

  defp op_to_map(op) do
    %{
      x: op.x,
      y: op.y,
      color: op.color,
      user_id: op.user_id,
      ts: op.timestamp,
      op_id: op.op_id
    }
  end

  defp vc_delta(server_vc, client_vc) when is_map(client_vc) do
    all_keys = Map.keys(server_vc) ++ Map.keys(client_vc) |> Enum.uniq()
    Enum.reduce(all_keys, %{}, fn k, acc ->
      s = Map.get(server_vc, k, 0)
      c = Map.get(client_vc, k, 0)
      if s > c, do: Map.put(acc, k, s - c), else: acc
    end)
  end
  defp vc_delta(_, _), do: %{}
end
