defmodule PixelCanvasWeb.CanvasChannel do
  @moduledoc """
  Realtime Canvas Channel - Phoenix Channel implementation

  Events:
    Client -> Server:
      phx_join       - Join canvas room
      draw_pixel     - Single pixel draw
      draw_batch     - Batch pixel draw (max 200 per batch)
      ping           - Heartbeat with VC sync

    Server -> Client:
      phx_reply      - ACK for client operations
      pixel_op       - Broadcast pixel updates
      rollback       - Rollback notification
      rate_warning   - Rate limit warning
      user_count     - User count change
  """
  use Phoenix.Channel

  alias PixelCanvas.Canvas.{StateSupervisor, RateLimiter, PixelCRDT}

  @max_batch_size 200

  @impl true
  def join("canvas:" <> canvas_id, _payload, socket) do
    user_id = socket.assigns.user_id

    case StateSupervisor.ensure_canvas(canvas_id) do
      {:ok, pid} ->
        :ok = GenServer.call(pid, {:user_joined, user_id})

        {:ok, state_pid} = StateSupervisor.get_canvas_pid(canvas_id)
        snapshot = GenServer.call(state_pid, :get_snapshot)
        stats = GenServer.call(state_pid, :get_stats)

        socket = socket
        |> assign(:canvas_id, canvas_id)
        |> assign(:state_pid, state_pid)
        |> assign(:last_vc, snapshot.vector_clock)

        # 监听操作广播
        Phoenix.PubSub.subscribe(PixelCanvas.PubSub, "canvas_ops:#{canvas_id}")

        # 广播用户数变化
        broadcast_user_count(state_pid, canvas_id)

        response = %{
          user_id: user_id,
          snapshot: Base.encode64(snapshot.compressed),
          vector_clock: snapshot.vector_clock,
          dimensions: Tuple.to_list(snapshot.dimensions),
          stats: %{
            user_count: stats.user_count,
            total_ops: stats.total_ops
          }
        }

        {:ok, response, socket}

      {:error, reason} ->
        {:error, %{reason: inspect(reason)}}
    end
  end

  @impl true
  def handle_in("draw_pixel", %{"x" => x, "y" => y, "color" => color} = payload, socket) do
    user_id = socket.assigns.user_id
    state_pid = socket.assigns.state_pid
    canvas_id = socket.assigns.canvas_id

    case RateLimiter.check_rate(user_id) do
      :allow ->
        op = build_op(x, y, color, user_id, payload["vc"])
        result = GenServer.call(state_pid, {:apply_operation, op})

        case result do
          {:ok, new_vc} ->
            broadcast_op(canvas_id, op)
            {:reply, {:ok, %{vector_clock: new_vc, applied: true}}, socket}

          {:stale, server_vc} ->
            {:reply, {:error, %{code: "stale", server_vc: server_vc}}, socket}
        end

      {:deny, reason} ->
        push(socket, "rate_warning", %{reason: Atom.to_string(reason)})

        if reason == :flood_detected do
          # flood检测 - 触发用户级回滚
          GenServer.cast(state_pid, {:rollback_user_async, user_id})
        end

        {:reply, {:error, %{code: "rate_limited", reason: Atom.to_string(reason)}}, socket}
    end
  end

  @impl true
  def handle_in("draw_batch", %{"ops" => ops}, socket) when is_list(ops) do
    user_id = socket.assigns.user_id
    state_pid = socket.assigns.state_pid
    canvas_id = socket.assigns.canvas_id

    if length(ops) > @max_batch_size do
      {:reply, {:error, %{code: "batch_too_large", max: @max_batch_size}}, socket}
    else
      # 对每个操作检查限流
      {allowed_ops, rejected_count} = Enum.reduce(ops, {[], 0}, fn op_data, {acc, rejected} ->
        case RateLimiter.check_rate(user_id) do
          :allow ->
            op = build_op(
              Map.get(op_data, "x", 0),
              Map.get(op_data, "y", 0),
              Map.get(op_data, "color", "#000000"),
              user_id,
              Map.get(op_data, "vector_clock")
            )
            {[op | acc], rejected}
          {:deny, _reason} ->
            {acc, rejected + 1}
        end
      end)

      allowed_ops = Enum.reverse(allowed_ops)

      if length(allowed_ops) == 0 and rejected_count > 0 do
        push(socket, "rate_warning", %{reason: "rate_limited"})
        {:reply, {:error, %{code: "rate_limited", rejected: rejected_count}}, socket}
      else
        {_new_state, applied_ops} = GenServer.call(
          state_pid, {:apply_batch_ops, allowed_ops, user_id}
        )

        if length(applied_ops) > 0 do
          broadcast_batch(canvas_id, applied_ops)
        end

        stats = GenServer.call(state_pid, :get_stats)

        reply = %{
          applied: length(applied_ops),
          rejected: rejected_count,
          total: length(ops),
          vector_clock: stats.vector_clock
        }

        if rejected_count > 0 do
          push(socket, "rate_warning", %{reason: "partial_rate_limited", rejected: rejected_count})
        end

        {:reply, {:ok, reply}, socket}
      end
    end
  end

  @impl true
  def handle_in("ping", %{"vc" => client_vc}, socket) do
    state_pid = socket.assigns.state_pid
    crdt = GenServer.call(state_pid, :get_state)
    server_vc = crdt.vector_clock

    delta = vc_delta(server_vc, client_vc)
    {:reply, {:ok, %{server_vc: server_vc, delta: delta}}, socket}
  end

  @impl true
  def handle_in(event, _payload, socket) do
    {:reply, {:error, %{code: "unknown_event", event: event}}, socket}
  end

  @impl true
  def handle_info({:pixel_op, op}, socket) do
    if op.user_id != socket.assigns.user_id do
      push(socket, "pixel_op", %{
        ops: [%{
          x: op.x,
          y: op.y,
          color: op.color,
          user_id: op.user_id,
          ts: op.timestamp,
          vector_clock: op.vector_clock,
          op_id: op.op_id
        }]
      })
    end
    {:noreply, socket}
  end

  @impl true
  def handle_info({:pixel_batch, ops}, socket) do
    filtered = Enum.filter(ops, &(&1.user_id != socket.assigns.user_id))
    if length(filtered) > 0 do
      push(socket, "pixel_op", %{
        ops: Enum.map(filtered, fn op ->
          %{
            x: op.x,
            y: op.y,
            color: op.color,
            user_id: op.user_id,
            ts: op.timestamp,
            vector_clock: op.vector_clock,
            op_id: op.op_id
          }
        end)
      })
    end
    {:noreply, socket}
  end

  @impl true
  def handle_info({:rollback, count, user_id}, socket) do
    push(socket, "rollback", %{
      count: count,
      user_id: user_id,
      reason: "flood_detection"
    })
    {:noreply, socket}
  end

  @impl true
  def handle_info({:user_count_change, count}, socket) do
    push(socket, "user_count", %{count: count})
    {:noreply, socket}
  end

  @impl true
  def handle_info(_msg, socket) do
    {:noreply, socket}
  end

  @impl true
  def terminate(_reason, socket) do
    if socket.assigns[:state_pid] && socket.assigns[:user_id] do
      GenServer.cast(socket.assigns.state_pid, {:user_left, socket.assigns.user_id})
      if socket.assigns[:canvas_id] do
        broadcast_user_count(socket.assigns.state_pid, socket.assigns.canvas_id)
      end
    end
    :ok
  end

  # ===== 内部函数 =====

  defp build_op(x, y, color, user_id, payload) do
    ts = case is_map(payload) and Map.get(payload, "timestamp") do
      nil -> System.system_time(:millisecond)
      t when is_integer(t) -> t
      _ -> System.system_time(:millisecond)
    end

    op_id = case is_map(payload) and Map.get(payload, "op_id") do
      nil -> :crypto.strong_rand_bytes(8) |> Base.encode16(case: :lower)
      id when is_binary(id) and byte_size(id) > 0 -> id
      _ -> :crypto.strong_rand_bytes(8) |> Base.encode16(case: :lower)
    end

    client_vc = case is_map(payload) and Map.get(payload, "vector_clock") do
      vc when is_map(vc) ->
        Map.new(vc, fn {k, v} -> {to_string(k), if is_integer(v), do: v, else: 0} end)
      _ ->
        %{}
    end

    # 确保用户自己的vc至少是1
    user_vc = Map.put_new(client_vc, user_id, 1)

    %{
      type: :set_pixel,
      x: x,
      y: y,
      color: color,
      user_id: user_id,
      timestamp: ts,
      vector_clock: user_vc,
      op_id: op_id
    }
  end

  defp broadcast_op(canvas_id, op) do
    Phoenix.PubSub.broadcast(
      PixelCanvas.PubSub,
      "canvas_ops:#{canvas_id}",
      {:pixel_op, op}
    )
  end

  defp broadcast_batch(canvas_id, ops) do
    Phoenix.PubSub.broadcast(
      PixelCanvas.PubSub,
      "canvas_ops:#{canvas_id}",
      {:pixel_batch, ops}
    )
  end

  defp broadcast_user_count(state_pid, canvas_id) do
    stats = GenServer.call(state_pid, :get_stats)
    Phoenix.PubSub.broadcast(
      PixelCanvas.PubSub,
      "canvas_ops:#{canvas_id}",
      {:user_count_change, stats.user_count}
    )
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
