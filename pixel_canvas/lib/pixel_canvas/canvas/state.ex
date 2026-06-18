defmodule PixelCanvas.Canvas.State do
  @moduledoc """
  GenServer managing a single canvas's CRDT state + operation history.

  Used by canvas channels for realtime collaboration.
  Supports up to 1M pixels (1000x1000) and 100+ concurrent users.
  """
  use GenServer

  alias PixelCanvas.Canvas.PixelCRDT

  @history_limit 100_000
  @snapshot_interval_ms 30_000

  defstruct [
    :canvas_id,
    :crdt_state,
    :operation_history,
    :user_count,
    :user_stats,
    :last_snapshot_ts
  ]

  @doc "Start a canvas state server"
  def start_link(canvas_id) do
    GenServer.start_link(__MODULE__, canvas_id, name: via_tuple(canvas_id))
  end

  defp via_tuple(canvas_id) do
    {:via, Registry, {PixelCanvas.CanvasRegistry, canvas_id}}
  end

  @impl true
  def init(canvas_id) do
    state = %__MODULE__{
      canvas_id: canvas_id,
      crdt_state: PixelCRDT.new(canvas_id),
      operation_history: :queue.new(),
      user_count: 0,
      user_stats: %{},
      last_snapshot_ts: System.system_time(:millisecond)
    }
    Process.send_after(self(), :periodic_snapshot, @snapshot_interval_ms)
    {:ok, state}
  end

  # ===== Public API (sync) =====

  @impl true
  def handle_call(:get_state, _from, state) do
    {:reply, state.crdt_state, state}
  end

  @impl true
  def handle_call(:get_snapshot, _from, state) do
    compressed = PixelCRDT.to_compressed_snapshot(state.crdt_state)
    {w, h} = PixelCRDT.canvas_dimensions()

    reply = %{
      compressed: compressed,
      vector_clock: state.crdt_state.vector_clock,
      canvas_id: state.canvas_id,
      dimensions: {w, h}
    }
    {:reply, reply, state}
  end

  @impl true
  def handle_call(:get_history, _from, state) do
    {:reply, :queue.to_list(state.operation_history), state}
  end

  @impl true
  def handle_call({:apply_operation, op}, _from, state) do
    {new_crdt, applied} = PixelCRDT.set_pixel(state.crdt_state, op)

    if applied do
      new_history = push_history(state.operation_history, op)
      new_user_stats = Map.update(state.user_stats, op.user_id, 1, &(&1 + 1))
      new_state = %{state |
        crdt_state: new_crdt,
        operation_history: new_history,
        user_stats: new_user_stats
      }
      {:reply, {:ok, new_crdt.vector_clock}, new_state}
    else
      {:reply, {:stale, state.crdt_state.vector_clock}, state}
    end
  end

  @impl true
  def handle_call({:apply_batch_ops, ops, _user_id}, _from, state) do
    {new_crdt, applied_ops} = PixelCRDT.apply_batch(state.crdt_state, ops)

    if length(applied_ops) > 0 do
      new_history = Enum.reduce(applied_ops, state.operation_history, &push_history(&2, &1))
      new_state = %{state |
        crdt_state: new_crdt,
        operation_history: new_history
      }
      {:reply, {new_state, applied_ops}, new_state}
    else
      {:reply, {state, []}, state}
    end
  end

  @impl true
  def handle_call({:rollback, count}, _from, state) do
    history_list = :queue.to_list(state.operation_history)
    count = min(count, length(history_list))

    if count > 0 do
      remaining = Enum.drop(history_list, -count)
      fresh = PixelCRDT.new(state.canvas_id)
      {rebuilt, _} = PixelCRDT.apply_batch(fresh, remaining)

      new_state = %{state |
        crdt_state: rebuilt,
        operation_history: :queue.from_list(remaining)
      }

      broadcast_rollback(state.canvas_id, count, nil)
      {:reply, {:ok, count}, new_state}
    else
      {:reply, {:ok, 0}, state}
    end
  end

  @impl true
  def handle_call({:rollback_user, user_id}, _from, state) do
    history_list = :queue.to_list(state.operation_history)
    {kept, removed} = Enum.split_with(history_list, &(&1.user_id != user_id))
    removed_count = length(removed)

    if removed_count > 0 do
      fresh = PixelCRDT.new(state.canvas_id)
      {rebuilt, _} = PixelCRDT.apply_batch(fresh, kept)

      new_stats = Map.delete(state.user_stats, user_id)

      new_state = %{state |
        crdt_state: rebuilt,
        operation_history: :queue.from_list(kept),
        user_stats: new_stats
      }

      broadcast_rollback(state.canvas_id, removed_count, user_id)
      {:reply, {:ok, removed_count}, new_state}
    else
      {:reply, {:ok, 0}, state}
    end
  end

  @impl true
  def handle_call({:user_joined, _user_id}, _from, state) do
    {:reply, :ok, %{state | user_count: state.user_count + 1}}
  end

  @impl true
  def handle_call({:user_left, _user_id}, _from, state) do
    new_count = max(0, state.user_count - 1)
    {:reply, :ok, %{state | user_count: new_count}}
  end

  @impl true
  def handle_call(:get_stats, _from, state) do
    stats = %{
      canvas_id: state.canvas_id,
      user_count: state.user_count,
      total_ops: :queue.len(state.operation_history),
      active_users: map_size(state.user_stats),
      last_update: state.crdt_state.last_update,
      vector_clock: state.crdt_state.vector_clock
    }
    {:reply, stats, state}
  end

  # ===== Async =====

  @impl true
  def handle_cast({:user_left, user_id}, state) do
    new_count = max(0, state.user_count - 1)
    {:noreply, %{state | user_count: new_count}}
  end

  @impl true
  def handle_cast({:rollback_user_async, user_id}, state) do
    history_list = :queue.to_list(state.operation_history)
    {kept, removed} = Enum.split_with(history_list, &(&1.user_id != user_id))
    removed_count = length(removed)

    if removed_count > 0 do
      fresh = PixelCRDT.new(state.canvas_id)
      {rebuilt, _} = PixelCRDT.apply_batch(fresh, kept)

      new_state = %{state |
        crdt_state: rebuilt,
        operation_history: :queue.from_list(kept),
        user_stats: Map.delete(state.user_stats, user_id)
      }

      broadcast_rollback(state.canvas_id, removed_count, user_id)
      {:noreply, new_state}
    else
      {:noreply, state}
    end
  end

  # ===== Info =====

  @impl true
  def handle_info(:periodic_snapshot, state) do
    Process.send_after(self(), :periodic_snapshot, @snapshot_interval_ms)
    {:noreply, %{state | last_snapshot_ts: System.system_time(:millisecond)}}
  end

  @impl true
  def handle_info(_msg, state) do
    {:noreply, state}
  end

  # ===== Internal =====

  defp push_history(queue, op) do
    q = :queue.in(op, queue)
    if :queue.len(q) > @history_limit do
      :queue.drop(q)
    else
      q
    end
  end

  defp broadcast_rollback(canvas_id, count, user_id) do
    Phoenix.PubSub.broadcast(
      PixelCanvas.PubSub,
      "canvas_ops:#{canvas_id}",
      {:rollback, count, user_id}
    )
  end
end

defmodule PixelCanvas.Canvas.StateSupervisor do
  @moduledoc "Dynamic supervisor for canvas state processes"
  use DynamicSupervisor

  def start_link(_init_arg) do
    DynamicSupervisor.start_link(__MODULE__, :ok, name: __MODULE__)
  end

  @impl true
  def init(:ok) do
    DynamicSupervisor.init(strategy: :one_for_one)
  end

  @doc "Ensure a canvas state server exists, returns its pid"
  def ensure_canvas(canvas_id) do
    case Registry.lookup(PixelCanvas.CanvasRegistry, canvas_id) do
      [{pid, _}] ->
        {:ok, pid}
      [] ->
        case DynamicSupervisor.start_child(
               __MODULE__,
               {PixelCanvas.Canvas.State, canvas_id}
             ) do
          {:ok, pid} -> {:ok, pid}
          {:error, {:already_started, pid}} -> {:ok, pid}
          error -> error
        end
    end
  end

  @doc "Get pid of a canvas, or error if not found"
  def get_canvas_pid(canvas_id) do
    case Registry.lookup(PixelCanvas.CanvasRegistry, canvas_id) do
      [{pid, _}] -> {:ok, pid}
      [] -> {:error, :not_found}
    end
  end
end
