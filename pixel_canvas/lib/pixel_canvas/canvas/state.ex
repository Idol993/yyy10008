defmodule PixelCanvas.Canvas.State do
  @moduledoc """
  GenServer managing a single canvas's CRDT state, operation history,
  and distributed sync across cluster nodes.
  """
  use GenServer

  alias PixelCanvas.Canvas.PixelCRDT

  @history_limit 100_000
  @snapshot_interval_ms 30_000

  defstruct [
    :canvas_id,
    :crdt_state,
    :operation_history,
    :snapshots,
    :user_stats,
    :user_count,
    :last_snapshot_ts
  ]

  def start_link(canvas_id) do
    GenServer.start_link(__MODULE__, canvas_id, name: via_tuple(canvas_id))
  end

  defp via_tuple(canvas_id) do
    {:via, Horde.Registry, {PixelCanvas.Registry, canvas_id}}
  end

  @impl true
  def init(canvas_id) do
    state = %__MODULE__{
      canvas_id: canvas_id,
      crdt_state: PixelCRDT.new(canvas_id),
      operation_history: :queue.new(),
      snapshots: [],
      user_stats: %{},
      user_count: 0,
      last_snapshot_ts: System.system_time(:millisecond)
    }
    {:ok, state, {:continue, :cluster_sync}}
  end

  @impl true
  def handle_continue(:cluster_sync, state) do
    Process.send_after(self(), :periodic_snapshot, @snapshot_interval_ms)
    {:noreply, state}
  end

  @impl true
  def handle_call(:get_state, _from, state) do
    {:reply, state.crdt_state, state}
  end

  @impl true
  def handle_call(:get_snapshot, _from, state) do
    snapshot = PixelCRDT.to_compressed_snapshot(state.crdt_state)
    {:reply, %{
      compressed: snapshot,
      vector_clock: state.crdt_state.vector_clock,
      canvas_id: state.canvas_id,
      dimensions: PixelCRDT.canvas_dimensions()
    }, state}
  end

  @impl true
  def handle_call(:get_history, _from, state) do
    ops = :queue.to_list(state.operation_history)
    {:reply, ops, state}
  end

  @impl true
  def handle_call({:apply_operation, op}, _from, state) do
    case PixelCanvas.Canvas.RateLimiter.check_rate(op.user_id) do
      :allow ->
        {new_crdt, applied} = PixelCRDT.set_pixel(state.crdt_state, op)
        if applied do
          new_history = push_history(state.operation_history, op)
          new_user_stats = Map.update(state.user_stats, op.user_id, 1, &(&1 + 1))
          new_state = %{state |
            crdt_state: new_crdt,
            operation_history: new_history,
            user_stats: new_user_stats
          }
          broadcast_operation(op)
          {:reply, {:ok, new_crdt.vector_clock}, new_state}
        else
          {:reply, {:stale, state.crdt_state.vector_clock}, state}
        end
      {:deny, reason} ->
        {:reply, {:rate_limited, reason}, state}
    end
  end

  @impl true
  def handle_call({:apply_batch, ops, user_id}, _from, state) do
    allowed_ops = Enum.filter(ops, fn op ->
      case PixelCanvas.Canvas.RateLimiter.check_rate(user_id) do
        :allow -> true
        _ -> false
      end
    end)

    {new_crdt, applied_ops} = PixelCRDT.apply_batch(state.crdt_state, allowed_ops)

    if length(applied_ops) > 0 do
      new_history = Enum.reduce(applied_ops, state.operation_history, &push_history(&2, &1))
      new_user_stats = Map.update(state.user_stats, user_id, length(applied_ops), &(&1 + length(applied_ops)))
      new_state = %{state |
        crdt_state: new_crdt,
        operation_history: new_history,
        user_stats: new_user_stats
      }
      broadcast_batch(applied_ops)
      {:reply, {:ok, length(applied_ops), new_crdt.vector_clock}, new_state}
    else
      {:reply, {:ok, 0, state.crdt_state.vector_clock}, state}
    end
  end

  @impl true
  def handle_call({:rollback, op_count}, _from, state) do
    history_list = :queue.to_list(state.operation_history)
    count = min(op_count, length(history_list))

    if count > 0 do
      ops_to_undo = Enum.take(history_list, -count) |> Enum.reverse()
      remaining_ops = Enum.drop(history_list, -count)

      fresh_crdt = PixelCRDT.new(state.canvas_id)
      {rebuilt_crdt, _} = PixelCRDT.apply_batch(fresh_crdt, remaining_ops)

      new_state = %{state |
        crdt_state: rebuilt_crdt,
        operation_history: :queue.from_list(remaining_ops)
      }

      broadcast_rollback(count)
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
      fresh_crdt = PixelCRDT.new(state.canvas_id)
      {rebuilt_crdt, _} = PixelCRDT.apply_batch(fresh_crdt, kept)

      new_state = %{state |
        crdt_state: rebuilt_crdt,
        operation_history: :queue.from_list(kept),
        user_stats: Map.delete(state.user_stats, user_id)
      }

      broadcast_rollback(removed_count)
      {:reply, {:ok, removed_count}, new_state}
    else
      {:reply, {:ok, 0}, state}
    end
  end

  @impl true
  def handle_call({:merge_remote, remote_crdt}, _from, state) do
    merged = PixelCRDT.merge(state.crdt_state, remote_crdt)
    {:reply, :ok, %{state | crdt_state: merged}}
  end

  @impl true
  def handle_call({:user_joined, _user_id}, _from, state) do
    {:reply, :ok, %{state | user_count: state.user_count + 1}}
  end

  @impl true
  def handle_call({:user_left, _user_id}, _from, state) do
    {:reply, :ok, %{state | user_count: max(0, state.user_count - 1)}}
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

  @impl true
  def handle_info(:periodic_snapshot, state) do
    now = System.system_time(:millisecond)
    new_snapshots = [
      {now, state.crdt_state} | Enum.take(state.snapshots, 9)
    ]
    Process.send_after(self(), :periodic_snapshot, @snapshot_interval_ms)
    {:noreply, %{state | snapshots: new_snapshots, last_snapshot_ts: now}}
  end

  @impl true
  def handle_info({:remote_op, op}, state) do
    {new_crdt, applied} = PixelCRDT.set_pixel(state.crdt_state, op)
    if applied do
      new_history = push_history(state.operation_history, op)
      {:noreply, %{state | crdt_state: new_crdt, operation_history: new_history}}
    else
      {:noreply, state}
    end
  end

  defp push_history(queue, op) do
    q = :queue.in(op, queue)
    if :queue.len(q) > @history_limit do
      :queue.drop(q)
    else
      q
    end
  end

  defp broadcast_operation(op) do
    Phoenix.PubSub.broadcast(
      PixelCanvas.PubSub,
      "canvas_ops",
      {:pixel_op, op}
    )
  end

  defp broadcast_batch(ops) do
    Phoenix.PubSub.broadcast(
      PixelCanvas.PubSub,
      "canvas_ops",
      {:pixel_batch, ops}
    )
  end

  defp broadcast_rollback(count) do
    Phoenix.PubSub.broadcast(
      PixelCanvas.PubSub,
      "canvas_ops",
      {:rollback, count}
    )
  end
end

defmodule PixelCanvas.Canvas.StateSupervisor do
  use DynamicSupervisor

  def start_link(_init_arg) do
    DynamicSupervisor.start_link(__MODULE__, :ok, name: __MODULE__)
  end

  @impl true
  def init(:ok) do
    DynamicSupervisor.init(strategy: :one_for_one)
  end

  def ensure_canvas(canvas_id) do
    case Horde.Registry.lookup(PixelCanvas.Registry, canvas_id) do
      [{pid, _}] -> {:ok, pid}
      [] ->
        DynamicSupervisor.start_child(
          __MODULE__,
          {PixelCanvas.Canvas.State, canvas_id}
        )
    end
  end

  def get_canvas_pid(canvas_id) do
    case Horde.Registry.lookup(PixelCanvas.Registry, canvas_id) do
      [{pid, _}] -> {:ok, pid}
      [] -> {:error, :not_found}
    end
  end
end
