defmodule PixelCanvas.Canvas.RateLimiter do
  @moduledoc """
  Token bucket rate limiter with flood detection and auto-rollback.

  Rules per user:
  - 50 pixels/sec sustained
  - 200 pixel burst
  - >100 pixels in 3s window = flood detected -> auto rollback + temp ban
  """
  use GenServer

  @max_per_second Application.compile_env(:pixel_canvas, :max_pixels_per_second, 50)
  @max_burst Application.compile_env(:pixel_canvas, :max_burst_pixels, 200)
  @flood_threshold Application.compile_env(:pixel_canvas, :flood_detection_threshold, 100)
  @flood_window_ms Application.compile_env(:pixel_canvas, :flood_detection_window_ms, 3000)
  @auto_rollback_enabled Application.compile_env(:pixel_canvas, :auto_rollback_enabled, true)
  @ban_duration_ms 60_000
  @cleanup_interval_ms 30_000

  defstruct buckets: %{}, banned: %{}

  def start_link(_), do: GenServer.start_link(__MODULE__, [], name: __MODULE__)

  @impl true
  def init(_) do
    Process.send_after(self(), :cleanup, @cleanup_interval_ms)
    {:ok, %__MODULE__{}}
  end

  @spec check_rate(String.t()) :: :allow | {:deny, atom()}
  def check_rate(user_id) do
    GenServer.call(__MODULE__, {:check, user_id})
  end

  @spec check_user_banned(String.t()) :: boolean()
  def check_user_banned(user_id) do
    GenServer.call(__MODULE__, {:banned?, user_id})
  end

  @spec get_stats() :: map()
  def get_stats() do
    GenServer.call(__MODULE__, :stats)
  end

  @spec force_rollback_user(String.t()) :: :ok
  def force_rollback_user(user_id) do
    default_id = Application.get_env(:pixel_canvas, :default_canvas_id, "main")
    case PixelCanvas.Canvas.StateSupervisor.get_canvas_pid(default_id) do
      {:ok, pid} ->
        GenServer.call(pid, {:rollback_user, user_id})
      _ -> :ok
    end
  end

  @impl true
  def handle_call({:check, user_id}, _from, state) do
    now = System.system_time(:millisecond)
    banned_until = Map.get(state.banned, user_id, 0)

    if banned_until > now do
      {:reply, {:deny, :banned}, state}
    else
      {bucket, new_buckets} = get_or_create_bucket(state.buckets, user_id, now)
      {new_bucket, allowed} = consume_token(bucket, now)

      cond do
        not allowed ->
          {:reply, {:deny, :rate_limited}, %{state | buckets: Map.put(new_buckets, user_id, new_bucket)}}

        is_flood?(new_bucket, now) ->
          new_state = if @auto_rollback_enabled do
            spawn(fn -> force_rollback_user(user_id) end)
            %__MODULE__{
              buckets: Map.delete(new_buckets, user_id),
              banned: Map.put(state.banned, user_id, now + @ban_duration_ms)
            }
          else
            %{state | buckets: Map.put(new_buckets, user_id, new_bucket)}
          end
          {:reply, {:deny, :flood_detected}, new_state}

        true ->
          {:reply, :allow, %{state | buckets: Map.put(new_buckets, user_id, new_bucket)}}
      end
    end
  end

  @impl true
  def handle_call({:banned?, user_id}, _from, state) do
    now = System.system_time(:millisecond)
    banned = Map.get(state.banned, user_id, 0) > now
    {:reply, banned, state}
  end

  @impl true
  def handle_call(:stats, _from, state) do
    stats = %{
      active_users: map_size(state.buckets),
      banned_users: Enum.count(state.banned, fn {_, t} -> t > System.system_time(:millisecond) end),
      config: %{
        max_per_second: @max_per_second,
        max_burst: @max_burst,
        flood_threshold: @flood_threshold,
        flood_window_ms: @flood_window_ms,
        ban_duration_ms: @ban_duration_ms
      }
    }
    {:reply, stats, state}
  end

  @impl true
  def handle_info(:cleanup, state) do
    now = System.system_time(:millisecond)
    cutoff = now - @flood_window_ms - 10_000

    new_buckets = state.buckets
    |> Enum.filter(fn {_, b} -> b.last_refill_ts > cutoff end)
    |> Map.new()

    new_banned = state.banned
    |> Enum.filter(fn {_, t} -> t > now end)
    |> Map.new()

    Process.send_after(self(), :cleanup, @cleanup_interval_ms)
    {:noreply, %__MODULE__{buckets: new_buckets, banned: new_banned}}
  end

  defp get_or_create_bucket(buckets, user_id, now) do
    case Map.get(buckets, user_id) do
      nil ->
        bucket = %{
          tokens: @max_burst,
          last_refill_ts: now,
          recent_ops: [],
          total_window: 0
        }
        {bucket, buckets}
      bucket ->
        {bucket, buckets}
    end
  end

  defp consume_token(bucket, now) do
    elapsed = now - bucket.last_refill_ts
    refill = div(elapsed * @max_per_second, 1000)
    new_tokens = min(@max_burst, bucket.tokens + refill)
    new_ts = if refill > 0, do: now, else: bucket.last_refill_ts

    recent = [{now, 1} | Enum.filter(bucket.recent_ops, fn {t, _} -> t > now - @flood_window_ms end)]
    window_total = Enum.reduce(recent, 0, fn {_, c}, acc -> acc + c end)

    if new_tokens > 0 do
      {%{bucket |
        tokens: new_tokens - 1,
        last_refill_ts: new_ts,
        recent_ops: recent,
        total_window: window_total
      }, true}
    else
      {%{bucket | last_refill_ts: new_ts, recent_ops: recent, total_window: window_total}, false}
    end
  end

  defp is_flood?(bucket, now) do
    bucket.total_window > @flood_threshold and
    length(bucket.recent_ops) > div(@flood_threshold, 2)
  end
end
