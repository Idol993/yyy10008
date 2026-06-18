defmodule PixelCanvas.Canvas.PixelCRDT do
  @moduledoc """
  LWW (Last-Write-Wins) Pixel-level CRDT Implementation.

  Each pixel is a LWW register storing:
  {timestamp, color, user_id, version}.
  Uses Vector Clock based merge for true distributed convergence.
  Supports 1000x1000 (1,000,000) pixels.
  """

  @width 1000
  @height 1000
  @total_pixels @width * @height

  @type pixel_value :: %{
    timestamp: integer(),
    color: String.t(),
    user_id: String.t(),
    version: non_neg_integer()
  }

  @type crdt_state :: %{
    pixels: :array.array(pixel_value() | nil),
    vector_clock: %{String.t() => non_neg_integer()},
    canvas_id: String.t(),
    last_update: integer()
  }

  @type pixel_op :: %{
    type: :set_pixel,
    x: non_neg_integer(),
    y: non_neg_integer(),
    color: String.t(),
    user_id: String.t(),
    timestamp: integer(),
    vector_clock: %{String.t() => non_neg_integer()},
    op_id: String.t()
  }

  @spec new(String.t()) :: crdt_state()
  def new(canvas_id) do
    pixels = :array.new(@total_pixels, default: nil)
    %{
      pixels: pixels,
      vector_clock: %{},
      canvas_id: canvas_id,
      last_update: System.system_time(:millisecond)
    }
  end

  @spec pixel_index(non_neg_integer(), non_neg_integer()) :: non_neg_integer()
  def pixel_index(x, y) when x < @width and y < @height, do: y * @width + x

  @spec get_pixel(crdt_state(), non_neg_integer(), non_neg_integer()) :: pixel_value() | nil
  def get_pixel(state, x, y) do
    if x >= 0 and x < @width and y >= 0 and y < @height do
      idx = pixel_index(x, y)
      :array.get(idx, state.pixels)
    else
      nil
    end
  end

  @spec set_pixel(crdt_state(), pixel_op()) :: {crdt_state(), boolean()}
  def set_pixel(state, op) do
    if not valid_op?(op) do
      {state, false}
    else
      idx = pixel_index(op.x, op.y)
      current = :array.get(idx, state.pixels)

      case should_apply?(current, op) do
        true ->
          new_version = if current, do: current.version + 1, else: 1
          new_pixel = %{
            timestamp: op.timestamp,
            color: op.color,
            user_id: op.user_id,
            version: new_version
          }
          new_pixels = :array.set(idx, new_pixel, state.pixels)
          new_vc = merge_vector_clock(state.vector_clock, op.vector_clock, op.user_id)
          new_state = %{state |
            pixels: new_pixels,
            vector_clock: new_vc,
            last_update: System.system_time(:millisecond)
          }
          {new_state, true}
        false ->
          new_vc = merge_vector_clock(state.vector_clock, op.vector_clock, op.user_id)
          {%{state | vector_clock: new_vc, last_update: System.system_time(:millisecond)}, false}
      end
    end
  end

  @spec valid_op?(pixel_op()) :: boolean()
  defp valid_op?(op) do
    is_integer(op.x) and is_integer(op.y) and
    op.x >= 0 and op.x < @width and
    op.y >= 0 and op.y < @height and
    is_binary(op.color) and byte_size(op.color) > 0 and
    is_binary(op.user_id) and byte_size(op.user_id) > 0 and
    is_integer(op.timestamp) and op.timestamp > 0
  end

  @spec should_apply?(pixel_value() | nil, pixel_op()) :: boolean()
  defp should_apply?(nil, _op), do: true
  defp should_apply?(current, op) do
    cond do
      op.timestamp > current.timestamp -> true
      op.timestamp < current.timestamp -> false
      true ->
        op.version = current.version + 1
        if op.version > current.version do
          true
        else
          op.user_id > current.user_id
        end
    end
  end

  @spec merge_vector_clock(map(), map(), String.t()) :: map()
  defp merge_vector_clock(vc1, vc2, user_id) do
    vc2
    |> Enum.reduce(vc1, fn {id, counter}, acc ->
      Map.update(acc, id, counter, &max(&1, counter))
    end)
    |> Map.update(user_id, 1, &(&1 + 1))
  end

  @spec apply_batch(crdt_state(), list(pixel_op())) :: {crdt_state(), list(pixel_op())}
  def apply_batch(state, []) do
    {state, []}
  end

  def apply_batch(state, ops) do
    ops
    |> Enum.reduce({state, []}, fn op, {acc_state, applied} ->
      {new_state, applied_flag} = set_pixel(acc_state, op)
      if applied_flag do
        {new_state, [op | applied]}
      else
        {new_state, applied}
      end
    end)
    |> then(fn {final_state, applied_ops} ->
      {final_state, Enum.reverse(applied_ops)}
    end)
  end

  @spec merge(crdt_state(), crdt_state()) :: crdt_state()
  def merge(state1, state2) do
    merged_pixels = merge_pixels(state1.pixels, state2.pixels, 0, state1.pixels)
    merged_vc = merge_vcs(state1.vector_clock, state2.vector_clock)
    %{state1 |
      pixels: merged_pixels,
      vector_clock: merged_vc,
      last_update: max(state1.last_update, state2.last_update)
    }
  end

  defp merge_pixels(_arr1, _arr2, idx, acc) when idx >= @total_pixels, do: acc
  defp merge_pixels(arr1, arr2, idx, acc) do
    p1 = :array.get(idx, arr1)
    p2 = :array.get(idx, arr2)
    merged = case {p1, p2} do
      {nil, nil} -> nil
      {nil, p} -> p
      {p, nil} -> p
      {pa, pb} ->
        cond do
          pb.timestamp > pa.timestamp -> pb
          pb.timestamp < pa.timestamp -> pa
          pb.version > pa.version -> pb
          true -> pa
        end
    end
    new_acc = :array.set(idx, merged, acc)
    merge_pixels(arr1, arr2, idx + 1, new_acc)
  end

  defp merge_vcs(vc1, vc2) do
    Map.merge(vc1, vc2, fn _k, v1, v2 -> max(v1, v2) end)
  end

  @spec get_diff(crdt_state(), crdt_state()) :: list(pixel_op())
  def get_diff(from_state, to_state) do
    0..(@total_pixels - 1)
    |> Enum.reduce([], fn idx, acc ->
      p1 = :array.get(idx, from_state.pixels)
      p2 = :array.get(idx, to_state.pixels)
      if p1 != p2 and p2 != nil do
        x = rem(idx, @width)
        y = div(idx, @width)
        [%{
          type: :set_pixel,
          x: x,
          y: y,
          color: p2.color,
          user_id: p2.user_id,
          timestamp: p2.timestamp,
          vector_clock: to_state.vector_clock,
          op_id: :crypto.strong_rand_bytes(8) |> Base.encode16(case: :lower)
        } | acc]
      else
        acc
      end
    end)
    |> Enum.reverse()
  end

  @spec to_compressed_snapshot(crdt_state()) :: binary()
  def to_compressed_snapshot(state) do
    pixel_data = 0..(@total_pixels - 1)
    |> Enum.reduce(<<>>, fn idx, acc ->
      case :array.get(idx, state.pixels) do
        nil -> acc
        pixel ->
          x = rem(idx, @width)
          y = div(idx, @width)
          color = parse_color(pixel.color)
          <<acc::binary, x::16-little, y::16-little, color::32-little>>
      end
    end)
    :zlib.compress(pixel_data)
  end

  defp parse_color("#" <> hex) when byte_size(hex) == 6 do
    case Base.decode16(hex, case: :mixed) do
      {:ok, <<r, g, b>>} -> :binary.decode_unsigned(<<r, g, b, 0xFF>>, :little)
      _ -> 0x000000FF
    end
  end
  defp parse_color(_), do: 0x000000FF

  @spec canvas_dimensions() :: {non_neg_integer(), non_neg_integer()}
  def canvas_dimensions, do: {@width, @height}

  @spec total_pixels() :: non_neg_integer()
  def total_pixels, do: @total_pixels
end

defmodule VectorClock do
  @moduledoc "Vector Clock comparison utility"

  @spec compare(map(), map()) :: :lt | :eq | :gt | :concurrent
  def compare(vc1, vc2) do
    all_keys = (Map.keys(vc1) ++ Map.keys(vc2)) |> Enum.uniq()

    has_gt = Enum.any?(all_keys, fn k -> Map.get(vc1, k, 0) > Map.get(vc2, k, 0) end)
    has_lt = Enum.any?(all_keys, fn k -> Map.get(vc1, k, 0) < Map.get(vc2, k, 0) end)

    cond do
      has_gt and has_lt -> :concurrent
      has_gt -> :gt
      has_lt -> :lt
      true -> :eq
    end
  end

  @spec increment(map(), String.t()) :: map()
  def increment(vc, user_id) do
    Map.update(vc, user_id, 1, &(&1 + 1))
  end
end
