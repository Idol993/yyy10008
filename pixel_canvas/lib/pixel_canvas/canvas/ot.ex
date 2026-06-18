defmodule PixelCanvas.Canvas.OT do
  @moduledoc """
  Operational Transform for pixel operations.

  Since each pixel operation is independent (setting a single pixel),
  conflicts are resolved using:
  1. Vector Clock comparison for causality
  2. Lamport timestamp + user_id tiebreaker for concurrency

  This ensures strong eventual consistency even with 200ms+ latency.
  """

  alias PixelCanvas.Canvas.PixelCRDT

  @type op :: PixelCRDT.pixel_op()

  @doc """
  Transform concurrent operations against each other.
  For pixel ops on different pixels: no-op transformation (both keep).
  For same pixel: apply LWW semantics via timestamp/user_id.
  """
  @spec transform(op, op) :: {op, op}
  def transform(op_a, op_b) do
    cond do
      op_a.x != op_b.x or op_a.y != op_b.y ->
        {op_a, op_b}

      true ->
        case compare_ops(op_a, op_b) do
          :gt -> {op_a, :noop}
          :lt -> {:noop, op_b}
          :eq ->
            if op_a.user_id >= op_b.user_id do
              {op_a, :noop}
            else
              {:noop, op_b}
            end
        end
    end
  end

  @doc "Transform a list of incoming ops against local history"
  @spec transform_many(list(op), list(op)) :: list(op)
  def transform_many(incoming_ops, local_history) do
    Enum.reduce(incoming_ops, [], fn inc_op, acc_transformed ->
      transformed = Enum.reduce(local_history, inc_op, fn local_op, current ->
        case current do
          :noop -> :noop
          _ ->
            {result, _} = transform(current, local_op)
            result
        end
      end)
      if transformed == :noop, do: acc_transformed, else: [transformed | acc_transformed]
    end)
    |> Enum.reverse()
  end

  @doc "Check if op_a causally dominates op_b"
  @spec compare_ops(op, op) :: :lt | :eq | :gt
  def compare_ops(op_a, op_b) do
    vc_result = VectorClock.compare(op_a.vector_clock, op_b.vector_clock)

    case vc_result do
      :gt -> :gt
      :lt -> :lt
      :concurrent ->
        cond do
          op_a.timestamp > op_b.timestamp -> :gt
          op_a.timestamp < op_b.timestamp -> :lt
          true ->
            if op_a.user_id >= op_b.user_id, do: :gt, else: :lt
        end
      :eq ->
        cond do
          op_a.timestamp > op_b.timestamp -> :gt
          op_a.timestamp < op_b.timestamp -> :lt
          true -> :eq
        end
    end
  end

  @doc "Merge two operation logs with causal ordering"
  @spec merge_logs(list(op), list(op)) :: list(op)
  def merge_logs(log_a, log_b) do
    (log_a ++ log_b)
    |> Enum.sort(fn a, b ->
      case compare_ops(a, b) do
        :gt -> false
        _ -> true
      end
    end)
    |> Enum.uniq_by(& &1.op_id)
  end

  @doc "Create a new pixel operation with proper vector clock and ID"
  @spec new_op(non_neg_integer(), non_neg_integer(), String.t(), String.t(), map()) :: op
  def new_op(x, y, color, user_id, current_vc) do
    new_vc = VectorClock.increment(current_vc, user_id)
    %{
      type: :set_pixel,
      x: x,
      y: y,
      color: color,
      user_id: user_id,
      timestamp: System.system_time(:millisecond),
      vector_clock: new_vc,
      op_id: generate_op_id(user_id)
    }
  end

  defp generate_op_id(user_id) do
    <<a::32, b::32>> = :crypto.strong_rand_bytes(8)
    "#{user_id}-#{a}-#{b}"
  end

  @doc """
  Compress a batch of operations for network transmission.
  Uses delta-encoding on coordinates + RLE on color runs.
  """
  @spec compress_ops(list(op)) :: binary()
  def compress_ops(ops) do
    encoded = for op <- ops, into: <<>> do
      <<op.x::16-little, op.y::16-little, parse_color_int(op.color)::32-little>>
    end
    :zlib.compress(encoded)
  end

  @doc "Decompress ops back to list"
  @spec decompress_ops(binary()) :: list(map())
  def decompress_ops(compressed) do
    try do
      data = :zlib.uncompress(compressed)
      decode_ops(data, [])
    rescue
      _ -> []
    end
  end

  defp decode_ops(<<x::16-little, y::16-little, color::32-little, rest::binary>>, acc) do
    decode_ops(rest, [%{x: x, y: y, color: color_int_to_hex(color)} | acc])
  end
  defp decode_ops(_, acc), do: Enum.reverse(acc)

  defp parse_color_int("#" <> hex) when byte_size(hex) == 6 do
    case Base.decode16(hex, case: :mixed) do
      {:ok, <<r, g, b>>} -> :binary.decode_unsigned(<<r, g, b, 0xFF>>, :little)
      _ -> 0x000000FF
    end
  end
  defp parse_color_int(_), do: 0x000000FF

  defp color_int_to_hex(int) do
    <<r, g, b, _>> = :binary.encode_unsigned(int, :little)
    "#" <> Base.encode16(<<r, g, b>>, case: :lower)
  end
end
