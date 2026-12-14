defmodule Phoenix.Tracker.DstDeltaExtractTombstoneReproTest do
  use ExUnit.Case, async: true
  alias Phoenix.Tracker.{State, DeltaGeneration}

  test "State.extract on a delta excludes remote_ref clouds so merge_deltas does not tombstone remote entries" do
    n1 = State.new({:n1, 1}, :dst_ext_n1)
    n2 = State.new({:n2, 1}, :dst_ext_n2)
    n3 = State.new({:n3, 1}, :dst_ext_n3)

    {n1, _, _} = State.replica_up(n1, {:n2, 1})
    {n1, _, _} = State.replica_up(n1, {:n3, 1})
    {n2, _, _} = State.replica_up(n2, {:n1, 1})
    {n2, _, _} = State.replica_up(n2, {:n3, 1})
    {n3, _, _} = State.replica_up(n3, {:n1, 1})
    {n3, _, _} = State.replica_up(n3, {:n2, 1})

    p1 = spawn(fn -> Process.sleep(:infinity) end)
    p2 = spawn(fn -> Process.sleep(:infinity) end)
    on_exit(fn -> Process.exit(p1, :kill); Process.exit(p2, :kill) end)

    # n1 and n2 each track a presence and push deltas into their delta generations
    n1 = State.join(n1, p1, "lobby", "u1", %{from: :n1})
    d1 = n1.delta
    n1 = n1 |> State.reset_delta() |> State.compact()
    n1_gens = DeltaGeneration.push(n1, [], d1, [10, 100])

    n2 = State.join(n2, p2, "lobby", "u2", %{from: :n2})
    d2 = n2.delta
    n2 = n2 |> State.reset_delta() |> State.compact()
    n2_gens = DeltaGeneration.push(n2, [], d2, [10, 100])

    # n1 receives n2 delta and stores merged delta generation
    {n1, _, _} = State.merge(n1, d2)
    n1_gens = DeltaGeneration.push(n1, n1_gens, d2, [10, 100])

    # n2 requests transfer from n1 using its real replica_ref {:n2, 1}
    extracted = DeltaGeneration.extract(n1, n1_gens, {:n2, 1}, n2.context)
    assert extracted.mode == :delta
    refute Map.has_key?(extracted.clouds, {:n2, 1})

    # n2 merges the transfer_ack delta and pushes it into n2_gens (just like Shard)
    {n2, _, _} = State.merge(n2, extracted)
    n2_gens = DeltaGeneration.push(n2, n2_gens, extracted, [10, 100])

    # Now n3 requests transfer from n2: n3 MUST receive BOTH u1 and u2, NOT fake tombstones for u2!
    for_n3 = DeltaGeneration.extract(n2, n2_gens, {:n3, 1}, n3.context)
    {n3, _, _} = State.merge(n3, for_n3)

    keys_on_n3 = n3 |> State.online_list() |> Enum.map(fn {{_, _, k}, _, _} -> k end) |> Enum.sort()
    assert keys_on_n3 == ["u1", "u2"]
  end
end
