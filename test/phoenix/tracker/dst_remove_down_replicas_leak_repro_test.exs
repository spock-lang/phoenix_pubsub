defmodule Phoenix.Tracker.DstRemoveDownReplicasLeakReproTest do
  use ExUnit.Case, async: true
  alias Phoenix.Tracker.State

  test "remove_down_replicas deletes permanently downed replicas from state.replicas" do
    s = State.new({:n1, 1}, :dst_leak_n1)

    s =
      Enum.reduce(1..5, s, fn vsn, acc ->
        ref = {:n2, vsn}
        {acc, _, _} = State.replica_up(acc, ref)
        {acc, _, _} = State.replica_down(acc, ref)
        State.remove_down_replicas(acc, ref)
      end)

    assert Map.keys(s.replicas) == [{:n1, 1}]
  end
end
