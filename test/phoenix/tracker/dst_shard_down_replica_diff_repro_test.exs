defmodule Phoenix.Tracker.DstShardDownReplicaDiffReproTest do
  use ExUnit.Case, async: true
  alias Phoenix.Tracker.{Shard, State, Replica}

  defmodule DiffRecorder do
    def init(opts), do: {:ok, opts}
    def handle_diff(diff, %{test_pid: pid} = state) do
      send(pid, {:diff, diff})
      {:ok, state}
    end
  end

  test "transfer_ack carrying presences for a currently :down replica does not emit spurious or duplicate joins" do
    pubsub = :dst_shard_diff_pubsub
    start_supervised!({Phoenix.PubSub, name: pubsub})
    {:ok, shard} =
      Shard.start_link(
        DiffRecorder,
        %{test_pid: self()},
        name: :dst_shard_diff_tracker,
        pubsub_server: pubsub,
        shard_number: 0,
        broadcast_period: 60_000,
        down_period: 120_000,
        permdown_period: 240_000
      )

    # Bring peer :n3 up, then mark :n3 temporarily :down on this shard
    n3_ref = {:n3, 300}
    send(shard, {:pub, :heartbeat, n3_ref, :empty, {n3_ref, %{n3_ref => 0}}})
    _ = :sys.get_state(shard)

    :sys.replace_state(shard, fn st ->
      rep = Map.fetch!(st.replicas, :n3)
      down_rep = %{rep | status: :down}
      {pres, [], _left} = State.replica_down(st.presences, n3_ref)
      %{st | replicas: Map.put(st.replicas, :n3, down_rep), presences: pres}
    end)

    # Construct a transfer_ack (as if relayed by a third node while :n3 is :down on shard)
    remote = State.new(n3_ref, :dst_shard_diff_remote_n3)
    p = spawn(fn -> Process.sleep(:infinity) end)
    on_exit(fn -> Process.exit(p, :kill) end)
    remote = State.join(remote, p, "lobby", "ghost_user", %{tag: 1})
    local_state = :sys.get_state(shard)
    extracted = State.extract(remote, Replica.ref(local_state.replica), local_state.presences.context)

    send(shard, {:pub, :transfer_ack, make_ref(), {:n2, 200}, extracted})
    _ = :sys.get_state(shard)

    # While :n3 is :down, list/2 hides ghost_user, so handle_diff must NOT have emitted a join!
    assert Shard.list(shard, "lobby") == []
    refute_receive {:diff, %{"lobby" => {[{"ghost_user", _}], []}}}, 50

    # When :n3 comes back :up, handle_diff MUST emit exactly ONE join for ghost_user
    send(shard, {:pub, :heartbeat, n3_ref, :empty, {n3_ref, %{n3_ref => 1}}})
    assert_receive {:diff, %{"lobby" => {[{"ghost_user", %{tag: 1}}], []}}}, 200
    refute_receive {:diff, _}, 50
  end
end
