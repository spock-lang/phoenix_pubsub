defmodule Phoenix.Tracker.DstShardTransferReqRefReproTest do
  use ExUnit.Case, async: true
  alias Phoenix.Tracker.{Shard, State}

  defmodule NoopTracker do
    def init(_opts), do: {:ok, %{}}
    def handle_diff(_diff, state), do: {:ok, state}
  end

  test "transfer_req excludes requester own presences from transfer_ack payload" do
    pubsub = :dst_treq_pubsub
    start_supervised!({Phoenix.PubSub, name: pubsub})
    {:ok, shard} =
      Shard.start_link(
        NoopTracker,
        [],
        name: :dst_treq_tracker,
        pubsub_server: pubsub,
        shard_number: 0,
        broadcast_period: 60_000,
        down_period: 120_000,
        permdown_period: 240_000
      )

    # Subscribe test process to shard topic so we capture direct_broadcast to node()
    shard_state = :sys.get_state(shard)
    Phoenix.PubSub.subscribe(pubsub, shard_state.namespaced_topic)

    # Simulate remote replica on node() with vsn 999 having tracked a presence
    remote_ref = {node(), 999}
    remote = State.new(remote_ref, :dst_treq_remote_state)
    p = spawn(fn -> Process.sleep(:infinity) end)
    on_exit(fn -> Process.exit(p, :kill) end)
    remote = State.join(remote, p, "lobby", "remote_own_user", %{})

    send(shard, {:pub, :heartbeat, remote_ref, remote.delta, State.clocks(remote)})
    _ = :sys.get_state(shard)

    # Track a presence owned by shard itself too
    {:ok, _} = Shard.track(shard, self(), "lobby", "local_user", %{})

    # Now send :transfer_req from remote_ref with clock 0 for shard so full state is extracted
    req_ref = make_ref()
    shard_ref = Phoenix.Tracker.Replica.ref(shard_state.replica)
    send(shard, {:pub, :transfer_req, req_ref, remote_ref, {remote_ref, %{remote_ref => 1, shard_ref => 0}}})

    assert_receive {:pub, :transfer_ack, ^req_ref, ^shard_ref, payload}, 500
    values = case payload do
      {%State{mode: :normal}, map} -> map
      %State{mode: :delta, values: map} -> map
    end

    # Payload must contain shard_ref entry, and MUST NOT echo remote_ref own entry back!
    refute Enum.any?(values, fn {{rep, _clk}, _} -> rep == remote_ref end),
           "transfer_ack echoed requester own entries back: #{inspect(values)}"
  end
end
