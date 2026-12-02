defmodule ExStorageService.Operations.MirrorStatusTest do
  use ExUnit.Case, async: true

  alias ExStorageService.{Context, InstanceConfig}
  alias ExStorageService.Operations.MirrorStatus

  @local :"ess-a@127.0.0.1"
  @peer :"ess-b@127.0.0.1"
  @cluster_name "test-mirror"
  @members [%{id: "node-a", endpoint: @local}, %{id: "node-b", endpoint: @peer}]
  @group {@cluster_name, [{"node-a", @local}, {"node-b", @peer}]}

  setup do
    {:ok, config} =
      InstanceConfig.new(
        mode: :mirror,
        node_id: "node-a",
        cluster_name: @cluster_name,
        cluster_topology: :static,
        cluster_members: @members,
        cluster_seeds: [@peer],
        erlang_node: @local,
        erlang_cookie: :fixture_cookie,
        internal_advertised_url: "http://ess-a.internal:9100",
        internal_secret: "fixture-internal-secret"
      )

    %{context: Context.new(config)}
  end

  test "reports both configured members and independently sampled indexes", %{context: context} do
    assert {:ok, snapshot} =
             MirrorStatus.snapshot(context,
               read_local: fn group ->
                 send(self(), {:read_local, group})
                 {:ok, local()}
               end,
               read_peer: fn endpoint, group ->
                 send(self(), {:read_peer, endpoint, group})
                 {:ok, peer()}
               end
             )

    assert_received {:read_local, @group}
    assert_received {:read_peer, @peer, @group}

    assert %{
             mode: :mirror,
             cluster_name: @cluster_name,
             members: @members,
             local: %{node: @local, state: :mirrored, index: 12, leader: @local, peer_armed: true},
             peer: %{reachability: :reachable, status: %{node: @peer, index: 12, armed: true}},
             index_gap: 0,
             observed_at: %DateTime{}
           } = snapshot

    assert Map.keys(snapshot.local) |> Enum.sort() ==
             [:armed, :index, :leader, :node, :peer, :peer_armed, :state]

    refute inspect(snapshot) =~ "fixture-"
  end

  test "keeps the engine recovery state and a real false armed flag", %{context: context} do
    assert {:ok, snapshot} =
             MirrorStatus.snapshot(context,
               read_local: fn _ -> {:ok, %{local() | state: :recovering, peer_armed: false}} end,
               read_peer: fn _, _ ->
                 {:ok, %{peer() | state: :recovering, index: 9, armed: false}}
               end
             )

    assert snapshot.local.state == :recovering
    assert snapshot.local.peer_armed == false
    assert snapshot.peer.status.armed == false
    assert snapshot.index_gap == 3
  end

  test "keeps a gap unknown without a validated peer sample", %{context: context} do
    for {reply, reachability} <- [
          {fn -> :erlang.error({:erpc, :noconnection}) end, :unreachable},
          {fn -> :erlang.error({:erpc, :timeout}) end, :unknown},
          {fn -> {:error, :unexpected_group} end, :unknown},
          {fn -> {:error, :status_unavailable} end, :reachable},
          {fn -> {:ok, %{peer() | node: @local}} end, :unknown},
          {fn -> {:ok, %{peer() | peer: @peer}} end, :unknown},
          {fn -> {:ok, %{peer() | leader: :other}} end, :unknown},
          {fn -> {:ok, %{peer() | index: -1}} end, :unknown}
        ] do
      assert {:ok, snapshot} =
               MirrorStatus.snapshot(context,
                 read_local: fn _ -> {:ok, %{local() | state: :degraded, peer_armed: false}} end,
                 read_peer: fn _, _ -> reply.() end
               )

      assert snapshot.local.state == :degraded
      assert snapshot.local.leader == @local
      assert snapshot.local.peer_armed == nil
      assert snapshot.peer == %{reachability: reachability, status: nil}
      assert snapshot.index_gap == nil
    end
  end

  test "omits a peer armed flag that conflicts with the other member's observation", %{
    context: context
  } do
    assert {:ok, snapshot} =
             MirrorStatus.snapshot(context,
               read_local: fn _ -> {:ok, local()} end,
               read_peer: fn _, _ -> {:ok, %{peer() | state: :recovering, armed: false}} end
             )

    assert snapshot.local.peer_armed == nil
    assert snapshot.peer.status.armed == false
  end

  test "a failed local read exposes no engine errors and does not initiate a peer read", %{
    context: context
  } do
    assert {:error, :unavailable} =
             MirrorStatus.snapshot(context,
               read_local: fn _ -> {:error, "fixture-storage-root"} end,
               read_peer: fn _, _ -> send(self(), :read_peer) end
             )

    refute_received :read_peer
  end

  test "non-mirror mode skips sampling", %{context: context} do
    assert {:error, :not_mirror} =
             MirrorStatus.snapshot(%{context | config: %{context.config | mode: :standalone}},
               read_local: fn _ -> send(self(), :read_local) end
             )

    refute_received :read_local
  end

  defp local do
    %{
      node: @local,
      peer: @peer,
      leader: @local,
      state: :mirrored,
      index: 12,
      armed: true,
      peer_armed: true,
      storage: "fixture-storage-root"
    }
  end

  defp peer, do: %{local() | node: @peer, peer: @local}
end
