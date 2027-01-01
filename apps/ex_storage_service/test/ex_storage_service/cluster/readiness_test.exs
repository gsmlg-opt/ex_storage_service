defmodule ExStorageService.Cluster.ReadinessTest do
  use ExUnit.Case, async: true

  alias ExStorageService.Cluster.Readiness

  defmodule ReadyBackend do
    def status(_opts),
      do: {:ok, %{cluster: %{status: :normal, primary_id: "node-a"}, storage: %{}}}
  end

  defmodule RecoveringBackend do
    def status(_opts),
      do: {:ok, %{cluster: %{status: :recovery, primary_id: nil}, storage: %{}}}
  end

  defmodule TimeoutBackend do
    def status(_opts), do: {:error, :timeout}
  end

  defmodule UnarmedBackend do
    def status(opts) do
      send(self(), {:status, opts})

      {:ok,
       %{
         state: :recovering,
         leader: node(),
         armed: false,
         peer_armed: false,
         index: 99,
         internal_secret: "hidden"
       }}
    end
  end

  test "a failed mirror probe distinguishes the fence from recovery without a second read" do
    assert {:error, {:mirror_not_ready, details} = reason} =
             Readiness.probe(backend: UnarmedBackend)

    assert details == %{state: :recovering, armed: false, peer_armed: false}
    assert Readiness.rejection_reason(reason) == :mirror_unarmed
    assert_received {:status, [timeout: 1_000]}
    refute_received {:status, _}

    assert {:error, :mirror_not_ready} = Readiness.check(backend: UnarmedBackend, timeout: 250)
    assert_received {:status, [timeout: 250]}

    assert Readiness.rejection_reason({:mirror_not_ready, %{state: :recovering, armed: true}}) ==
             :mirror_recovering

    assert Readiness.rejection_reason(:mirror_not_ready) == :mirror_not_ready
    assert Readiness.rejection_reason(:timeout) == :metadata_timeout
    assert Readiness.rejection_reason({:timeout, :hidden}) == :metadata_timeout
    assert Readiness.rejection_reason({:other, :hidden}) == :metadata_unavailable
  end

  test "requires a quorum-backed normal status with a primary" do
    assert {:ok, %{cluster: %{primary_id: "node-a"}}} =
             Readiness.check(backend: ReadyBackend)

    assert Readiness.ready?(backend: ReadyBackend)
  end

  test "only a synchronized pair or the current surviving owner can accept mirror writes" do
    local = node()
    other = :"mirror_peer@127.0.0.1"
    assert {:ok, 2} = Readiness.mirror_write_quorum(%{state: :mirrored, leader: other})

    assert {:ok, 1} =
             Readiness.mirror_write_quorum(%{state: :degraded, armed: true, leader: local})

    assert {:ok, 1} =
             Readiness.mirror_write_quorum(%{state: :recovering, armed: true, leader: local})

    assert {:error, :mirror_not_ready} =
             Readiness.mirror_write_quorum(%{state: :recovering, armed: false, leader: local})

    assert {:error, :mirror_not_ready} =
             Readiness.mirror_write_quorum(%{state: :degraded, armed: true, leader: other})

    assert {:error, :mirror_not_ready} =
             Readiness.mirror_write_quorum(%{state: :recovering, leader: nil})
  end

  test "a mirrored label cannot override an explicit fence on either member" do
    paired = %{state: :mirrored, leader: node(), armed: true, peer_armed: true}
    assert {:ok, 2} = Readiness.mirror_write_quorum(paired)

    for field <- [:armed, :peer_armed] do
      assert {:error, :mirror_not_ready} =
               Readiness.mirror_write_quorum(Map.put(paired, field, false))
    end
  end

  test "recovering and unavailable clusters are not ready" do
    assert {:error, {:not_ready, %{cluster: %{status: :recovery}}}} =
             Readiness.check(backend: RecoveringBackend)

    assert {:error, :timeout} = Readiness.check(backend: TimeoutBackend)
    refute Readiness.ready?(backend: TimeoutBackend)
  end
end
