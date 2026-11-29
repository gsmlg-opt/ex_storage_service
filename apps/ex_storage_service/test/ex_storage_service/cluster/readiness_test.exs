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

  test "recovering and unavailable clusters are not ready" do
    assert {:error, {:not_ready, %{cluster: %{status: :recovery}}}} =
             Readiness.check(backend: RecoveringBackend)

    assert {:error, :timeout} = Readiness.check(backend: TimeoutBackend)
    refute Readiness.ready?(backend: TimeoutBackend)
  end
end
