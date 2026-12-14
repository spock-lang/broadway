defmodule Broadway.Topology.DstSubscriberResubscribeShutdownReproTest do
  use ExUnit.Case, async: true

  alias Broadway.Topology.Subscriber

  defmodule DummyCallback do
    def init(opts), do: {:producer_consumer, %{}, opts}
    def handle_events(events, _from, state), do: {:noreply, events, state}
    def handle_info(:cancel_consumers, state), do: {:noreply, [], state}
    def handle_info(_, state), do: {:noreply, [], state}
  end

  test "pending :resubscribe timer after :will_terminate must not resubscribe to producer" do
    prod_name = :"dst_repro_prod_#{System.unique_integer([:positive])}"
    prod_pid = spawn_link(fn -> receive do :stop -> :ok end end)
    Process.register(prod_pid, prod_name)

    on_exit(fn ->
      send(prod_pid, :stop)
    end)

    options = [terminator: :dst_term, resubscribe: 50, partition: 0]
    {:producer_consumer, sub_state, _opts} = Subscriber.init({DummyCallback, [], options, []})

    # Producer cancels -> Subscriber schedules {:resubscribe, prod_name}
    ref = make_ref()
    {:automatic, sub_state} =
      Subscriber.handle_subscribe(:producer, [name: prod_name], {prod_pid, ref}, sub_state)

    {:noreply, [], sub_state} =
      Subscriber.handle_cancel({:down, :killed}, {prod_pid, ref}, sub_state)

    # Graceful shutdown begins: Terminator sends :will_terminate -> sets resubscribe: :never
    {:noreply, [], sub_state} = Subscriber.handle_info(:will_terminate, sub_state)
    assert sub_state.resubscribe == :never

    # Flush any messages queued prior to the delayed :resubscribe firing
    flush_mailbox()

    # Now the previously scheduled {:resubscribe, prod_name} timer fires
    {:noreply, [], _sub_state} = Subscriber.handle_info({:resubscribe, prod_name}, sub_state)

    # Must NOT enqueue a GenStage async_subscribe cast to the producer after :will_terminate!
    refute_received {:"$gen_cast", {:"$subscribe", _, ^prod_pid, _}}
  end

  defp flush_mailbox do
    receive do
      _ -> flush_mailbox()
    after
      0 -> :ok
    end
  end
end
