defmodule Broadway.Topology.DstProducerRateLimitResetReproTest do
  use ExUnit.Case, async: false

  alias Broadway.Topology.{ProducerStage, RateLimiter}

  defmodule FakeProducer do
    def init(arg), do: {:producer, arg}
    def handle_demand(_demand, state), do: {:noreply, [], state}
    def handle_info({:produce, msgs}, state), do: {:noreply, msgs, state}
  end

  test "rate limit reset during message buffering never leaves state :open with non-empty buffer or deadlocks drain" do
    rl_name = :"rl_repro_#{System.unique_integer([:positive])}"

    {:ok, rl_pid} =
      RateLimiter.start_link(
        name: rl_name,
        rate_limiting: [allowed_messages: 5_000, interval: 60_000],
        producers_names: []
      )

    on_exit(fn ->
      if Process.alive?(rl_pid), do: GenServer.stop(rl_pid, :normal, 1_000)
    end)

    rl_ref = RateLimiter.get_rate_limiter_ref(rl_name)

    args = [
      module: {FakeProducer, nil},
      transformer: nil,
      dispatcher: GenStage.DemandDispatcher,
      rate_limiter: rl_name,
      broadway: [name: :dst_repro]
    ]

    {:producer, ps_init, _opts} = ProducerStage.init({args, 0})
    consumer_from = {self(), make_ref()}
    {:automatic, ps_init} = ProducerStage.handle_subscribe(:consumer, [], consumer_from, ps_init)

    msgs =
      for i <- 1..1_500 do
        %Broadway.Message{data: i, acknowledger: {Broadway.NoopAcknowledger, nil, nil}}
      end

    # Continuously simulate RateLimiter :reset_limit resetting the shared :atomics counter
    # concurrently while ProducerStage runs rate_limit_and_buffer_messages/1.
    parent = self()

    resetter =
      spawn(fn ->
        send(parent, :ready)

        loop = fn f ->
          :atomics.put(rl_ref, 1, 5_000)
          f.(f)
        end

        loop.(loop)
      end)

    receive do
      :ready -> :ok
    end

    try do
      for _attempt <- 1..200 do
        :atomics.put(rl_ref, 1, 1_000)
        {:noreply, emitted, ps2} = ProducerStage.handle_info({:produce, msgs}, ps_init)

        buffered =
          ps2.rate_limiting.message_buffer
          |> :queue.to_list()
          |> List.flatten()

        assert length(emitted) + length(buffered) == 1_500
        assert Enum.map(emitted ++ buffered, & &1.data) == Enum.to_list(1..1_500)

        # Invariant documented in ProducerStage.handle_info({RateLimiter, :reset_rate_limiting}):
        # whenever state is :open, message_buffer MUST be empty; otherwise :reset_rate_limiting
        # is ignored, stranding buffered messages and deadlocking drain/cancel_consumers forever.
        refute ps2.rate_limiting.state == :open and buffered != [],
               "ProducerStage entered rate_limiting state :open with #{length(buffered)} messages stranded in message_buffer"
      end
    after
      Process.exit(resetter, :kill)
    end
  end
end
