defmodule WalEx.RedactedStatusTest do
  use ExUnit.Case, async: true

  alias WalEx.Changes.Transaction
  alias WalEx.Events
  alias WalEx.Events.EventModules
  alias WalEx.Replication.Publisher

  # OTP logs format_status/1's result in crash reports and sys:get_status/1.
  # The processes that handle transactions must not hand it row data.
  @secret "ROW_SENTINEL_5309"

  defp txn,
    do: %Transaction{
      changes: [%{record: %{secret: @secret}}],
      commit_timestamp: ~U[2025-01-01 00:00:00Z]
    }

  defp status(state) do
    %{
      state: state,
      message: {:process, txn(), :app},
      reason: {%RuntimeError{message: @secret}, [{Mod, :fun, [txn()], []}]},
      log: [{:in, {:process, txn(), :app}}]
    }
  end

  for {module, state} <- [
        {Publisher, quote(do: %Publisher.State{transaction: {42, txn()}})},
        {Events, quote(do: %{ack_after_processing: true})},
        {EventModules, quote(do: %{ack_after_processing: true})}
      ] do
    test "#{inspect(module)} keeps row data out of its crash reports" do
      formatted = unquote(module).format_status(status(unquote(state)))

      refute inspect(formatted) =~ @secret
      assert {RuntimeError, [{Mod, :fun, 1, []}]} == formatted.reason
    end
  end

  test "an exit reason, which can carry a call's arguments, is dropped" do
    formatted =
      Events.format_status(%{
        reason: {:noproc, {GenServer, :call, [:pid, {:process, txn(), :app}]}}
      })

    refute inspect(formatted) =~ @secret
  end

  test "the Publisher still shows which transaction was open" do
    formatted = Publisher.format_status(%{state: %Publisher.State{transaction: {42, txn()}}})

    assert %Publisher.State{transaction: {42, %{changes: 1}}} = formatted.state
  end
end
