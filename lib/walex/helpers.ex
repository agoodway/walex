defmodule WalEx.Helpers do
  @moduledoc """
  Internal formatting helpers used when building `WalEx.Event` structs.

  Produces the `type` string (e.g. `"user.insert"`) attached to each event
  and the `source` string (`"WalEx/<version>"`) included on every event for
  downstream attribution.
  """

  require Logger

  @doc """
  Returns the dotted `"<table>.<change>"` event type for a given change kind.

  ## Examples

      iex> WalEx.Helpers.set_type("user", :insert)
      "user.insert"

  """
  def set_type(table, :insert), do: to_string(table) <> ".insert"
  def set_type(table, :update), do: to_string(table) <> ".update"
  def set_type(table, :delete), do: to_string(table) <> ".delete"

  @doc """
  Returns the source identifier (`"WalEx/<version>"`) for outgoing events.
  """
  def set_source, do: get_source_name() <> "/" <> get_source_version()

  @doc "Returns the source name component (`\"WalEx\"`) used in event attribution."
  def get_source_name, do: "WalEx"

  @doc "Returns the running WalEx version as a string (from `Application.spec/2`)."
  def get_source_version, do: Application.spec(:walex)[:vsn] |> to_string()

  @doc false
  # Logs a failure caught with `catch kind, reason` (the only place that has the
  # stacktrace) and returns caught_failure/3. Neither the exception message,
  # the thrown or exit value, nor the stack frames' arguments are logged, since
  # any of them can hold row data: only the failure and where it happened.
  @spec log_caught_failure(String.t(), :error | :exit | :throw, term(), Exception.stacktrace()) ::
          %{kind: :error | :exit | :throw, exception: module() | nil}
  def log_caught_failure(message, kind, reason, stacktrace) do
    failure = caught_failure(kind, reason, stacktrace)

    Logger.error(
      "#{message} #{inspect(failure)}\n" <>
        Exception.format_stacktrace(Enum.map(stacktrace, &without_args/1))
    )

    failure
  end

  @doc false
  # The details of a caught failure that travel on (disconnect reasons,
  # telemetry): the kind and the exception module only.
  @spec caught_failure(:error | :exit | :throw, term(), Exception.stacktrace()) ::
          %{kind: :error | :exit | :throw, exception: module() | nil}
  def caught_failure(kind, reason, stacktrace),
    do: %{kind: kind, exception: exception_module(kind, reason, stacktrace)}

  @doc false
  # The format_status/1 of a process that handles transactions. OTP logs its
  # result in crash reports, so the last message, the queued and logged
  # messages, and the exit reason (a GenServer.call exit carries the call's
  # arguments) must not carry row data. An exception reason keeps its module
  # and where it happened; `summarize_state` reduces the state.
  @spec redact_status(map(), (term() -> term())) :: map()
  def redact_status(status, summarize_state \\ & &1) do
    status
    |> Map.replace_lazy(:state, summarize_state)
    |> Map.replace_lazy(:reason, &redact_reason/1)
    |> Map.replace(:message, :redacted)
    |> Map.replace(:queue, :redacted)
    |> Map.replace(:log, :redacted)
  end

  defp redact_reason({%{__exception__: true, __struct__: module}, stacktrace})
       when is_list(stacktrace),
       do: {module, Enum.map(stacktrace, &without_args/1)}

  defp redact_reason(reason) when is_atom(reason), do: reason
  defp redact_reason(_reason), do: :redacted

  # A FunctionClauseError's top frame carries the call's arguments.
  defp without_args({module, function, args, location}) when is_list(args),
    do: {module, function, length(args), location}

  defp without_args(frame), do: frame

  @doc false
  # The exception module of a caught `kind`/`reason` (e.g. `RuntimeError`), or
  # `nil` for a throw or an exit.
  @spec exception_module(:error | :exit | :throw, term(), Exception.stacktrace()) ::
          module() | nil
  def exception_module(:error, reason, stacktrace),
    do: Exception.normalize(:error, reason, stacktrace).__struct__

  def exception_module(_kind, _reason, _stacktrace), do: nil
end
