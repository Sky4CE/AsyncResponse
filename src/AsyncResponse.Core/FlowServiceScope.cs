using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace AsyncResponse;

/// <summary>
/// A DI scope of the flow engine. What its disposal throws is logged and goes no further: the work in it has
/// ended by then, and its outcome stands. Otherwise the delivery of a finished run failed and came again, a
/// start whose job was published cost its caller the id, and work that did fail lost its own exception to
/// this one.
/// </summary>
internal readonly struct FlowServiceScope(IServiceScopeFactory scopes, string flowId, ILogger logger) : IAsyncDisposable
{
    private readonly AsyncServiceScope _scope = scopes.CreateAsyncScope();

    public IServiceProvider ServiceProvider => _scope.ServiceProvider;

    public async ValueTask DisposeAsync()
    {
        try
        {
            await _scope.DisposeAsync().ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            SafeLog.Try((Logger: logger, Error: ex, FlowId: flowId), static s => s.Logger.LogError(
                s.Error,
                "Disposing a DI scope of durable flow {FlowId} failed. The work in it has ended and its outcome stands: it is not repeated. What a service saves only when it is disposed is lost here; save it in the step instead.",
                DiagnosticText.EscapedExcerpt(s.FlowId, DurableFlowOptions.MaxFlowIdLength)));
        }
    }
}
