using System.Diagnostics.CodeAnalysis;

namespace AsyncResponse;

/// <summary>
/// The step context handed to <see cref="IDurableFlow{TInput}.ExecuteAsync"/>. Every method
/// checkpoints into the flow's persisted state, which is what makes the flow safe to re-run from
/// the top after a crash, redeploy, or redelivery:
/// <list type="bullet">
/// <item><see cref="StepAsync(string, Func{Task}, CancellationToken)"/> — a local unit of work,
/// executed once; on re-runs a completed step is skipped (and its memoized result returned).</item>
/// <item><see cref="AwaitStepAsync{TResponse}(string, Func{string, Task}, TimeSpan?, CancellationToken)"/>
/// — trigger a remote operation and await its response. The library owns the correlation-id
/// breadcrumb: a re-run while the operation is still in flight <em>re-attaches</em> to the same
/// wait instead of re-triggering, and lost-subscriber recovery callbacks are registered
/// automatically (resume = re-run the flow; failure = fail the run).</item>
/// <item><see cref="AwaitChildFlowAsync{TFlow, TInput}(string, TInput, string?, bool, CancellationToken)"/>
/// — start a child durable flow and suspend this run until the child reaches a terminal state,
/// without occupying a worker while the child runs.</item>
/// </list>
/// Step names are persisted — keep them stable and unique within the flow. A name with half a
/// surrogate pair in it (an emoji cut in the middle) cannot be stored and is refused with an
/// <see cref="ArgumentException"/>. Inserting, reordering, or removing steps is an ordinary code edit;
/// in-flight runs pick the changes up on resume.
/// <para>
/// Await every call before the flow returns. A local step that is still running then is waited for, and its
/// failure is the attempt's. An awaited step or a timer is given up with a warning, and an answer that comes
/// later is ignored. A call that is made or still running once the run has ended throws
/// <see cref="DurableFlowLeaseLostException"/>.
/// </para>
/// <para>
/// A cancellation token stops <em>this execution</em>, which counts as a failed attempt. Where the token is the
/// host's own (<c>ApplicationStopping</c>) or cancelled along with it, the delivery is handed back instead
/// (<see cref="DurableFlowInterruptedException"/>), and the run goes on in the next process.
/// </para>
/// </summary>
public interface IDurableFlowContext
{
    /// <summary>
    /// The flow run id. Together with the step's name it is the idempotency key for a side effect of that step
    /// (<c>$"{flow.FlowId}/charge"</c>): the same each time the step is repeated. Alone it is the same for every
    /// step of the run.
    /// </summary>
    string FlowId { get; }

    /// <summary>
    /// Runs a local step exactly once per flow run: skipped when its checkpoint says it already
    /// completed. The body must be idempotent for the crash window between completing and the
    /// checkpoint being persisted (at-least-once).
    /// </summary>
    Task StepAsync(string name, Func<Task> step, CancellationToken cancellationToken = default);

    /// <summary>
    /// Runs a local step exactly once per flow run and memoizes its JSON-serialized result in the
    /// flow state: re-runs return the stored value without re-executing, so values that must stay
    /// stable across resumes (computed dates, generated ids) belong in a step.
    /// <para>
    /// The execution that runs the body gets the body's own object back. A re-run gets what the JSON
    /// holds: public properties and public fields, so a value tuple comes back whole, but not a member
    /// the serializer ignores. Do not let the flow depend on such a member; return a type that holds
    /// everything the flow reads. A lazy sequence (a LINQ query, an iterator) comes back from its JSON
    /// the first time too, because reading it once more would run its code once more. That holds for a
    /// sequence that is the result itself; call <c>ToList()</c> on one inside a tuple or a record.
    /// An object of a type derived from <typeparamref name="TResult"/> comes back as a plain
    /// <typeparamref name="TResult"/>, and a warning is logged, unless that is a <c>[JsonPolymorphic]</c> type.
    /// </para>
    /// <para>
    /// A result that JSON cannot read back (an interface or an abstract type, or a client's response
    /// object that contains one) does not fail the execution that ran the body. A warning is logged, and
    /// a re-run of the flow fails at this step. When nobody uses the result, return nothing:
    /// <c>StepAsync("notify", async () => { await ...; })</c>.
    /// </para>
    /// <para>
    /// One public field that JSON cannot write or read back (a delegate, a NaN, an interface) costs the
    /// result all its public fields. A warning is logged, and a re-run gets the result without them. A
    /// value tuple has nothing else: it comes back with default values when JSON cannot write an item,
    /// and fails the re-run when JSON cannot read one back.
    /// </para>
    /// <para>
    /// A run that passed the step while it returned nothing has no result stored for it. Asked for one,
    /// this throws an <see cref="InvalidOperationException"/> naming the step: when an edit makes a step
    /// return something, give it a new name.
    /// </para>
    /// </summary>
    Task<TResult> StepAsync<TResult>(string name, Func<Task<TResult>> step, CancellationToken cancellationToken = default);

    /// <summary>
    /// Triggers a remote operation and durably awaits its response. The first response completes
    /// the wait. See the overloads with <c>until</c> for progress-aware waits.
    /// <para>
    /// The trigger receives the correlation id to hand to the remote system, and runs only after
    /// the subscription, recovery callbacks, and the persisted breadcrumb exist — a crash at any
    /// point either re-attaches to the in-flight wait or restarts the step; the response can never
    /// arrive before someone is listening. On completion the terminal payload is memoized, so
    /// re-runs return it without waiting again. While the trigger runs, the id is ambient too
    /// (<see cref="AsyncResponseContext.CorrelationId"/>).
    /// </para>
    /// <para>
    /// The trigger is there to send the request, and runs again under a new correlation id when it has failed or the
    /// step has timed out. So the correlation id is no idempotency key for the request: give the remote system the flow id
    /// and the step's name (<c>$"{flow.FlowId}/charge"</c>). When the trigger throws although the answer to its request
    /// is here, the step goes on with that answer and the trigger does not run again: what it does behind its request
    /// belongs into a step after this one.
    /// A local step inside the trigger does not run again: never send the request in one. An awaited step, a timer longer than
    /// <c>DurableFlowOptions.TimerInProcessThreshold</c> and an unfinished child flow throw an
    /// <see cref="InvalidOperationException"/> there: await them in a step of their own before this one.
    /// </para>
    /// </summary>
    Task<TResponse> AwaitStepAsync<TResponse>(
        string name,
        Func<string, Task> trigger,
        TimeSpan? timeout = null,
        CancellationToken cancellationToken = default) where TResponse : IAsyncResponsePayload;

    /// <summary>
    /// Triggers a remote operation and awaits the first response for which <paramref name="until"/>
    /// returns <c>true</c>; responses for which it returns <c>false</c> are progress messages and
    /// keep the wait open. The predicate runs once per message, repeated ones included. A local step inside it runs
    /// once for the whole wait. An awaited step, a timer and an unfinished child flow throw an
    /// <see cref="InvalidOperationException"/> there, and the message in hand then counts as progress, so an answer
    /// is lost by it.
    /// <para>
    /// What the predicate throws fails the step, and the message in hand is lost: the next attempt sends the request
    /// again. So what has to follow the final message belongs into a step after this one.
    /// </para>
    /// </summary>
    Task<TResponse> AwaitStepAsync<TResponse>(
        string name,
        Func<string, Task> trigger,
        Func<TResponse, bool> until,
        TimeSpan? timeout = null,
        CancellationToken cancellationToken = default) where TResponse : IAsyncResponsePayload;

    /// <summary>
    /// Triggers a remote operation and awaits the first response for which <paramref name="until"/>
    /// returns <c>true</c>, with an asynchronous predicate (e.g. to report progress). What the predicate may do is
    /// the same as for the synchronous one.
    /// </summary>
    Task<TResponse> AwaitStepAsync<TResponse>(
        string name,
        Func<string, Task> trigger,
        Func<TResponse, Task<bool>> until,
        TimeSpan? timeout = null,
        CancellationToken cancellationToken = default) where TResponse : IAsyncResponsePayload;

    /// <summary>
    /// Starts a child durable flow once, then suspends this parent run until the child succeeds or
    /// fails. The parent worker is released while the child runs; when the child reaches a terminal
    /// state the executor re-enqueues the parent, which resumes from this checkpoint.
    /// <para>
    /// The default child id is <c>{FlowId}:{name}</c>. If another run has that one already, the child gets it with a
    /// suffix: <see cref="FlowStepState.ChildFlowId"/> of this step says which id the child has. Pass a nonblank
    /// <paramref name="flowId"/> when the child needs a domain-owned idempotency key; the parent fails when that is
    /// taken. A child id is permanently bound to one parent
    /// step, flow type, input type, and semantically identical input value; conflicting reuse fails
    /// fast while the child runs. Once the step has completed or its breadcrumbed child has finished
    /// (Succeeded/Failed), only the parent step binding is enforced: like any completed step it answers from its memo, so a child class renamed or an
    /// input edited since logs a warning instead of failing the parent.
    /// On success the child <see cref="FlowState"/> snapshot is memoized as this step's result.
    /// On failure the step is also memoized, then
    /// <see cref="DurableFlowFailedException"/> is thrown unless
    /// <paramref name="failOnChildFailure"/> is <c>false</c>.
    /// </para>
    /// <para>
    /// The returned <see cref="FlowState"/> is that memoized snapshot on <em>every</em> execution —
    /// the first completion and each replay alike, so a parent cannot branch differently after a
    /// restart on a step it had already completed. The snapshot carries the child's status,
    /// message, input, values, and step checkpoints, but not its captured ambient
    /// <see cref="FlowState.Context"/>, and the <see cref="FlowStepState.ResultJson"/> of the
    /// child's <em>own</em> child-flow steps is elided (their <see cref="FlowStepState.ChildFlowId"/>,
    /// completion, and fault marker stay; load a grandchild by that id through
    /// <see cref="IDurableFlows.GetStateAsync"/> while its ledger lives).
    /// </para>
    /// </summary>
    Task<FlowState> AwaitChildFlowAsync<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors | DynamicallyAccessedMemberTypes.PublicMethods | DynamicallyAccessedMemberTypes.Interfaces)] TFlow, TInput>(
        string name,
        TInput input,
        string? flowId = null,
        bool failOnChildFailure = true,
        CancellationToken cancellationToken = default)
        where TFlow : class, IDurableFlow<TInput>;

    /// <summary>
    /// Durably sleeps this run for <paramref name="delay"/>, measured from the first time this
    /// step is reached (crashes, redeploys, and redeliveries wait out the <em>remainder</em>, never
    /// restart the delay; a completed timer is skipped like any checkpointed step).
    /// <para>
    /// On a transport with native delayed delivery (<see cref="IDelayedWorkerTransport"/>) the run
    /// <em>suspends</em>: the worker, execution lease, and memory are released, and a delayed
    /// wake-up job re-executes the flow at the due time — sleeping for days costs nothing while it
    /// sleeps. On other transports the run waits in process under its lease, the same footprint as
    /// an awaited step. Sub-<c>DurableFlowOptions.TimerInProcessThreshold</c> remainders always
    /// wait in process to spare a broker round-trip.
    /// </para>
    /// </summary>
    /// <param name="name">Stable step name; the due time is checkpointed under it.</param>
    /// <param name="delay">How long to sleep, anchored at the step's first execution. Non-positive completes immediately.</param>
    /// <param name="cancellationToken">Stops <em>this execution</em> of the flow, not the timer: the due time stays checkpointed and the next execution resumes the remainder.</param>
    Task DelayAsync(string name, TimeSpan delay, CancellationToken cancellationToken = default);

    /// <summary>
    /// Durably sleeps this run until <paramref name="wakeAtUtc"/> (an absolute UTC instant), with
    /// the same suspension, resume, and checkpoint semantics as
    /// <see cref="DelayAsync(string, TimeSpan, CancellationToken)"/>. An instant in the past
    /// completes immediately.
    /// </summary>
    Task DelayUntilAsync(string name, DateTimeOffset wakeAtUtc, CancellationToken cancellationToken = default);

    /// <summary>
    /// Updates the operator-facing progress message on the flow state
    /// (<see cref="FlowState.LastMessage"/>). Rapid reports may be coalesced according to
    /// <c>DurableFlowOptions.ProgressPersistenceInterval</c>: the latest one is stored with the run's
    /// next checkpoint, and at the latest before the body of the next local step starts. A completed
    /// step and a finished run record a message of their own.
    /// <para>
    /// Safe to call from <c>until</c> predicates and from parallel work inside a step's body:
    /// overlapping calls write one after the other, and the last message wins.
    /// </para>
    /// </summary>
    Task ReportProgressAsync(string message, CancellationToken cancellationToken = default);

    /// <summary>
    /// Reads a value from the flow's persisted key/value bag, or <c>default</c> when absent. It is always
    /// the stored copy, read from its JSON, in the execution that set it as well.
    /// </summary>
    TValue? GetValue<TValue>(string key);

    /// <summary>
    /// Persists a JSON-serializable value in the flow's key/value bag: its public properties and public
    /// fields, so a value tuple comes back whole. One public field that JSON cannot write costs the value
    /// all of them, and a warning is logged. Safe to call from <c>until</c> predicates and from parallel
    /// work inside a step's body: overlapping calls write one after the other, and each keeps its value.
    /// </summary>
    Task SetValueAsync<TValue>(string key, TValue value, CancellationToken cancellationToken = default);
}
