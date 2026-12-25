# Dead letters

[← Back to the documentation index](README.md)

A job or a response that has used up its delivery attempts is kept as a dead letter. Nothing reads it from there. So
until you act, a flow stands still, a wait runs into its time-out, and a plain job is not done. The counter
`asyncresponse.transport.dead_lettered` is the alarm. It misses what a broker moves on its own, so watch the size of
the dead-letter queue as well.

**On this page**

- [Before you put one back](#before-you-put-one-back)
- [Where they are and how they go back](#where-they-are-and-how-they-go-back):
  [PostgreSQL](#postgresql), [SQL Server](#sql-server), [MongoDB](#mongodb),
  [Redis Streams](#redis-streams), [NATS JetStream](#nats-jetstream), [Kafka](#kafka),
  [RabbitMQ](#rabbitmq), [Azure Service Bus](#azure-service-bus), [Amazon SQS](#amazon-sqs),
  [Google Pub/Sub](#google-pubsub), [in-memory](#in-memory)

## Before you put one back

1. **Remove the cause first.** The dead letter or the log names it. While it is there, the message only comes back
   as a new dead letter.
2. **A durable flow needs no message back.** `ResumeAsync(flowId)` wakes the run up. The flow id is the first
   parameter of the call in the message's JSON. Only a run without a ledger (`GetStateAsync` returns `null`) needs
   its start job, and that within `StateExpiry` (14 days) of the start. An older one is dropped with an Error,
   because its run may have ended long ago.
3. **Put a message back where it came from.** A response among the jobs is lost: the worker cannot read it,
   acknowledges it with an Error in the log, and the wait runs into its time-out. A job among the responses goes to
   the wait whose correlation id it carries, as a wrong answer, or is dropped if it carries none. The JSON of a job
   begins with `SchemaVersion` and `Call`.
4. **It starts from its first attempt again.** What a plain job did before it failed is done once more. A response
   whose wait is over goes to the recovery callback of that wait, or is dropped if there is none.
5. **One without its body cannot go back.** A message that is too large for a dead letter beside the headers is kept
   without it, on MongoDB, NATS and Kafka. The reason says so, or on Kafka the header `omittedPayloadBytes`.

A reason that begins with `handed_back_after_commit`, or that names the drain budget, is no failure. The host
stopped before the job had ended, and early ACK had already taken it out of its queue. Put such a message back.

On PostgreSQL, SQL Server and MongoDB a dead letter keeps the id of its message, unless that was acknowledged early. So a
remote system that sends the same answer again, under the same id, does not get it in: PostgreSQL drops it without a word
(`ON CONFLICT DO NOTHING`), and the other two report a duplicate key. Put the dead letter back instead, or delete it
before the answer is sent again.

## Where they are and how they go back

Names are those of a deployment with the prefix `orders`, or else the defaults.

### PostgreSQL

| | |
|---|---|
| Where | In the queue table (`MessageTable`), with `DeadLetterQueue` (`deadletter`) in the column `queue` |
| Came from | `AR-DeadLetter-Source-Queue` in `headers_json`. `AR-DeadLetter-Source-Id` is there for an early-ACKed job; every other dead letter has its message's own `id` |
| Reason | The column `dead_letter_reason`, and `AR-DeadLetter-Reason` in `headers_json` |
| Drop | Nothing: the next dead letter overwrites both headers |
| Id | That of the message, as in the log. The copy of a job under early ACK has an id of its own, and the message's in `AR-DeadLetter-Source-Id` |

```sql
UPDATE public.asyncresponse_transport_messages
SET queue = headers_json::json ->> 'AR-DeadLetter-Source-Queue',
    available_at = now(), attempts = 0, dead_letter_reason = NULL
WHERE queue = 'deadletter'
  AND id = '<id>'   -- leave this line out to put all of them back, each to its own queue
;
```

### SQL Server

| | |
|---|---|
| Where | In the queue table (`MessageTable`), with `DeadLetterQueue` (`deadletter`) in the column `queue` |
| Came from | `AR-DeadLetter-Source-Queue` in `headers_json`. `AR-DeadLetter-Source-Id` is there for an early-ACKed job; every other dead letter has its message's own `id` |
| Reason | The column `dead_letter_reason`, and `AR-DeadLetter-Reason` in `headers_json` |
| Drop | Nothing: the next dead letter overwrites both headers |
| Id | That of the message, as in the log. The copy of a job under early ACK has an id of its own, and the message's in `AR-DeadLetter-Source-Id` |

```sql
UPDATE dbo.asyncresponse_transport_messages
SET queue = JSON_VALUE(headers_json, '$."AR-DeadLetter-Source-Queue"'),
    available_at = SYSUTCDATETIME(), attempts = 0, dead_letter_reason = NULL
WHERE queue = N'deadletter'
  AND id = '<id>'   -- leave this line out to put all of them back, each to its own queue
;
```

### MongoDB

| | |
|---|---|
| Where | In the queue collection (`MessageCollection`), with `DeadLetterQueue` (`deadletter`) in the field `queue` |
| Came from | `AR-DeadLetter-Source-Queue` in `headers`. `AR-DeadLetter-Source-Id` is there for an early-ACKed job and for a document that the transport could not read; every other dead letter has its message's own `_id` |
| Came from | `AR-DeadLetter-Source-Queue` in `headers` |
| Reason | The field `dead_letter_reason`, and `AR-DeadLetter-Reason` in `headers` |
| Drop | Nothing: the next dead letter overwrites both headers |
| Id | That of the message, as in the log. The copy of a job under early ACK, and that of a document which could not be read, has an id of its own, and the message's in `AR-DeadLetter-Source-Id` |

```js
db.asyncresponse_transport_messages.updateMany(
  { queue: "deadletter", _id: UUID("<id>") },   // leave the _id out to put all of them back, each to its own queue
  [{ $set: {
    queue: { $reduce: { input: "$headers", initialValue: "$queue", in: {
      $cond: [{ $eq: ["$$this.k", "AR-DeadLetter-Source-Queue"] }, "$$this.v", "$$value"] } } },
    available_at: "$$NOW", attempts: 0, dead_letter_reason: null
  } }]
)
```

### Redis Streams

| | |
|---|---|
| Where | The stream `orders:transport:deadletter` (`DeadLetterStream`). It keeps about the last 100,000 (`DeadLetterStreamMaxLength`) |
| Came from | The field `sourceStream`; `subscriberRole` is `Worker` for a job and `ResponseIngress` for a response |
| Reason | The fields `reason`, `exceptionType` and `exceptionMessage` |
| Drop | Every field but `payload` and `correlationId` |

```lua
-- put-back.lua. KEYS: the dead-letter stream, the stream the entry came from. ARGV: the id of the entry.
local found = redis.call('XRANGE', KEYS[1], ARGV[1], ARGV[1])[1]
if not found then return redis.error_reply('there is no such entry') end
local entry = {}
for i = 1, #found[2], 2 do entry[found[2][i]] = found[2][i + 1] end
if entry.sourceStream ~= KEYS[2] then return redis.error_reply('it came from ' .. entry.sourceStream) end
redis.call('XADD', KEYS[2], '*', 'payload', entry.payload, 'correlationId', entry.correlationId)
return redis.call('XDEL', KEYS[1], ARGV[1])
```

```bash
redis-cli XREVRANGE orders:transport:deadletter + - COUNT 20        # the newest entries, with their ids
redis-cli --eval put-back.lua orders:transport:deadletter orders:transport:worker , 1766606400000-0
```

`payload` and `correlationId` are the defaults of `PayloadField` and `CorrelationIdField`. If you use other names,
write those in the `XADD` line.

### NATS JetStream

| | |
|---|---|
| Where | The stream `orders_transport_deadletter` (`DeadLetterStream`). It keeps the last 100,000 (`DeadLetterStreamMaxMessages`) |
| Came from | The header `AR-DeadLetter-Source-Subject`; `AR-DeadLetter-Role` is `Worker` for a job and `ResponseIngress` for a response |
| Reason | The header `AR-DeadLetter-Reason` |
| Drop | All headers, but a response needs `AR-Correlation-Id` (`CorrelationIdHeader`) if its body has no id |

```bash
nats stream view orders_transport_deadletter                        # the entries, with their headers and numbers
nats stream get orders_transport_deadletter 17 --json | jq -r .data | base64 -d |
  nats pub orders.transport.worker --jetstream --no-templates --force-stdin
nats stream rmm orders_transport_deadletter 17                      # once the publish has been stored
```

For a response publish to `orders.transport.response`, with `-H "AR-Correlation-Id:<id>"`. A message that is too
large together with its headers is kept without some of them, and the log has the reason.

### Kafka

| | |
|---|---|
| Where | A topic for each role, `orders.transport.worker.deadletter` and `orders.transport.response.deadletter` (`DeadLetterTopicSuffix`), or the one you have set (`DeadLetterTopic`) |
| Came from | The header `sourceTopic`; `subscriberRole` is `Worker` for a job and `ResponseIngress` for a response |
| Reason | The headers `reason`, `exceptionType` and `exceptionMessage` |
| Drop | All headers, but a response needs `correlationId` (`CorrelationIdHeader`) if its body has no id |

```bash
# A job. To look at it first, leave out the second command and add --property print.headers=true
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders.transport.worker.deadletter \
    --partition 3 --offset 17 --max-messages 1 |
  kafka-console-producer.sh --bootstrap-server localhost:9092 --topic orders.transport.worker
# A response, with its correlation id as header and key
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders.transport.response.deadletter \
    --partition 3 --offset 17 --max-messages 1 |
  awk -v id='<id>' '{ print "correlationId:" id "\t" id "\t" $0 }' |
  kafka-console-producer.sh --bootstrap-server localhost:9092 --topic orders.transport.response \
    --property parse.headers=true --property parse.key=true
```

**A dead letter with the header `omittedPayloadBytes` has no body.** The message, a response or a malformed one, was too
large to be copied. Put back, it only becomes another dead letter, because an empty message is malformed. The message
itself is still in `sourceTopic`, at `sourcePartition` and `sourceOffset`, for as long as that topic keeps it: use these
three in the first command of the pipe, and give the producer room (`--producer-property max.request.size=<bytes>`).

These tools take a line for a message, so a body with line breaks cannot go back this way. From Kafka 4.2 on
`--property` is deprecated in favour of `--formatter-property` (consumer) and `--reader-property` (producer). Kafka
cannot remove a single message: note the partition and the offset of what you have put back.

### RabbitMQ

| | |
|---|---|
| Where | `DeadLetterQueue`, both roles in one, and `ParkQueue` where it is set. Without `DeadLetterExchange` and `DeadLetterQueue` nothing is kept |
| Came from | The `queue` of the first entry in the header `x-death`; on a copy that the transport has made, `AR-DeadLetter-Source-Queue` and `AR-DeadLetter-Role` |
| Reason | The last failure in the log, which has the message id; on a copy also `AR-DeadLetter-Reason` |
| Drop | Every header that begins with `x-` or `AR-`: they count the attempts |

With the management plugin, `curl` and `jq`:

```bash
api=http://localhost:15672/api; login=user:password; json="content-type: application/json"
# Takes the first message out of the queue, into a file
curl -su $login -H "$json" $api/queues/%2F/orders-dead/get \
  -d '{"count":1,"ackmode":"ack_requeue_false","encoding":"auto"}' > message.json
# The queue it came from
jq -r '.[0].properties.headers | .["AR-DeadLetter-Source-Queue"] // .["x-death"][0].queue' message.json
# Publishes it to the exchange and with the routing key of that queue. The answer has to be {"routed":true}
jq '.[0] | {routing_key: "orders-worker", payload, payload_encoding, properties: (.properties
    | .headers |= with_entries(select(.key | test("^(x-|AR-)") | not)))}' message.json |
  curl -su $login -H "$json" $api/exchanges/%2F/orders-worker/publish -d @-
```

*Move messages* in the management UI (it needs the shovel plugin) moves everything from one queue to one other and
keeps the headers. So use it only where all of them have the same role, and expect a single attempt for each: the
count goes on where it was.

### Azure Service Bus

| | |
|---|---|
| Where | In the dead-letter subqueue of its own queue, `orders-worker/$deadletterqueue` |
| Came from | That queue |
| Reason | The properties `DeadLetterReason` and `DeadLetterErrorDescription` |
| Drop | Nothing |

In the Azure portal open the queue and its *Service Bus Explorer*. In *Peek Mode* select *DeadLetter* and *Peek from
start*, select the messages, and choose *Re-send selected messages* and *Send*. This sends copies to the queue. The
originals stay: in *Receive Mode* select *DeadLetter*, receive them with *PeekLock* and choose *Complete*. For large
messages Microsoft advises a client of your own.

A message with the reason `AsyncResponseUnsupportedBody` cannot go back as it is
([why](troubleshooting.md#azure-service-bus--has-a-body-that-cannot-be-read)).

### Amazon SQS

| | |
|---|---|
| Where | In the dead-letter queue that the redrive policy of its queue names; `orders-worker-dlq` if `CreateQueues` has made it |
| Came from | SQS knows the queue |
| Reason | Only the log has it |
| Drop | Nothing: a moved message is a new one, with no receives |

```bash
aws sqs start-message-move-task --source-arn arn:aws:sqs:eu-central-1:123456789012:orders-worker-dlq
```

This moves every message of the dead-letter queue back to the queue it came from.

### Google Pub/Sub

| | |
|---|---|
| Where | In the topic that the subscription's `DeadLetterPolicy` names. A topic keeps nothing by itself: it needs a subscription, `orders-dead-sub` here |
| Came from | The attribute `CloudPubSubDeadLetterSourceSubscription` |
| Reason | Only the log has it |
| Drop | All attributes, but a response needs `correlationId` (`CorrelationIdAttribute`) if its body has no id |

```bash
gcloud pubsub subscriptions pull orders-dead-sub --auto-ack --format=json > message.json   # takes one message out
jq '.[0].message.attributes' message.json
gcloud pubsub topics publish orders-worker --message="$(jq -r '.[0].message.data' message.json | base64 -d)"
```

For a response publish to `orders-response`, with `--attribute=correlationId=<id>`.

### In-memory

This transport keeps no dead letters. It drops a job that has failed `MaxDeliveryAttempts` times and logs an Error.
If the job belonged to a durable flow, call `ResumeAsync(flowId)`.
