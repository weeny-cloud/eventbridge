# AWS EventBridge Rules compatibility

Use the AWS CLI or an AWS SDK EventBridge client with the local endpoint, local credentials, and the configured region. The Rules service uses AWS JSON 1.1 (`X-Amz-Target: AWSEvents.<Operation>`) and signs with the SigV4 service name `events`.

| API | Supported behavior |
| --- | --- |
| `PutEvents` | One to ten entries, ordered per-entry results, default bus or named bus by name or local ARN. Supports `Source`, `DetailType`, object `Detail`, `Resources` and epoch-seconds `Time`. If every entry lacks one of those three required fields, validation fails the request. The sum of valid entry sizes must be below 1 MiB. A missing local bus yields a successful result with zero matched targets, as in AWS. Weeny retains the event for reconciliation. |
| `CreateEventBus`, `UpdateEventBus`, `DescribeEventBus`, `ListEventBuses`, `DeleteEventBus` | Local named buses, description, creation and modification times for named buses, prefix filtering, pagination, tags on creation. Delete a named bus after removing its rules. |
| `PutRule`, `DescribeRule`, `ListRules`, `EnableRule`, `DisableRule`, `DeleteRule`, `TestEventPattern` | Event-pattern rules, default enabled state, tags on creation, prefix filtering, and pagination. An update replaces the rule pattern, description and state. Existing tags and targets are preserved. Delete a rule after removing its targets. |
| `PutTargets`, `ListTargetsByRule`, `ListRuleNamesByTarget`, `RemoveTargets` | Up to five targets per rule. The same target ID updates its definition. Invalid target definitions return per-target failures. Targets, rule names, and bus and rule lists have scoped pagination. |
| `TagResource`, `UntagResource`, `ListTagsForResource` | Bus and rule tags. The total limit is 50 unique keys. |

## Coverage of the Events API

The service handles the 20 actions listed above out of 57 in the boto3 1.40.72 EventBridge model used by the contract suite. An action counts once even when it supports only part of the AWS request. The following 37 actions have no implementation.

| AWS feature | Missing actions |
| --- | --- |
| Archives and replay | CreateArchive, DescribeArchive, ListArchives, UpdateArchive, DeleteArchive, StartReplay, DescribeReplay, ListReplays, CancelReplay |
| API destinations and connections | CreateApiDestination, DescribeApiDestination, ListApiDestinations, UpdateApiDestination, DeleteApiDestination, CreateConnection, DescribeConnection, ListConnections, UpdateConnection, DeleteConnection, DeauthorizeConnection |
| Global endpoints | CreateEndpoint, DescribeEndpoint, ListEndpoints, UpdateEndpoint, DeleteEndpoint |
| Partner event sources | ActivateEventSource, DeactivateEventSource, DescribeEventSource, ListEventSources, CreatePartnerEventSource, DeletePartnerEventSource, DescribePartnerEventSource, ListPartnerEventSources, ListPartnerEventSourceAccounts, PutPartnerEvents |
| Bus resource policies | PutPermission, RemovePermission |

Existing actions also have gaps. Bus configuration lacks KMS keys, a bus-level DLQ, log configuration and partner sources. Rules lack schedule expressions, execution roles, managed-rule behavior and the CloudTrail management-events state. Publishing lacks X-Ray trace headers, global endpoint routing and AWS service-generated event sources. Targets lack input transformers, cross-bus forwarding and AWS integrations such as Lambda, SNS, Step Functions and Kinesis. The HTTPS binding below has its own configuration and delivery contract. EventBridge Scheduler, Pipes and Schemas use separate service APIs and are outside this count. [AWS Events API actions](https://docs.aws.amazon.com/eventbridge/latest/APIReference/API_Operations.html) · [AWS target parameters](https://docs.aws.amazon.com/eventbridge/latest/APIReference/API_Target.html)

## Event patterns

A rule matches all its fields. A leaf array lists alternatives and an event array matches if an element matches an alternative. Nested object patterns may match an object inside an array; the object's required fields must match in that same element. Use literal strings, numbers, booleans and null, or the following operators.

| Operator | Form |
| --- | --- |
| Starts or ends with a case-sensitive string | `{"prefix":"invoice."}`, `{"suffix":".paid"}` |
| ASCII case-insensitive prefix or suffix | `{"prefix":{"equals-ignore-case":"invoice."}}`, `{"suffix":{"equals-ignore-case":".JSON"}}` |
| Wildcard string | `{"wildcard":"invoices/*/paid.json"}`. An unescaped star matches zero or more characters. |
| IPv4 or IPv6 subnet | `{"cidr":"192.0.2.0/24"}`, `{"cidr":"2001:db8::/32"}` |
| Exclude a string filter or list of filters of the same kind | `{"anything-but":{"suffix":[".tmp",".bak"]}}`; supports prefix, suffix, wildcard and equals-ignore-case. |
| ASCII case-insensitive equality | `{"equals-ignore-case":"paid"}` |
| One excluded string or number, or a homogeneous list | `{"anything-but":["void","draft"]}` |
| Present or absent field | `{"exists":true}`, `{"exists":false}` |
| One or two numeric comparisons | `{"numeric":[">=",10,"<",100]}` |
| Alternative object patterns | `"$or":[{"status":["paid"]},{"method":["manual"]}]` |

Literal numbers compare by JSON spelling. Numeric comparisons use floating point in the range ±5 billion. Pattern objects must be nonempty. The validator rejects unknown operators, dotted field names, patterns beyond 32 object levels, and patterns over 4096 bytes. Event detail uses the JSON parser's default recursion bound (roughly 128 levels). The target input is the EventBridge envelope unless `Input` is valid constant JSON or `InputPath` selects a value. `InputPath` and dynamic `MessageGroupId` support dot-separated object keys and numeric array indices, including `$.detail.items[0].id`. Path wildcards and `InputTransformer` are outside this release. A path that cannot resolve for an accepted event fails that delivery.

## Destinations

- **SQS Standard.** Supply the existing `arn:aws:sqs:<region>:<account>:<name>`. An operator configures the exact queue URL and separate signing credentials. Weeny forwards `SqsParameters.MessageGroupId` if supplied for a fair queue. The receiving SQS implementation must support it. The tested Weeny Queue revision rejects group IDs on Standard queues.
- **SQS FIFO.** Supply `SqsParameters.MessageGroupId` as a static string or a supported JSON path into the original event. Enable content-based deduplication on the queue and in its Weeny binding. FIFO deduplicates by message body, so constant input can suppress distinct published events. Delivery workers can submit events concurrently, and the bus does not guarantee publish order by group. The queue orders messages it accepts.
- **HTTPS extension.** Use an exact operator binding such as `arn:weeny:events:us-east-1:000000000000:https/reporting` in the usual `PutTargets` request. Weeny POSTs JSON with `X-Weeny-Event-Id` and `X-Weeny-Delivery-Id`, and a bearer token if configured. A 2xx response records acceptance. Redirects are disabled and the URL is never supplied by a Rules caller.
- **Dead-letter queues.** A target may name a granted SQS Standard queue in the same region. The message body is the original event envelope, with `RULE_ARN`, `TARGET_ARN`, `ERROR_CODE`, `ERROR_MESSAGE`, `RETRY_ATTEMPTS` and, for exhausted retries, `EXHAUSTED_RETRY_CONDITION` attributes. Weeny adds `WeenyEventId` and `WeenyDeliveryId` to all SQS sends. Queue size limits also apply to these attributes and the envelope.

The supported request shapes reject unsupported fields and configurations when submitted. IAM resource policies and execution roles, STS, temporary inbound session keys, X-Ray `TraceHeader`, global endpoints, managed or scheduled rules, bus forwarding, partner events, KMS settings, archives, replay, and Pipes are outside the supported subset. Rule changes take effect with their commit. Local behavior has been tested with boto3 and AWS CLI. Live AWS validation requires an authorized test account. See [the test procedure](benchmarks.md).

[AWS Rules API](https://docs.aws.amazon.com/eventbridge/latest/APIReference/API_Operations.html) · [PutEvents behavior](https://docs.aws.amazon.com/eventbridge/latest/userguide/eb-putevents.html) · [Rules targets](https://docs.aws.amazon.com/eventbridge/latest/userguide/eb-targets.html) · [Event patterns](https://docs.aws.amazon.com/eventbridge/latest/userguide/eb-create-pattern-operators.html) · [Target DLQs](https://docs.aws.amazon.com/eventbridge/latest/userguide/eb-rule-dlq.html)
