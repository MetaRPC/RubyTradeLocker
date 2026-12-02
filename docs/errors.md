# Errors

`ApiException` has these fields:

| Field | Meaning |
| :-- | :-- |
| `code` | a stable reason such as `TERMINAL_INSTANCE_NOT_FOUND`, or the gRPC status name |
| `status_code` | the gRPC status number, see `GRPC::Core::StatusCodes` |
| `status_name` | the gRPC status as text |
| `message` | the text of the service |
| `client_request_id` | the request id, when it came from a trading call |
| `connection_id` | the connection the call used, when known. Keep it private |

`TradeOutcomeUnknown` is an `ApiException` with the code `TRADE_OUTCOME_UNKNOWN`. See [Trading safely](trading_safety.md).

## Codes

| Code | What to do |
| :-- | :-- |
| `API_KEY_INVALID`, `API_KEY_REQUIRED`, `CONTRACTOR_NOT_FOUND` | check your API key |
| `API_KEY_READ_ONLY` | this key cannot sign in, connect or trade |
| `INSUFFICIENT_FUNDS` | add funds at mrpc.pro/my |
| `REAUTHENTICATION_REQUIRED`, `HTTP_401` | sign in again |
| `GRANT_NOT_FOUND` | sign in again |
| `GRANT_LIMIT_REACHED` | too many sign-ins are stored |
| `TERMINAL_INSTANCE_NOT_FOUND` | the connection is not known, disconnected or expired: connect again |
| `SESSION_LIMIT_REACHED` | too many open connections: disconnect some |
| `CONNECTION_REPLACED` | the connection id belongs, or may belong, to another account now; nothing was sent |
| `AMBIGUOUS_REQUEST_ID` | the request id was sent on several connections: give `connection_id` |
| `CONNECTION_ID_IN_USE` | the id belongs to another account: use another one |
| `CONNECTION_ID_INVALID` | the id must be a GUID |
| `TRIAL_EXPIRED` | the trial time is over: use an API key, or sign in again |
| `TRIAL_RATE_LIMITED`, `TRIAL_ACCOUNT_LIMIT`, `TRIAL_CAPACITY_REACHED` | no trial is possible now: use an API key |
| `AUTHORITY_BUSY`, `AUTHORITY_UNAVAILABLE`, `SERVICE_STARTING` | try again shortly |
| `RATE_LIMITED` | the broker wants fewer calls: wait |
| `PROVIDER_UNAVAILABLE` | the broker does not answer: try again later |
| `ENVIRONMENT_MISMATCH` | not a demo account |
| `REQUIRED_MARGIN_UNSUPPORTED` | TradeLocker cannot tell the margin of an order |
| `SYMBOL_NOT_FOUND` | the symbol name is not one of `symbols` |
| `SYMBOL_AMBIGUOUS` | several symbols fit: use `symbol_by_id` |
| `POSITION_NOT_FOUND` | `close` found no such open position; nothing was sent |
| `POSITION_QUANTITY_MISSING` | the broker sent no size for the position; nothing was sent |
| `TRADE_OUTCOME_UNKNOWN` | call `resolve_outcome` |
| `STREAM_ENDED`, `STREAM_SILENT` | only told to `on_reconnect`: the stream opens again |

Wrong arguments raise `ArgumentError` or `TypeError` before anything is sent.
A closed account object, and one used after a `fork`, raises `ClosedError` before anything is sent.

Errors keep all their fields when you copy them or send them to another process with `Marshal`.
Printing, logging, JSON and YAML of an account, service, sugar, stream, sign-in or error never show your API key, the sign-in or the connection id.
The generated messages that hold a password, a token, a grant or a connection id are hidden in the same way.
This covers `inspect`, `p`, `pp`, `to_s`, `puts`, `Logger`, JSON, `as_json` (Rails) and YAML.

It does **not** cover tools that read instance variables directly, such as `Oj` in object mode and `awesome_print`, nor `to_h`, `encode_json` and values
you copy into your own objects. Do not dump these objects with them.
