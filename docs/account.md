# TradeLockerAccount

The low layer. One method per API call. Messages are in `MetaRPC::TradeLocker::PB`.

| Method | What it does |
| :-- | :-- |
| `authenticate_with_password(email, password, server)` | signs in |
| `authenticate(request)` | the raw sign-in call |
| `connect(account_id, grant_id)` | opens one account; it costs money until `disconnect` |
| `connection_ids` | the connections this object opened and did not disconnect |
| `trial?` | whether the trial key is used |
| `connect_by_token` | checks the connection |
| `reconnect(force:)` | repairs the broker link |
| `disconnect(connection_id)` | closes a connection, the current one when none is named |
| `disconnect_all` | closes all of them; returns the ids that could not be closed |
| `connection_of(command)` | the connection a trade was sent on |
| `close` | ends the streams and closes the network channel only; the connection goes on |
| `get_capabilities` | what the service supports; needs no connection |
| `account_summary` | balance, equity, margin, profit |
| `opened_orders` | open positions and pending orders |
| `history(request)` | deals, `limit` 1 to 1000 (needed); normally only the current broker session, check `coverage` and `has_more` |
| `journal` | recent events and commands |
| `symbols` | all instruments |
| `symbol_info(symbol_id)` | one instrument |
| `quote(symbol_id)` | bid and ask |
| `required_margin(request)` | TradeLocker cannot tell: answers `REQUIRED_MARGIN_UNSUPPORTED` |
| `bars(request)` | price bars: M1 M5 M15 M30 H1 H4 D1 W1 MN1; at most 31 days, `limit` 1 to 1000 (needed), check `has_more` |
| `get_command(operation, client_request_id)` | stored state of a trading command |
| `order_send(request)` | places an order |
| `order_cancel(request)` | cancels a pending order |
| `order_modify(request)` | changes a pending order |
| `position_close(request)` | closes a position or part of it; needs a quantity |
| `position_modify(request)` | changes stop loss or take profit |
| `on_quotes(symbol_ids, on_reconnect:)` | stream of prices, 1 to 20 symbols |
| `on_trade(on_reconnect:)` | stream of positions and orders |
| `on_account(on_reconnect:)` | stream of account figures |

Reads are tried up to three times when the service is briefly unavailable (status `UNAVAILABLE`). Nothing else is repeated.

## One call, one connection

Every method takes `connection_id:`. Without it the call uses the connection that was current when it began, for all its steps and retries.
Connecting another account meanwhile never moves a running call, stream or helper.
`get_command` asks on the connection that sent the trade, when this object sent it.
If one request id was sent on several connections and you do not say which, you get `AMBIGUOUS_REQUEST_ID`.

## Limits

`call_timeout` (0.1 to 600 seconds, normally 30) covers one call with all its tries. `stream_silence` can be 0.1 to 3600 seconds.
Other values raise `ArgumentError`.

## Threads

One account object can be used from many threads.

## Numbers

Money, prices and quantities are decimal text on the wire.

```ruby
request.price = MetaRPC::TradeLocker.dec(BigDecimal("1.10001"))  # a Float is refused
balance = MetaRPC::TradeLocker.to_decimal(summary.balance)       # nil means "not available", never zero
```

Quantities are units, not lots.
