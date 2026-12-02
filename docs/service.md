# TradeLockerService

The middle layer: `BigDecimal` values and symbol names.

```ruby
service = MetaRPC::TradeLocker::TradeLockerService.new(account)
puts service.balance&.to_s("F"), service.equity&.to_s("F")
quote = service.quote("EURUSD") # quote.bid, quote.ask
positions = service.positions("EURUSD")
```

| Method | What it does |
| :-- | :-- |
| `balance`, `equity` | `BigDecimal`, or `nil` when not available |
| `symbol(name_or_id)` | finds an instrument: exact name, then the only name that differs in upper and lower case, then the id |
| `symbol_by_id(id)` | finds an instrument by its exact id |
| `quote(symbol)` | bid and ask |
| `positions(symbol)` | open positions, all or of one symbol |
| `history(from, to, limit: 1000)` | deals between two times, at most 31 days |
| `bars(symbol, period, from, to, limit: 1000)` | price bars between two times, at most 31 days |
| `order(symbol, side, type, quantity, price:, stop_loss:, take_profit:, client_request_id:)` | places an order, sent exactly once |
| `wait_for_result(command, timeout: 45)` | waits until an accepted command is finished; only reads |
| `resolve_outcome(lost, timeout: 45)` | asks what became of a trade whose answer was lost; only reads |

`side` is `buy` or `sell`. `type` is `market`, `limit` or `stop`. `quantity` is in units.

The symbol list is read once per connection, because symbol ids differ between accounts. A name that is not found is looked up once more.
Several possible symbols raise `SYMBOL_AMBIGUOUS`, and nothing is sent: use `symbol_by_id`.
