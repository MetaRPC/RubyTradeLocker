# TradeLockerSugar

The top layer: one line per trade. Quantities are units, not lots.

```ruby
sugar = MetaRPC::TradeLocker::TradeLockerSugar.new(account)
result = sugar.buy_market_and_wait("EURUSD", 1000)
if result.position.nil?
  warn result.warning || "The order was refused: #{result.command.error_code}"
else
  puts "position #{result.position_id}, real size #{result.size.to_s('F')} units"
  service = sugar.service
  service.wait_for_result(sugar.protect(result.position_id, stop_loss: BigDecimal("1.05")))
  service.wait_for_result(sugar.close(result.position_id))
end
```

| Method | What it does |
| :-- | :-- |
| `buy_market_and_wait`, `sell_market_and_wait` | `(symbol, units)`: sends, waits, finds the position and its real size |
| `buy_market`, `sell_market` | `(symbol, units)`: sends and returns the first answer, often only `SUBMITTED` |
| `buy_limit`, `sell_limit`, `buy_stop`, `sell_stop` | `(symbol, units, price, stop_loss:, take_profit:)` |
| `protect(position_id, stop_loss:, take_profit:)` | a value left out is not changed |
| `clear_protection(position_id, stop_loss: true, take_profit: true)` | removes the stop loss and/or the take profit |
| `close(position_id, units)` | closes part of a position; without `units` it reads the size and closes all of it |
| `close_all(symbol)` | closes positions one after another and returns one result per position |

`buy_market_and_wait` returns a `MarketResult`: `command`, `position`, `position_id`, `size`, `filled`, `candidates`, `checked`, `error` and `warning`.
It finds the position by the id the broker named, else by comparing the positions before and after.

`close_all` returns one `CloseResult` per position: `position_id`, `client_request_id`, `attempted`, `command`, `error` and `unknown?`.
It goes on after a refused close. It stops when nobody can tell what became of one; the positions after it have `attempted = false`.
It raises nothing once the positions were read, so no earlier result is lost. Give it a block to see each result at once.
