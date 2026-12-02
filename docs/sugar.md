# TradeLockerSugar

The top layer: one line per trade. Quantities are units, not lots.

```ruby
sugar = MetaRPC::TradeLocker::TradeLockerSugar.new(account)
result = sugar.buy_market_and_wait("EURUSD", 1000)
if result.position.nil?
  warn result.warning || "The order was refused: #{result.command.error_code}"
else
  puts "position #{result.position_id}, real size #{result.size.to_s('F')} units"
  if result.origin == :new
    service = sugar.service
    service.wait_for_result(sugar.protect(result.position_id, stop_loss: BigDecimal("1.05")))
    service.wait_for_result(sugar.close(result.position_id, result.filled)) if result.filled # nil: nobody can tell, check the account
  end
end
```

| Method | What it does |
| :-- | :-- |
| `buy_market_and_wait`, `sell_market_and_wait` | `(symbol, units)`: sends, waits, finds the position and its real size |
| `buy_market`, `sell_market` | `(symbol, units)`: sends and returns the first answer, often only `SUBMITTED` |
| `buy_limit`, `sell_limit`, `buy_stop`, `sell_stop` | `(symbol, units, price, stop_loss:, take_profit:)` |
| `protect(position_id, stop_loss:, take_profit:)` | a value left out is not changed |
| `clear_protection(position_id, stop_loss: true, take_profit: true)` | removes the stop loss and/or the take profit |
| `close(position_id, units)` | closes part of a position; without `units` it reads the size and closes all of it; `nil` is refused |
| `close_all(symbol)` | closes positions one after another and returns one result per position |

`buy_market_and_wait` returns a `MarketResult`: `command`, `position`, `position_id`, `origin`, `size`, `filled`, `candidates`, `older`, `checked`, `error` and `warning`.
Only the position the broker names for your order is yours. Without that id `position` is `nil`, and `candidates` lists the positions that are new or changed:
another trade may have made them. `older` lists positions that were open before and are gone or smaller. `warning` says what to check.

!!! warning "Accounts that net positions"
    On some accounts an order changes a position that was open before. Then `origin` is `:existed`, and `size` is the whole position.
    `filled` is what your order added. It is `nil` when that cannot be told, for example when the sides differ.
    Close only `filled` units, and do not touch the stop of an older position.

`close_all` returns one `CloseResult` per position: `position_id`, `client_request_id`, `attempted`, `command`, `error` and `unknown?`.
It goes on after a refused close. It stops when nobody can tell what became of one; the positions after it have `attempted = false`.
Give it a block to see each result at once. When you stop it, nothing more is sent and the results so far are attached, see [Trading safely](trading_safety.md).
