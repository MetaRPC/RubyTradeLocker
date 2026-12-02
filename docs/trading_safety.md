# Trading safely

The five trading calls are `order_send`, `order_cancel`, `order_modify`, `position_close` and `position_modify`.
**The SDK sends each of them exactly once.** Sending an order twice could open two positions.

## Step by step

1. Send the trade.
2. Wait for the result with `wait_for_result`. The first answer is often only `SUBMITTED`, without a position id.
3. Find the position and read its real size.
4. Protect it, then close it when you are done. Wait for the result of both.

`buy_market_and_wait` does the first three steps. The example `examples/trading.rb` does all of them.

!!! warning "No position found"
    If no position is found, one may still be open. Check your account before you send anything else.

## Command states

A refused trade is not an exception. It comes back as a command with the state `:REJECTED`.

| State | Meaning |
| :-- | :-- |
| `:ACCEPTED` | the service has the command |
| `:DISPATCHING` | it is being sent to the broker |
| `:SUBMITTED` | the broker has it; the result is not known yet. A resting limit or stop order stays here |
| `:COMPLETED` | processing finished. **It does not mean fully filled**: the order can be partly filled or cancelled |
| `:REJECTED` | refused, see `error_code` |
| `:EXPIRED_BEFORE_DISPATCH` | never sent to the broker |
| `:EXECUTION_UNKNOWN` | nobody knows; neither success nor failure. Check the open positions |

Only `:COMPLETED`, `:REJECTED` and `:EXPIRED_BEFORE_DISPATCH` are final.
`wait_for_result` waits up to 45 seconds and then returns the last command it saw. Read its state.

## When the answer is lost

The network can fail after the order was sent. Then nobody knows yet whether it was executed. The SDK raises `TradeOutcomeUnknown`:

```ruby
begin
  command = sugar.buy_market("EURUSD", 1000)
rescue MetaRPC::TradeLocker::TradeOutcomeUnknown => lost
  command = service.resolve_outcome(lost) # only reads, never sends the order again
  puts "no record: check the open positions before you decide anything" if command.nil?
end
```

`lost.operation`, `lost.client_request_id` and `lost.connection_id` name the trade. `lost.cause` is the error behind it.

`resolve_outcome` asks on the connection that sent the trade, also when the account connected somewhere else since.
`nil` means that the service has no record of it on that connection. **That does not prove that nothing happened.** Check the positions.
If the service cannot be asked in time, it raises the same `TradeOutcomeUnknown` again.
It also takes a `Command` in the state `:EXECUTION_UNKNOWN`.

You get `TradeOutcomeUnknown`:

* after the statuses `UNAVAILABLE`, `DEADLINE_EXCEEDED`, `UNKNOWN`, `INTERNAL`, `CANCELLED` and `DATA_LOSS`
* when the service answers without a command
* when a broken link or a proxy answered instead of the service, whatever the status is
* when `Timeout.timeout` or an error from another thread (`Thread#raise`) ends the call while the order is on its way,
  so you see it instead of `Timeout::Error`. `lost.by_caller?` is then true
* when that happens in `close_all` or `buy_market_and_wait` after a trade was sent. `lost.results` holds what they knew
* when you close the account object while such a helper is running

`close_all` names the close that has no final answer. All results so far are in `lost.results`.

## Stopping a program

Ctrl+C, a signal, `exit` and other stops are never turned into an ordinary result. They go on as they are,
so a loop with `rescue => e` really ends and no more trades are sent. When a trade was on its way, the stop tells you which one:

```ruby
begin
  loop { sugar.buy_market_and_wait("EURUSD", 1000) }
rescue MetaRPC::TradeLocker::StoppedTrade => stop # an Interrupt, SystemExit or signal that came during a trade
  lost = stop.trade_outcome
  puts "#{lost.operation} #{lost.client_request_id} may have been executed", lost.results.inspect
  raise
end
```

`Thread#kill` ends a thread without any error, so nothing can be told then.
Set `client_request_id` yourself when you want to look a trade up in every case.

Never send a close again when you do not know what became of it. Read the positions first.

Do not disconnect at the same time as you close. The disconnect can overtake a close that waits behind another trade.
The service then refuses the close, and the position stays open. Wait for the answer of the close first, or 2 seconds when there is no time.

## Request ids

Every trade carries a `client_request_id` of 8 to 100 characters (`A-Z a-z 0-9 _ -`). The SDK makes one when you give none.
Every `ApiException` of a trading call has it too.
