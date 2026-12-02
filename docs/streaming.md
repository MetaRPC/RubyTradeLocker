# Streaming

With a block, the stream is read at once. `break` ends it:

```ruby
account.on_quotes([symbol.id]) do |event|
  puts MetaRPC::TradeLocker.to_decimal(event.quote&.bid)&.to_s("F")
end
```

Without a block you get an `EventStream`. It is `Enumerable`, and `cancel` stops it from any thread:

```ruby
stream = account.on_account(on_reconnect: ->(r) { warn "#{r.stream}: #{r.code}" })
reader = Thread.new { stream.each { |event| puts event.sequence } }
sleep 10
stream.cancel # the loop ends normally
reader.join
```

* `on_quotes(symbol_ids)`: prices
* `on_trade`: positions and orders; every event is the full list
* `on_account`: account figures, at least once a second

`on_trade` sends the full list on every change and also repeats it while nothing changes. Compare it with the previous list to find changes.

## Reconnecting

A stream opens again by itself:

* after a short outage or a broken link, also one that died silently (a ping every 20 seconds, 10 seconds for the answer)
* when the service ends it normally, which happens on every update (code `STREAM_ENDED`)
* when nothing arrived for 45 seconds (code `STREAM_SILENT`)
* after a rate limit and when the service asks to subscribe again

It waits 0.5 seconds at first and 10 seconds at most. Event sequence numbers then start again.
Only your own `cancel` (or leaving the loop) and any other error, raised as `ApiException`, end the stream.

`on_reconnect`, when you give it, is called first with `stream` (`OnQuotes`, `OnTrade` or `OnAccount`), `code` and `error`.
It runs on the thread that reads the stream. An error in it is ignored.

A stream stays on the connection that was current when you made it, also after you connect another account.

If you read a stream with an external enumerator (`stream.each.next`), call `cancel` when you are done.

`account.close` ends all streams of the account.

## Slow loops

When your loop is slower than the stream, you get the newest position list, the newest account figures and the newest price of each symbol.
Older ones are left out, so sequence numbers can skip. `event.timestamp_ms` is the time of an event.

## Ctrl+C

`cancel` also works in a signal handler:

```ruby
Signal.trap("INT") { stream.cancel }
stream.each { |event| puts event.sequence }
```

Other methods of the account use a mutex, which Ruby does not allow in a handler. Start a thread there: `Thread.new { account.disconnect_all }`.
