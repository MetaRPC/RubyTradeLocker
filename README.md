# RubyTradeLocker SDK: Ruby SDK for the MetaRPC TradeLocker API

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

Read accounts, stream prices and trade on TradeLocker from Ruby. You talk to the MetaRPC cloud over gRPC, so you run no trading terminal.

> **Demo accounts only for now.** The production service currently accepts TradeLocker demo accounts, not live ones.

## Install

Ruby 3.2 or newer. Add it to your `Gemfile` from this repository:

```ruby
source "https://rubygems.org"
gem "metarpc_tradelocker", git: "https://github.com/MetaRPC/RubyTradeLocker.git"
gem "grpc", "~> 1.84.1" # on Windows: the last version that needs no C++ compiler
```

```bash
bundle install
```

## Quick start

> **An open connection costs money** until you call `disconnect`. One hour is the minimum. Closing the program does not stop it.

Save this as `quick_start.rb` and run it with `bundle exec ruby quick_start.rb`:

```ruby
require "metarpc_tradelocker"

# Get your API key at https://mrpc.pro/my
account = MetaRPC::TradeLocker::TradeLockerAccount.new(ENV.fetch("MRPC_API_KEY", nil))
begin
  account.authenticate_with_password(ENV.fetch("TRADELOCKER_EMAIL"), ENV.fetch("TRADELOCKER_PASSWORD"), ENV.fetch("TRADELOCKER_SERVER"))

  # Show the accounts and let the user choose one
  account.accounts.each { |a| puts "#{a.account_number} #{a.name} #{a.currency} #{a.live ? 'live' : 'demo'}" }
  print "Account number to use: "
  wanted = $stdin.gets.to_s.strip
  chosen = account.accounts.find { |a| a.account_number == wanted && !a.live }
  abort "That is not one of the demo accounts." if chosen.nil?

  account.connect(chosen.account_id)
  summary = account.account_summary
  puts "#{MetaRPC::TradeLocker.to_decimal(summary.balance)&.to_s('F') || 'balance not available'} #{summary.currency}"
rescue Interrupt
  warn "Stopped."
ensure
  failed = account.disconnect_all # stops the cost
  warn "#{failed.size} connection(s) may still be open and cost money" unless failed.empty?
  account.close
end
```

Ruby runs the `ensure` part also after Ctrl+C, a normal stop (SIGTERM) and, on Linux and macOS, a closed terminal (SIGHUP).
So the connection is closed. A second Ctrl+C does not cut off `disconnect_all`.

> **Nothing runs after a hard kill, and on Windows also not when you close the window.** Windows then ends Ruby at once:
> a position and the connection stay open, and the connection costs money. Stop with Ctrl+C.

Keep passwords and keys out of your source files.

## Examples

```bash
git clone https://github.com/MetaRPC/RubyTradeLocker.git
cd RubyTradeLocker
bundle install
bundle exec ruby examples/quickstart.rb
```

| File | What it does |
| :-- | :-- |
| [quickstart.rb](examples/quickstart.rb) | reads the account and one price |
| [streaming.rb](examples/streaming.rb) | prints live prices for 30 seconds |
| [low_level.rb](examples/low_level.rb) | raw requests and replies |
| [trading.rb](examples/trading.rb) | opens, protects and closes a small position |

They let you choose a demo account, refuse live ones and always disconnect.
**Ctrl+C in `trading.rb`:** before the buy, nothing is bought. After the buy, it tries once to close the position, then disconnects.
After a normal stop (SIGTERM) or a closed terminal (SIGHUP) there is little time: it warns first, sends the close,
and disconnects when the close is answered or after 2 seconds.
If a position or a connection may be left open, it prints a `WARNING`. A closed output (`| head`) does not stop that. They read `MRPC_API_KEY` and
`TRADELOCKER_EMAIL`, `TRADELOCKER_PASSWORD`, `TRADELOCKER_SERVER`.

## Three layers

| Class | Use it for |
| :-- | :-- |
| `TradeLockerAccount` | every API call, one method each |
| `TradeLockerService` | `BigDecimal` values and symbol names |
| `TradeLockerSugar` | one-line trading: `buy_market_and_wait`, `protect`, `close`, `close_all` |

## Good to know

- **Quantities are units, not lots.** One standard lot of EURUSD is 100000 units.
- **A missing value means "not available", never zero.** `to_decimal` then returns `nil`.
- **Use `BigDecimal` or `Integer` for numbers.** A `Float` is refused.
- **A trading call is sent exactly once.** If its answer is lost you get `TradeOutcomeUnknown`. Call `resolve_outcome` and check your positions. Do not send the order again blindly.
- **The first answer is often only `SUBMITTED`, without a position id.** Use `buy_market_and_wait` or `wait_for_result`.
- **`COMPLETED` means "processing finished", not "fully filled".** Read the position to see its real size.
- A refused trade is not an error: it comes back as a command with the state `:REJECTED` and an `error_code`.
- **One call uses one connection from start to end.** Connecting another account meanwhile never moves a running call or stream.
- Connecting again does not close the earlier connection. `connection_ids` lists the open ones, `disconnect_all` closes them.
- **Stopping wins.** A `Timeout` during a trade gives `TradeOutcomeUnknown`. Ctrl+C, a signal and `exit` go on as they are, and their `trade_outcome` names the trade. See [docs/trading_safety.md](docs/trading_safety.md).
- **Some accounts net positions:** an order changes an older position. `buy_market_and_wait` tells you (`origin`), and `filled` is what your order added.
- Only a position the broker names for your order is yours. Without that id you get `candidates` and a `warning`, never a guess.
- A slow loop gets the newest list and the newest price of each symbol, not old ones.
- TradeLocker `history` normally returns only the current broker session. Check `coverage`.
- Reads are retried up to twice when the service is briefly unavailable. Streams reconnect by themselves, also when the link dies silently.
- `on_trade` repeats the full list even when nothing changed. Compare it with the previous list.
- **Without a key you use a trial:** about 15 minutes, 3 connections per sign-in, ids chosen by the service. Never trade unattended with it.
- Plain `http://` is accepted for `localhost`, `127.0.0.1` and `[::1]` only.
- Errors are `ApiException`. Its `code` holds a stable reason such as `TERMINAL_INSTANCE_NOT_FOUND`.

More in [docs](docs/index.md).

## Tests

```bash
bundle install
bundle exec ruby test/all.rb
```

The tests use a fake service inside the test process. They send nothing to the network.

## Links

- REST console: https://tl.mrpc.pro/apiui
- Portal and API keys: https://mrpc.pro/my

## License

[MIT](LICENSE)
