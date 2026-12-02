# Getting started

## Install

Ruby 3.2 or newer. Add it to your `Gemfile` from the repository:

```ruby
source "https://rubygems.org"
gem "metarpc_tradelocker", git: "https://github.com/MetaRPC/RubyTradeLocker.git"
gem "grpc", "~> 1.84.1" # on Windows: the last version that needs no C++ compiler
```

```bash
bundle install
```

## API key

Get a key at [mrpc.pro/my](https://mrpc.pro/my). Pass it to the constructor, or set the environment variable `MRPC_API_KEY`.
Without a key the SDK sends `TRIAL`, and `account.trial?` is true.

!!! note "Trial"
    A trial connection lasts about 15 minutes. One sign-in can open 3 connections. The service chooses the connection ids, so your own id is ignored.
    Whoever knows a trial connection id can use it: do not log it. Never trade unattended with a trial.
    A misspelled `MRPC_API_KEY` name also gives you a trial.

## Sign in

```ruby
account = MetaRPC::TradeLocker::TradeLockerAccount.new
account.authenticate_with_password(email, password, server)
```

The password is sent once and the SDK does not keep it.

## Choose an account and connect

`account.accounts` lists the accounts of this sign-in. Show them and let the user choose one.

```ruby
account.accounts.each { |a| puts "#{a.account_number} #{a.name} #{a.live ? 'live' : 'demo'}" }
wanted = $stdin.gets.to_s.strip
chosen = account.accounts.find { |a| a.account_number == wanted && !a.live }
abort "That is not one of the demo accounts." if chosen.nil?
account.connect(chosen.account_id)
```

`connect` fills `account.id`, the connection id. Every later call sends it. Keep it private.
Pass your own GUID as `id:` to the constructor to use the same connection id on every run (one account per id).
Upper case and a form without dashes are the same id. After a restart `disconnect_all` closes it as soon as any call or stream used it.

Connecting again opens another connection and does not close the earlier one. `account.connection_ids` lists all of them.

`connect` and the sign-in calls are never repeated by the SDK. If the answer of `connect` is lost, call it again with the same account:
the SDK chose the id itself, so the same connection is opened and not a second one.
The tried id stays in `connection_ids`, because that connection may be open. The exception has it as `connection_id`.

If you use your own id again for **another** account, operations and streams that began before end with `CONNECTION_REPLACED`.
The same happens while that `connect` is on its way, and after its answer was lost, until `connect`, `connect_by_token` or `disconnect` worked.
After a `fork`, make a new account object in the new process.

## First read

```ruby
summary = account.account_summary
puts MetaRPC::TradeLocker.to_decimal(summary.balance)&.to_s("F"), summary.currency
```

## Always disconnect

```ruby
begin
  # your work
ensure
  failed = account.disconnect_all
  warn "#{failed.size} connection(s) may still be open and cost money" unless failed.empty?
  account.close
end
```

`disconnect_all` tries every connection at the same time, goes on after an error, and returns the ids that could not be closed.
It also closes the current connection when you only took it over with `connect_by_token` or your own id.
Ruby runs `ensure` also after Ctrl+C, a normal stop (SIGTERM) and, on Linux and macOS, a closed terminal (SIGHUP).
It does not run after a hard kill. **On Windows it also does not run when you close the window**: stop with Ctrl+C.
`disconnect` and `disconnect_all` take about 10 seconds at most (15 after an unclear `connect`). A `Timeout`, `Thread#raise` or a second Ctrl+C does not cut them off.

A stop during `connect` ends only the waiting. The `connect` itself goes on in the background (`call_timeout` at most), and `disconnect` waits for it.
After an unclear `connect`, "not found" counts as closed only when it stays like that for 5 seconds.

`disconnect` closes the connection and stops its cost. Open positions and orders stay at the broker.
`close` only closes the network channel and ends the streams. The connection goes on and costs money.

## Server address

Plain `http://` is accepted for `localhost`, `127.0.0.1` and `[::1]` only, so a key or password never travels unencrypted.
Redirects are never followed.
