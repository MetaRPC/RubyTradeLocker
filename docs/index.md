# RubyTradeLocker

Ruby SDK for the MetaRPC TradeLocker API. It reads accounts, streams prices and trades over gRPC, so you run no trading terminal.

!!! warning "Demo accounts only for now"
    The production service currently accepts TradeLocker demo accounts, not live ones.

!!! warning "An open connection costs money"
    You pay for a connection until you call `disconnect`. One hour is the minimum. Closing the program does not stop it.

The endpoint is `tl.mrpc.pro:443` (gRPC over TLS).

| Page | What you find there |
| :-- | :-- |
| [Getting started](getting_started.md) | install, sign in, first read |
| [TradeLockerAccount](account.md) | one method per API call |
| [TradeLockerService](service.md) | `BigDecimal` values and symbol names |
| [TradeLockerSugar](sugar.md) | one-line trading |
| [Trading safely](trading_safety.md) | what to do when an answer is lost |
| [Streaming](streaming.md) | live prices, positions and account figures |
| [Errors](errors.md) | `ApiException` and its codes |
