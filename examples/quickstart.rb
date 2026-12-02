# frozen_string_literal: true

# Reads the account and one price. Sends no orders. Run: ruby examples/quickstart.rb
require_relative "sign_in"

module Quickstart
  def self.run(account)
    summary = account.account_summary
    balance = MetaRPC::TradeLocker.to_decimal(summary.balance)
    equity = MetaRPC::TradeLocker.to_decimal(summary.equity)
    puts "balance #{show(balance)} #{summary.currency}, equity #{show(equity)}"
    quote = MetaRPC::TradeLocker::TradeLockerService.new(account).quote("EURUSD")
    puts "EURUSD #{show(quote.bid)} / #{show(quote.ask)}"
  end

  def self.show(value) = value.nil? ? "not available" : value.to_s("F")
end

SignIn.main { |account| Quickstart.run(account) } if __FILE__ == $PROGRAM_NAME
