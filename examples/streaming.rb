# frozen_string_literal: true

# Prints live EURUSD prices for 30 seconds, or until Ctrl+C. Sends no orders. Run: ruby examples/streaming.rb
require_relative "sign_in"

module Streaming
  def self.run(account, seconds: 30)
    symbol = MetaRPC::TradeLocker::TradeLockerService.new(account).symbol("EURUSD")
    stream = account.on_quotes(symbol.id, on_reconnect: ->(r) { puts "#{r.stream}: reconnecting after #{r.code}" })
    timer = Thread.new do
      sleep(seconds)
      stream.cancel # safe from any thread; the loop below then ends
    end
    stream.each do |event|
      next if event.quote.nil?

      puts "#{show(event.quote.bid)} / #{show(event.quote.ask)}"
    end
    puts "stream ended"
  ensure
    timer&.kill
  end

  def self.show(value)
    MetaRPC::TradeLocker.to_decimal(value)&.to_s("F") || "not available"
  end
end

SignIn.main { |account| Streaming.run(account) } if __FILE__ == $PROGRAM_NAME
