# frozen_string_literal: true

# Raw requests and replies, without the service layer. Sends no orders. Run: ruby examples/low_level.rb
require_relative "sign_in"

module LowLevel
  PB = MetaRPC::TradeLocker::PB
  DAY_MS = 24 * 60 * 60 * 1000

  def self.run(account)
    capabilities = account.get_capabilities
    puts "#{capabilities.provider}: order types #{capabilities.order_types.to_a.join(', ')}"
    now = (Time.now.to_f * 1000).to_i
    symbols = account.symbols.instruments
    puts "#{symbols.size} instruments"
    bars = account.bars(PB::BarsRequest.new(symbol_id: symbols[0].id, period: "H1", from_ms: now - DAY_MS, to_ms: now, limit: 10))
    puts "#{bars.bars.size} bars of #{symbols[0].name}"
    deals = account.history(PB::HistoryRequest.new(from_ms: now - (7 * DAY_MS), to_ms: now, limit: 100))
    puts "#{deals.deals.size} deals in the last 7 days"
    account.journal.entries.each { |entry| puts "#{entry.timestamp_ms} #{entry.kind} #{entry.message}" }
  end
end

SignIn.main { |account| LowLevel.run(account) } if __FILE__ == $PROGRAM_NAME
