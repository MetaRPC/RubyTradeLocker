# frozen_string_literal: true

# Opens the smallest EURUSD position on a DEMO account, protects it and closes it. Run: ruby examples/trading.rb
require_relative "sign_in"

module Trading
  STATES = {
    ACCEPTED: "the service has it", DISPATCHING: "it is being sent to the broker", SUBMITTED: "the broker has it, the result is not known yet",
    COMPLETED: "processing finished (read the position to see how much was filled)", REJECTED: "refused",
    EXPIRED_BEFORE_DISPATCH: "never sent to the broker", EXECUTION_UNKNOWN: "nobody knows, check your positions"
  }.freeze

  def self.run(account)
    service = MetaRPC::TradeLocker::TradeLockerService.new(account)
    sugar = MetaRPC::TradeLocker::TradeLockerSugar.new(service)
    instrument = service.symbol("EURUSD")
    units = MetaRPC::TradeLocker.to_decimal(instrument.min_quantity) || 1000

    result = sugar.buy_market_and_wait("EURUSD", units)
    say("buy", result.command)
    if result.position.nil?
      puts "WARNING: no position was found. #{result.warning || 'The order was refused.'}"
      return
    end
    puts "position #{result.position_id} has #{result.size.to_s('F')} units"
    protect(service, sugar, instrument, result.position_id)
    close(service, sugar, result.position_id)
  rescue MetaRPC::TradeLocker::TradeOutcomeUnknown => e
    # The answer was lost. Ask what happened. Never send the order again blindly.
    found = service.resolve_outcome(e)
    puts "WARNING: outcome of #{e.operation}: #{found ? found.state : 'no record'}. Check your open positions."
  end

  # A stop loss 10 % below the price.
  def self.protect(service, sugar, instrument, position_id)
    bid = service.quote(instrument.name).bid
    return puts("no price, so no stop loss was set") if bid.nil?

    say("protect", service.wait_for_result(sugar.protect(position_id, stop_loss: (bid * BigDecimal("0.9")).round(instrument.digits))))
  end

  def self.close(service, sugar, position_id)
    say("close", service.wait_for_result(sugar.close(position_id)))
    open = service.positions.any? { |position| position.id == position_id }
    puts(open ? "WARNING: the position is still open. Check your account." : "The position is closed.")
  end

  def self.say(what, command)
    puts "#{what}: #{command.state}, #{STATES.fetch(command.state, 'a state this version does not know')} #{command.error_code}".strip
  end
end

SignIn.main { |account| Trading.run(account) } if __FILE__ == $PROGRAM_NAME
