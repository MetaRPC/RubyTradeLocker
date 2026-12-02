# frozen_string_literal: true

# Opens the smallest EURUSD position on a DEMO account, protects it and closes it. Run: ruby examples/trading.rb
#
# Ctrl+C before the buy: nothing is bought. After the buy: it tries once to close. Either way it disconnects.
# A closed output, or on Linux and macOS a closed terminal, does not stop that. Closing the window on Windows ends Ruby at once.
require_relative "sign_in"

class Trading
  SDK = MetaRPC::TradeLocker
  STATES = {
    ACCEPTED: "the service has it", DISPATCHING: "it is being sent to the broker", SUBMITTED: "the broker has it, the result is not known yet",
    COMPLETED: "processing finished (read the position to see how much was filled)", REJECTED: "refused",
    EXPIRED_BEFORE_DISPATCH: "never sent to the broker", EXECUTION_UNKNOWN: "nobody knows, check your positions"
  }.freeze

  def self.run(account) = new(account).run

  def initialize(account)
    @service = SDK::TradeLockerService.new(account)
    @sugar = SDK::TradeLockerSugar.new(@service)
    @may_be_open = false   # a position of this program may exist
    @position_id = nil
    @units = nil           # what this order bought, when that is known
    @closing = nil         # the thread that closes the position, once it was started
    @answered = false      # the close was answered
  end

  def run
    instrument = @service.symbol("EURUSD")
    unless @service.positions("EURUSD").empty?
      tell "There is a EURUSD position already. Nothing was bought: on some accounts a new order would change that position."
      return
    end
    buy(instrument)
    return unless @position_id

    protect(instrument)
    close
  rescue SDK::ApiException => e
    tell "#{e.code}: #{e.message}"
    settle_lost(e) if e.is_a?(SDK::TradeOutcomeUnknown)
  ensure
    finish
  end

  private

  def buy(instrument)
    @ordered = SDK.to_decimal(instrument.min_quantity) || 1000
    @may_be_open = true
    result = @sugar.buy_market_and_wait("EURUSD", @ordered)
    @may_be_open = false if %i[REJECTED EXPIRED_BEFORE_DISPATCH].include?(result.command.state)
    if result.origin == :new
      @position_id = result.position_id
      @units = result.filled
    end
    say("buy", result.command)
    if result.position.nil?
      tell "No position was found. #{result.warning}"
    elsif result.origin != :new
      tell "The order changed an older position. It is left alone."
    else
      tell "position #{@position_id} has #{result.size.to_s('F')} units"
    end
  rescue Exception => e # rubocop:disable Lint/RescueException
    # Stopped or refused before the order was sent: there is nothing to close.
    @may_be_open = false if result.nil? && !e.is_a?(SDK::StoppedTrade) && !e.is_a?(SDK::TradeOutcomeUnknown)
    raise
  end

  # A stop loss 10 % below the price. When it is refused, the position is still closed.
  def protect(instrument)
    bid = @service.quote(instrument.name).bid
    return tell("no price, so no stop loss was set") if bid.nil?

    say("protect", @service.wait_for_result(@sugar.protect(@position_id, stop_loss: (bid * BigDecimal("0.9")).round(instrument.digits))))
  rescue SDK::ApiException => e
    tell "protect: #{e.code}. Closing the position."
  end

  # Closes the position and waits until that is done.
  def close
    error = start_close.value
    raise error if error
  end

  # Sent once and never again, also when nobody knows what became of it. It runs on a thread of its own, so a stop of the program
  # does not cancel it while it waits behind another trade.
  def start_close
    @closing ||= Thread.new do
      command = @units ? @sugar.close(@position_id, @units) : @sugar.close(@position_id)
      @answered = true
      confirm(@service.wait_for_result(command))
      nil
    rescue StandardError => e
      @answered = true
      e
    end
  end

  def confirm(command)
    say("close", command)
    return unless %i[COMPLETED SUBMITTED].include?(command.state)

    10.times do
      break @may_be_open = false if @service.positions.none? { |position| position.id == @position_id }

      sleep(0.5)
    end
    tell "The position is closed." unless @may_be_open
  end

  # The answer was lost. Ask what happened. Never send the order again blindly.
  def settle_lost(lost)
    found = @service.resolve_outcome(lost, timeout: 15)
    tell "outcome of #{lost.operation}: #{found ? found.state : 'no record'}"
    own_position(found) if lost.operation == "OrderSend" && found && !found.position_id.empty?
  rescue SDK::ApiException => e
    tell "outcome of #{lost.operation}: #{e.code}"
  end

  # Only the position the command itself names is ours. Any other one is left alone.
  def own_position(command)
    position = @service.positions("EURUSD").find { |p| p.id == command.position_id }
    return if position.nil?

    @position_id = position.id
    @units = [SDK.to_decimal(position.quantity), @ordered].min
  end

  # Runs on every way out, also after a stop: the warning first, then try once to close. SignIn disconnects only after that.
  def finish
    stop = $! if $!.is_a?(SignalException) # rubocop:disable Style/SpecialGlobalVars
    if stop && @may_be_open
      tell "WARNING: stopping. #{@position_id ? "Position #{@position_id}" : 'A position'} and the connection stay open if the program is ended now."
    end
    SignIn.undisturbed { finish_close(stop) } if @may_be_open && @position_id
  ensure
    tell "WARNING: #{@position_id ? "position #{@position_id}" : 'a position'} may still be open. Check your account." if @may_be_open
  end

  # After Ctrl+C there is time. After a normal stop (TERM) or a closed terminal (HUP) there is not: the connection is closed when the
  # close was answered, or 2 seconds after it was sent. Never at the same time: a disconnect can overtake a close that waits behind
  # another trade, and the service then refuses the close.
  def finish_close(stop)
    start_close
    if stop && SignIn.in_a_hurry?(stop)
      40.times { @answered ? break : sleep(0.05) }
      @closing.join(0.5) if @answered
    else
      @closing.join(60)
    end
    error = @closing.alive? ? nil : @closing.value
    tell "close: #{error.is_a?(SDK::ApiException) ? error.code : error.class}" if error
  end

  def tell(text) = SignIn.say(text)

  def say(what, command)
    tell "#{what}: #{command.state}, #{STATES.fetch(command.state, 'a state this version does not know')} #{command.error_code}".strip
  end
end

SignIn.main { |account| Trading.run(account) } if __FILE__ == $PROGRAM_NAME
