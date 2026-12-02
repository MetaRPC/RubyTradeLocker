# frozen_string_literal: true

require_relative "tradelocker_account"
require_relative "tradelocker_service"

module MetaRPC
  module TradeLocker
    # Lets a result be copied to another process with its messages.
    module PortableResult
      def marshal_dump = to_a.map { |value| value.is_a?(Google::Protobuf::MessageExts) ? [:message, value.class, value.class.encode(value)] : value }

      def marshal_load(values)
        values.each_with_index do |value, i|
          self[i] = value.is_a?(Array) && value[0] == :message ? value[1].decode(value[2]) : value
        end
      end
    end
    private_constant :PortableResult

    # What became of one position in close_all.
    #
    # attempted: false means that nothing was sent for it. command: the answer, or nil. error: what went wrong, or nil.
    CloseResult = Struct.new(:position_id, :client_request_id, :attempted, :command, :error) do
      include PortableResult

      # The close was sent and has a final answer.
      def final?
        return false unless attempted
        return %i[COMPLETED REJECTED EXPIRED_BEFORE_DISPATCH].include?(command.state) if command

        error.is_a?(ApiException) && !error.is_a?(TradeOutcomeUnknown)
      end

      # Nobody knows yet whether the position was closed.
      def unknown? = error.is_a?(TradeOutcomeUnknown) || command&.state == :EXECUTION_UNKNOWN
    end

    # What buy_market_and_wait and sell_market_and_wait found.
    #
    # command: the last answer of the trade.
    # position: the position of the trade, or nil. Only the position id of the command makes a position the one of this trade.
    # origin: :new, or :existed when the position was open before and this trade changed it (a netting account).
    # filled: what this trade added in units, or nil when nobody can tell.
    # candidates: without a position id, the positions of the symbol that are new or changed. Another trade may have made them.
    # older: positions of the symbol that were open before and are gone or smaller now.
    # checked: the open positions could be read. error: what went wrong after the trade was sent, or nil.
    MarketResult = Struct.new(:command, :position, :origin, :filled, :candidates, :older, :checked, :error) do
      include PortableResult

      # The id of the position that was found, or nil.
      def position_id = position&.id

      # The real size of the whole position in units, or nil when there is none. Units that were there before are part of it.
      def size = position && TradeLocker.to_decimal(position.quantity)

      # A warning for the user, or nil when a position was found.
      def warning
        return nil if position
        return "The open positions could not be read. A position may be open: check your account." unless checked
        return nil if %i[REJECTED EXPIRED_BEFORE_DISPATCH].include?(command.state)
        return "An older position of this symbol is gone or smaller. Nobody can tell what this order did: check your account." unless older.empty?
        return "Positions of this symbol are new or changed, but the broker named none for this order. Check your account." unless candidates.empty?

        "No position was found (state #{command.state}). One may still be open: check your account."
      end
    end

    # Top layer: one-line trading helpers. Quantities are UNITS, not lots.
    #
    # Every method uses one connection from start to end: the one that was current when the method began.
    class TradeLockerSugar
      include Discreet

      # The service below.
      attr_reader :service

      def initialize(service)
        @service = service.is_a?(TradeLockerAccount) ? TradeLockerService.new(service) : service
      end

      # Without the connection ids.
      def inspect = "#<#{self.class.name} #{service.inspect}>"

      # Buys at market. The answer may say only SUBMITTED: use buy_market_and_wait, or Service#wait_for_result.
      def buy_market(symbol, units, client_request_id: nil)
        service.order(symbol, "buy", "market", units, client_request_id: client_request_id)
      end

      # Sells at market. See buy_market.
      def sell_market(symbol, units, client_request_id: nil)
        service.order(symbol, "sell", "market", units, client_request_id: client_request_id)
      end

      # Buys at market, waits until the command is finished and finds the open position. Returns a MarketResult with its real size.
      # filled is what this trade added, when that can be told. An account that nets positions changes an older position: see origin.
      # Without a position id from the broker there is no position, only candidates: look at warning.
      #
      # A lost answer raises TradeOutcomeUnknown. An error of the service after the answer is in MarketResult#error.
      # When you stop it after the order was sent, the stop goes on: Timeout gives TradeOutcomeUnknown with results = [MarketResult],
      # and Ctrl+C, a signal or exit goes on as it is with trade_outcome (see StoppedTrade).
      def buy_market_and_wait(symbol, units, timeout: 45, client_request_id: nil)
        market_and_wait(symbol, "buy", units, timeout, client_request_id)
      end

      # Sells at market, waits and finds the position. See buy_market_and_wait.
      def sell_market_and_wait(symbol, units, timeout: 45, client_request_id: nil)
        market_and_wait(symbol, "sell", units, timeout, client_request_id)
      end

      # Places a buy limit.
      def buy_limit(symbol, units, price, stop_loss: nil, take_profit: nil, client_request_id: nil)
        service.order(symbol, "buy", "limit", units, price: price, stop_loss: stop_loss, take_profit: take_profit, client_request_id: client_request_id)
      end

      # Places a sell limit.
      def sell_limit(symbol, units, price, stop_loss: nil, take_profit: nil, client_request_id: nil)
        service.order(symbol, "sell", "limit", units, price: price, stop_loss: stop_loss, take_profit: take_profit, client_request_id: client_request_id)
      end

      # Places a buy stop.
      def buy_stop(symbol, units, price, stop_loss: nil, take_profit: nil, client_request_id: nil)
        service.order(symbol, "buy", "stop", units, price: price, stop_loss: stop_loss, take_profit: take_profit, client_request_id: client_request_id)
      end

      # Places a sell stop.
      def sell_stop(symbol, units, price, stop_loss: nil, take_profit: nil, client_request_id: nil)
        service.order(symbol, "sell", "stop", units, price: price, stop_loss: stop_loss, take_profit: take_profit, client_request_id: client_request_id)
      end

      # Sets the stop loss and/or take profit of a position. A value left out is not changed.
      def protect(position_id, stop_loss: nil, take_profit: nil, client_request_id: nil)
        raise ArgumentError, "give a stop_loss or a take_profit" if stop_loss.nil? && take_profit.nil?

        service.account.position_modify(PB::ModifyPositionRequest.new(
          client_request_id: client_request_id.to_s, position_id: checked(position_id), stop_loss: change(stop_loss), take_profit: change(take_profit)
        ))
      end

      # Removes the stop loss and/or the take profit of a position.
      def clear_protection(position_id, stop_loss: true, take_profit: true, client_request_id: nil)
        raise ArgumentError, "nothing to clear" unless stop_loss || take_profit

        service.account.position_modify(PB::ModifyPositionRequest.new(
          client_request_id: client_request_id.to_s, position_id: checked(position_id), stop_loss: stop_loss ? cleared : nil, take_profit: take_profit ? cleared : nil
        ))
      end

      # Closes a position, or part of it. Without units it first reads the size of the position and then closes all of it.
      # nil is refused as units, so a size that nobody knows can never mean "everything".
      # It raises an ApiException with the code POSITION_NOT_FOUND, and sends nothing, when there is no such position.
      def close(position_id, units = :all, client_request_id: nil)
        checked(position_id)
        used = service.account.lease
        request_id = service.account.class.request_id(client_request_id)
        quantity = units == :all ? size_of(position_id, used) : positive(units)
        send_close(position_id, quantity, request_id, used)
      rescue ApiException => e
        e.client_request_id ||= request_id
        raise
      end

      # Closes every open position (of one symbol when given), one after another. Returns one CloseResult per position and yields it
      # as soon as it is known.
      #
      # It goes on after a refused close. It stops when nobody can tell what became of a close; the positions after it then have
      # attempted = false. Check the state of every command: COMPLETED means "processing finished", so read the positions again.
      #
      # When you stop it, the stop goes on and nothing more is sent: Timeout gives TradeOutcomeUnknown with results, and Ctrl+C, a
      # signal or exit goes on as it is with trade_outcome.results (see StoppedTrade).
      def close_all(symbol = nil)
        used = service.account.lease
        positions = service.positions(symbol, connection_id: used)
        results = positions.map { |position| CloseResult.new(position.id, nil, false, nil, nil) }
        stopped = own_code = false
        outcome = -> { stopped_close(results, used) unless own_code && results.select(&:attempted).all?(&:final?) }
        Watched.run(outcome, -> { own_code }) do
          results.zip(positions) do |result, position|
            close_one(result, position, used) unless stopped
            stopped ||= result.unknown?
            own_code = true
            yield result if block_given?
            own_code = false
          end
          results
        end
      rescue TradeOutcomeUnknown => e
        e.results ||= results
        raise
      end

      private

      def market_and_wait(symbol, side, units, timeout, client_request_id)
        account = service.account
        account.class.seconds(timeout, "timeout", 0..3600)
        used = account.lease
        request_id = account.class.request_id(client_request_id)
        before = account.opened_orders(connection_id: used).positions.to_h { |p| [p.id, p] }
        symbol_id = service.symbol(symbol, connection_id: used).id
        result = MarketResult.new(nil, nil, nil, nil, [], [], false, nil)
        outcome = -> { stopped_order(result, request_id, used) }
        Watched.run(outcome) do
          result.command = service.order(symbol, side, "market", units, client_request_id: request_id, connection_id: used)
          begin
            result.command = service.wait_for_result(result.command, timeout: timeout, connection_id: used)
          rescue ApiException => e
            result.error = e
          end
          find_position(result, before, symbol_id, side, units, used)
          result
        end
      end

      def stopped_order(result, request_id, used)
        return nil if service.account.sent_trade("OrderSend", request_id, used.id).nil?

        TradeOutcomeUnknown.new("OrderSend", request_id, GRPC::Core::StatusCodes::CANCELLED, used.id, by_caller: true)
                           .tap { |lost| lost.results = [result] if result.command }
      end

      def stopped_close(results, used)
        sent = results.select(&:attempted)
        return nil if sent.empty?

        unclear = sent.reverse.find { |result| !result.final? } || sent.last
        TradeOutcomeUnknown.new("PositionClose", unclear.client_request_id, GRPC::Core::StatusCodes::CANCELLED, used.id, by_caller: true)
                           .tap { |lost| lost.results = results }
      end

      # The position list may come a moment after the command. All tries together take 10 seconds at most.
      def find_position(result, before, symbol_id, side, units, used)
        return result.checked = true if %i[REJECTED EXPIRED_BEFORE_DISPATCH].include?(result.command.state)

        stop_at = now + 10
        8.times do |attempt|
          sleep(0.5) if attempt.positive?
          left = stop_at - now
          break if left <= 0

          begin
            positions = service.account.opened_orders(connection_id: used, timeout: [left, 0.5].max).positions.to_a
          rescue ApiException => e
            result.error ||= e
            next
          end
          result.checked = true
          compare(result, positions.select { |p| p.symbol_id == symbol_id }, before.values.select { |p| p.symbol_id == symbol_id })
          break if result.position
          break if named_position(result.command).nil? && !(result.candidates + result.older).empty?
        end
        tell_origin(result, before[result.position.id], side, units) if result.position
      end

      # The only proof that a position belongs to the order. Size and side prove nothing: another trade can have the same.
      def named_position(command)
        [command.position_id, command.confirmed_position&.id].find { |id| !id.to_s.empty? }
      end

      def compare(result, positions, older)
        named = named_position(result.command)
        result.position = named && positions.find { |p| p.id == named }
        result.older = older.select { |old| smaller?(positions.find { |p| p.id == old.id }, old) }
        changed = positions.reject { |p| older.any? { |old| old.id == p.id && same_size?(old, p) } }
        result.candidates = result.position ? [] : changed.reject { |p| result.older.any? { |old| old.id == p.id } }
      end

      def same_size?(old, position) = old.side == position.side && old.quantity&.value == position.quantity&.value

      def smaller?(position, old)
        return true if position.nil? || position.side != old.side

        size, was = [position, old].map { |p| TradeLocker.to_decimal(p.quantity) }
        !size.nil? && !was.nil? && size < was
      end

      # What this trade added can be told only when the position is, and was, on the side of the trade, and when it is not more than
      # what was ordered: the rest would be from another trade.
      def tell_origin(result, older, side, units)
        result.origin = older.nil? ? :new : :existed
        return if result.size.nil? || result.position.side != side || (older && older.side != side)

        was = older.nil? ? 0 : TradeLocker.to_decimal(older.quantity)
        result.filled = result.size - was unless was.nil? || !(result.size - was).between?(0, units)
      end

      def close_one(result, position, used)
        result.client_request_id = service.account.class.request_id
        result.command = send_close(position.id, whole(position), result.client_request_id, used)
      rescue ApiException => e
        result.error = e
        raise if e.is_a?(TradeOutcomeUnknown) && e.by_caller?
      rescue StoppedTrade => e
        result.error = e.trade_outcome
        raise
      ensure
        result.attempted = !service.account.sent_trade("PositionClose", result.client_request_id, used.id).nil?
      end

      def now = Process.clock_gettime(Process::CLOCK_MONOTONIC)

      def size_of(position_id, connection_id)
        position = service.positions(connection_id: connection_id).find { |p| p.id == position_id }
        raise ApiException.new("POSITION_NOT_FOUND", "POSITION_NOT_FOUND: #{position_id}", GRPC::Core::StatusCodes::NOT_FOUND, reason: true) if position.nil?

        whole(position)
      end

      # The quantity text of the service as it is.
      def whole(position)
        quantity = position.quantity
        return quantity unless quantity.nil? || quantity.value.empty?

        raise ApiException.new("POSITION_QUANTITY_MISSING", "POSITION_QUANTITY_MISSING: #{position.id}", GRPC::Core::StatusCodes::FAILED_PRECONDITION, reason: true)
      end

      def send_close(position_id, quantity, request_id, connection_id)
        request = PB::ClosePositionRequest.new(client_request_id: request_id, position_id: position_id, quantity: quantity)
        service.account.position_close(request, connection_id: connection_id)
      end

      def checked(position_id)
        raise ArgumentError, "position_id must be a text that is not empty" unless position_id.is_a?(String) && !position_id.empty?

        position_id
      end

      def positive(number)
        value = TradeLocker.dec(number)
        raise ArgumentError, "prices and quantities must be more than zero" unless number.positive?

        value
      end

      def change(price) = price.nil? ? nil : PB::ProtectionChange.new(value: positive(price))

      def cleared = PB::ProtectionChange.new(clear: true)
    end
  end
end
