# frozen_string_literal: true

require_relative "tradelocker_account"
require_relative "tradelocker_service"

module MetaRPC
  module TradeLocker
    # What became of one position in close_all.
    #
    # attempted: false means that nothing was sent for it. command: the answer, or nil. error: what went wrong, or nil.
    CloseResult = Struct.new(:position_id, :client_request_id, :attempted, :command, :error) do
      # Nobody knows yet whether the position was closed.
      def unknown? = error.is_a?(TradeOutcomeUnknown) || command&.state == :EXECUTION_UNKNOWN
    end

    # What buy_market_and_wait and sell_market_and_wait found.
    #
    # command: the last answer of the trade. position: the open position, or nil. candidates: several positions that could be it.
    # checked: the open positions could be read. error: what went wrong after the trade was sent, or nil.
    MarketResult = Struct.new(:command, :position, :size_before, :candidates, :checked, :error) do
      # The id of the position that was found, or nil.
      def position_id = position&.id

      # The real size of the position in units, or nil when there is none.
      def size = position && TradeLocker.to_decimal(position.quantity)

      # How much this trade added to the position, in units, or nil when there is none.
      def filled = size && (size - (size_before || 0))

      # A warning for the user, or nil when a position was found.
      def warning
        return nil if position
        return "The open positions could not be read. A position may be open: check your account." unless checked
        return "Several positions could be the one of this trade. Check your account." unless candidates.empty?
        return nil if %i[REJECTED EXPIRED_BEFORE_DISPATCH].include?(command.state)

        "No position was found (state #{command.state}). One may still be open: check your account."
      end
    end

    # Top layer: one-line trading helpers. Quantities are UNITS, not lots.
    #
    # Every method uses one connection from start to end: the one that was current when the method began.
    class TradeLockerSugar
      # The service below.
      attr_reader :service

      def initialize(service)
        @service = service.is_a?(TradeLockerAccount) ? TradeLockerService.new(service) : service
      end

      # Buys at market. The answer may say only SUBMITTED: use buy_market_and_wait, or Service#wait_for_result.
      def buy_market(symbol, units, client_request_id: nil)
        service.order(symbol, "buy", "market", units, client_request_id: client_request_id)
      end

      # Sells at market. See buy_market.
      def sell_market(symbol, units, client_request_id: nil)
        service.order(symbol, "sell", "market", units, client_request_id: client_request_id)
      end

      # Buys at market, waits until the command is finished and finds the open position. Returns a MarketResult with its real size.
      # A lost answer raises TradeOutcomeUnknown. After an answer nothing is raised any more: see MarketResult#error and #warning.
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
      # It raises an ApiException with the code POSITION_NOT_FOUND, and sends nothing, when there is no such position.
      def close(position_id, units = nil, client_request_id: nil)
        checked(position_id)
        used = service.account.id
        request_id = service.account.class.request_id(client_request_id)
        quantity = units.nil? ? size_of(position_id, used) : positive(units)
        send_close(position_id, quantity, request_id, used)
      rescue ApiException => e
        e.client_request_id ||= request_id
        raise
      end

      # Closes every open position (of one symbol when given), one after another. Returns one CloseResult per position and yields it
      # as soon as it is known. Nothing is raised once the positions were read, so no earlier result is ever lost.
      #
      # It goes on after a refused close. It stops when nobody can tell what became of a close; the positions after it then have
      # attempted = false. Check the state of every command: COMPLETED means "processing finished", so read the positions again.
      def close_all(symbol = nil)
        used = service.account.id
        positions = service.positions(symbol, connection_id: used)
        results = positions.map { |position| CloseResult.new(position.id, nil, false, nil, nil) }
        stopped = finished = own_code = false
        begin
          results.zip(positions) do |result, position|
            close_one(result, position, used) unless stopped
            stopped ||= result.unknown? || !(result.error.nil? || result.error.is_a?(ApiException))
            own_code = true
            yield result if block_given?
            own_code = false
          end
          finished = true
          results
        ensure
          # A timeout or Ctrl+C between two closes: the results so far are returned, not lost. The caller's own block is left alone.
          return results unless finished || own_code || Interrupted.killed? # rubocop:disable Lint/EnsureReturn
        end
      end

      private

      def market_and_wait(symbol, side, units, timeout, client_request_id)
        used = service.account.id
        before = service.account.opened_orders(connection_id: used).positions.to_h { |p| [p.id, p.quantity&.value] }
        symbol_id = service.symbol(symbol, connection_id: used).id
        result = MarketResult.new(nil, nil, nil, [], false, nil)
        result.command = service.order(symbol, side, "market", units, client_request_id: client_request_id, connection_id: used)
        wait_and_find(result, before, symbol_id, side, used, timeout)
      end

      # The order was answered. From here on the result is always returned, so its request id is not lost.
      def wait_and_find(result, before, symbol_id, side, connection_id, timeout)
        finished = false
        begin
          result.command = service.wait_for_result(result.command, timeout: timeout, connection_id: connection_id)
        rescue ApiException => e
          result.error = e
        end
        find_position(result, before, symbol_id, side, connection_id)
        finished = true
        result
      ensure
        unless finished || Interrupted.killed?
          result.error = Interrupted.error
          return result # rubocop:disable Lint/EnsureReturn
        end
      end

      # The position list may come a moment after the command.
      def find_position(result, before, symbol_id, side, connection_id)
        return result.checked = true if %i[REJECTED EXPIRED_BEFORE_DISPATCH].include?(result.command.state)

        tries = 8
        tries.times do |attempt|
          sleep(0.5) if attempt.positive?
          begin
            positions = service.account.opened_orders(connection_id: connection_id).positions.to_a
          rescue ApiException => e
            result.error ||= e
            next
          end
          result.checked = true
          choose(result, positions, before, symbol_id, side, attempt == tries - 1)
          break if result.position || !result.candidates.empty?
        end
      end

      # The position the broker named. Without a name, or when it does not show up, the only one that changed.
      def choose(result, positions, before, symbol_id, side, last_try)
        wanted = result.command.position_id
        result.position = positions.find { |p| p.id == wanted }
        if result.position.nil? && (wanted.empty? || last_try)
          changed = positions.select { |p| p.symbol_id == symbol_id && p.side == side && before[p.id] != p.quantity&.value }
          changed.size == 1 ? result.position = changed.first : result.candidates = changed
        end
        result.size_before = TradeLocker.to_decimal(PB::DecimalValue.new(value: before[result.position.id])) if result.position && before[result.position.id]
      end

      def close_one(result, position, connection_id)
        finished = false
        result.client_request_id = service.account.class.request_id
        result.command = send_close(position.id, whole(position), result.client_request_id, connection_id)
        finished = true
      rescue ApiException => e
        finished = true
        result.error = e
      ensure
        result.attempted = !service.account.sent_trade(result.client_request_id).nil?
        result.error ||= unfinished(result, connection_id) unless finished || result.command || Interrupted.killed?
      end

      # A timeout or Ctrl+C just before or after the call itself.
      def unfinished(result, connection_id)
        cause = Interrupted.error
        return cause unless result.attempted

        raise TradeOutcomeUnknown.new("PositionClose", result.client_request_id, GRPC::Core::StatusCodes::CANCELLED, connection_id), cause: cause
      rescue TradeOutcomeUnknown => e
        e
      end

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
