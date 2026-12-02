# frozen_string_literal: true

require_relative "errors"
require_relative "values"
require_relative "tradelocker_account"

module MetaRPC
  module TradeLocker
    # Two prices. nil means "not available".
    BidAsk = Struct.new(:bid, :ask)

    # Middle layer: plain decimals and symbol names instead of raw messages.
    #
    # Every method uses one connection from start to end: the one named with connection_id:, else the one that was current
    # when the method began.
    class TradeLockerService
      include Discreet

      FINAL = %i[COMPLETED REJECTED EXPIRED_BEFORE_DISPATCH].freeze
      RESTING = %w[limit stop].freeze
      NO_RECORD_AFTER = 5
      WAITS = 0..3600
      MONTH_MS = 31 * 24 * 60 * 60 * 1000
      CODES = GRPC::Core::StatusCodes
      private_constant :FINAL, :RESTING, :NO_RECORD_AFTER, :WAITS, :MONTH_MS, :CODES

      # The instruments of one connection.
      class SymbolList
        def initialize(instruments)
          @names = instruments.group_by(&:name)
          @folded = instruments.group_by { |i| i.name.downcase(:fold) }
          @ids = instruments.to_h { |i| [i.id, i] }
        end

        def empty? = @ids.empty?
        def by_id(id) = @ids[id]

        # Exact case first, then any case. The only match, or an error when there are several.
        def by_name(name)
          found = @names[name] || @folded[name.downcase(:fold)]
          return found&.first if found.nil? || found.size == 1

          list = found.map { |i| "#{i.name} (id #{i.id})" }.join(", ")
          raise ApiException.new("SYMBOL_AMBIGUOUS", "SYMBOL_AMBIGUOUS: #{name} can be #{list}. Use symbol_by_id.", GRPC::Core::StatusCodes::FAILED_PRECONDITION)
        end
      end
      private_constant :SymbolList

      # The low-level account.
      attr_reader :account

      def initialize(account)
        raise ArgumentError, "account is required" if account.nil?

        @account = account
        @lists = {}
      end

      # Without the connection ids.
      def inspect = "#<#{self.class.name} #{account.inspect}>"

      # Account balance, or nil when not available.
      def balance(connection_id: nil) = TradeLocker.to_decimal(account.account_summary(connection_id: connection_id).balance)

      # Account equity, or nil when not available.
      def equity(connection_id: nil) = TradeLocker.to_decimal(account.account_summary(connection_id: connection_id).equity)

      # Finds an instrument by name, else by id. The exact name wins, then the only name that differs in upper and lower case.
      # Several matches raise an ApiException with the code SYMBOL_AMBIGUOUS. The list is read once per connection.
      def symbol(name_or_id, connection_id: nil)
        text = name_or_id.to_s
        raise ArgumentError, "symbol is empty" if text.empty?

        find(text, connection_id) { |list| list.by_name(text) || list.by_id(text) }
      end

      # Finds an instrument by its exact id.
      def symbol_by_id(id, connection_id: nil)
        raise ArgumentError, "symbol id is empty" if id.to_s.empty?

        find(id, connection_id) { |list| list.by_id(id.to_s) }
      end

      # Bid and ask of a symbol.
      def quote(symbol, connection_id: nil)
        used = account.lease(connection_id)
        q = account.quote(symbol(symbol, connection_id: used).id, connection_id: used)
        BidAsk.new(TradeLocker.to_decimal(q.bid), TradeLocker.to_decimal(q.ask))
      end

      # Open positions, all or of one symbol.
      def positions(symbol = nil, connection_id: nil)
        used = account.lease(connection_id)
        symbol_id = symbol(symbol, connection_id: used).id unless symbol.nil?
        everything = account.opened_orders(connection_id: used).positions.to_a
        symbol.nil? ? everything : everything.select { |position| position.symbol_id == symbol_id }
      end

      # Deals between two times (Time, or milliseconds), at most 31 days. limit: 1 to 1000. Check has_more.
      # TradeLocker normally returns only the current broker session: check coverage.
      def history(from, to = Time.now, limit: 1000, connection_id: nil)
        from_ms, to_ms = range(from, to, limit)
        account.history(PB::HistoryRequest.new(from_ms: from_ms, to_ms: to_ms, limit: limit), connection_id: connection_id)
      end

      # Price bars between two times (Time, or milliseconds), at most 31 days. limit: 1 to 1000. Check has_more.
      def bars(symbol, period, from, to = Time.now, limit: 1000, connection_id: nil)
        from_ms, to_ms = range(from, to, limit)
        used = account.lease(connection_id)
        symbol_id = symbol(symbol, connection_id: used).id
        account.bars(PB::BarsRequest.new(symbol_id: symbol_id, period: period.to_s, from_ms: from_ms, to_ms: to_ms, limit: limit), connection_id: used)
      end

      # Places an order. quantity is in UNITS. Sent exactly once.
      def order(symbol, side, type, quantity, price: nil, stop_loss: nil, take_profit: nil, client_request_id: nil, connection_id: nil)
        side = side.to_s
        type = type.to_s
        raise ArgumentError, "side must be buy or sell" unless %w[buy sell].include?(side)
        raise ArgumentError, "type must be market, limit or stop" unless %w[market limit stop].include?(type)
        raise ArgumentError, "symbol is empty" if symbol.to_s.empty?
        raise ArgumentError, "price is required for limit and stop orders" if type != "market" && price.nil?
        raise ArgumentError, "a market order has no price" if type == "market" && !price.nil?

        used = account.lease(connection_id)
        request_id = account.class.request_id(client_request_id)
        request = PB::PlaceOrderRequest.new(client_request_id: request_id, side: side, type: type, quantity: positive(quantity),
                                            price: optional(price), stop_loss: optional(stop_loss), take_profit: optional(take_profit))
        begin
          request.symbol_id = symbol(symbol, connection_id: used).id
          account.order_send(request, connection_id: used)
        rescue ApiException => e
          e.client_request_id ||= request_id
          raise
        end
      end

      # Waits until an accepted command is finished. It only reads; it never sends a trade.
      #
      # Give it a Command, or an operation and a request id. It asks on the connection that sent the trade and keeps asking through
      # short outages. A limit or stop order rests at the broker, so for those it returns as soon as the order id is known.
      # When the time is over it returns the last command it saw, whatever its state: read the state.
      #
      # When one request id was sent on several connections and nothing tells which one is meant, it raises AMBIGUOUS_REQUEST_ID.
      def wait_for_result(command, client_request_id = nil, timeout: 45, connection_id: nil)
        account.class.seconds(timeout, "timeout", WAITS)
        operation, request_id, last = command.is_a?(PB::Command) ? [command.operation, command.client_request_id, command] : [command, client_request_id, nil]
        used = account.lease(connection_id || account.connection_of(command, client_request_id)).id
        found, error = poll(operation, request_id, used, last, timeout)
        return found unless found.nil?

        raise error
      end

      # Asks what became of a trade whose answer was lost (a TradeOutcomeUnknown), or of a Command in the state EXECUTION_UNKNOWN.
      # It only reads; it never sends the trade again. It waits like wait_for_result, on the connection that sent the trade.
      #
      # Returns nil when the service has no record of it on that connection. That alone does not prove that nothing happened:
      # check the open positions. When the service cannot be asked in time it raises the original TradeOutcomeUnknown again.
      def resolve_outcome(lost, timeout: 45, connection_id: nil)
        account.class.seconds(timeout, "timeout", WAITS)
        return wait_for_result(lost, timeout: timeout, connection_id: connection_id) if lost.is_a?(PB::Command)

        begin
          used = [connection_id, lost.connection_id].find { |id| !id.to_s.empty? } || account.connection_of(lost.operation, lost.client_request_id) || account.id
          found, error = poll(lost.operation, lost.client_request_id, account.lease(used.to_s).id, nil, timeout, no_record_after: NO_RECORD_AFTER)
        rescue ApiException, ClosedError => e
          raise if e.is_a?(ApiException) && e.code == "AMBIGUOUS_REQUEST_ID"

          raise lost, cause: e # the question was refused, not the order
        end
        return found if found
        raise lost unless no_record?(error)

        nil
      end

      private

      def find(text, connection_id)
        used = account.lease(connection_id)
        known = known_list(used)
        found = yield known if known
        return found if found

        # Not known yet, or not in the list: the broker may have added it since.
        found = yield load(used)
        return found if found

        raise ApiException.new("SYMBOL_NOT_FOUND", "SYMBOL_NOT_FOUND: #{text}", CODES::NOT_FOUND)
      end

      # Symbol ids belong to one connection, one account and one connect: the same id is another instrument elsewhere.
      def known_list(used)
        era, list = @lists[used.id]
        list if era == account.list_era(used.id)
      end

      def load(used)
        era = account.list_era(used.id)
        list = SymbolList.new(account.symbols(connection_id: used).instruments.to_a)
        @lists[used.id] = [era, list] unless list.empty?
        list
      end

      # Asks until the command is finished or the time is over. Returns the last command and the last error; one of them may be nil.
      def poll(operation, request_id, connection_id, last, timeout, no_record_after: nil)
        stop_at = now + timeout
        wait = last.nil? ? 0 : 0.25
        missing_since = error = nil
        until finished?(last, operation, request_id, connection_id, stop_at)
          left = stop_at - now
          break if left <= 0 && (last || error)

          sleep([wait, left, 0].sort[1])
          begin
            last = account.get_command(operation, request_id, connection_id: connection_id, timeout: [[stop_at - now, account.call_timeout].min, 0.5].max)
            error = missing_since = nil
          rescue ApiException => e
            error = e
            e.client_request_id ||= request_id
            if no_record?(e)
              missing_since ||= now
              break if no_record_after && last.nil? && now - missing_since >= no_record_after
            else
              missing_since = nil
              raise unless passing?(e)
            end
          end
          wait = [[wait, 0.25].max * 1.5, 1].min
        end
        [last, error]
      end

      def finished?(command, operation, request_id, connection_id, stop_at)
        return false if command.nil?
        return true if FINAL.include?(command.state)

        command.state == :SUBMITTED && operation == "OrderSend" && !command.order_id.empty? && resting?(command, request_id, connection_id, stop_at)
      end

      # Whether it is a limit or stop order.
      def resting?(command, request_id, connection_id, stop_at)
        sent = account.sent_trade("OrderSend", request_id, connection_id)
        return sent == :resting if sent

        type = command.confirmed_order&.type.to_s
        return RESTING.include?(type) unless type.empty?

        left = [[stop_at - now, account.call_timeout].min, 0.5].max
        account.opened_orders(connection_id: connection_id, timeout: left).orders.any? { |order| order.id == command.order_id && RESTING.include?(order.type) }
      rescue ApiException
        false
      end

      # Errors that pass by themselves.
      def passing?(error)
        return true if [CODES::UNAVAILABLE, CODES::DEADLINE_EXCEEDED, CODES::RESOURCE_EXHAUSTED].include?(error.status_code) || error.code == "RATE_LIMITED"

        return true if [CODES::INTERNAL, CODES::UNKNOWN, CODES::CANCELLED].include?(error.status_code) && !error.reason?

        error.cause.is_a?(GRPC::BadStatus) && !ApiException.refusal?(error.cause) # made up by the network
      end

      def no_record?(error)
        !error.nil? && error.status_code == CODES::NOT_FOUND && !error.reason? && error.message.start_with?("Command not found")
      end

      def range(from, to, limit)
        from_ms, to_ms = [from, to].map { |time| time.is_a?(Time) ? (time.to_r * 1000).to_i : Integer(time) }
        raise ArgumentError, "the range must be more than zero and at most 31 days" unless (to_ms - from_ms).between?(1, MONTH_MS)
        raise ArgumentError, "limit must be 1 to 1000" unless limit.is_a?(Integer) && limit.between?(1, 1000)

        [from_ms, to_ms]
      end

      def positive(number)
        value = TradeLocker.dec(number)
        raise ArgumentError, "prices and quantities must be more than zero" unless number.positive?

        value
      end

      def optional(number) = number.nil? ? nil : positive(number)

      def now = Process.clock_gettime(Process::CLOCK_MONOTONIC)
    end
  end
end
