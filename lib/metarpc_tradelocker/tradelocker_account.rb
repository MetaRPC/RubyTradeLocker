# frozen_string_literal: true

require "bigdecimal"
require "grpc"
require "securerandom"
require_relative "errors"
require_relative "event_stream"

module MetaRPC
  module TradeLocker
    # One connection as an operation uses it. era changes when the id comes to belong to another account.
    class Lease # not a Struct: pp would print the id
      include Discreet

      attr_reader :id, :era

      def initialize(id, era)
        @id = id
        @era = era
      end

      def inspect = "#<connection>"
    end
    private_constant :Lease

    # Low layer: one method per call of the MetaRPC TradeLocker API.
    #
    # Reads are tried up to three times when the service is briefly unavailable.
    # Trading calls are sent exactly once (see TradeOutcomeUnknown).
    #
    # Every call uses one connection from start to end: the one named with connection_id:, else the one that was current
    # when the call began. Connecting somewhere else meanwhile never moves it.
    #
    # An open connection costs money until disconnect. Closing the program does not stop it.
    class TradeLockerAccount
      include Discreet

      # Production gRPC endpoint.
      DEFAULT_SERVER = "tl.mrpc.pro:443"

      GUID = /\A(?:\h{8}-\h{4}-\h{4}-\h{4}-\h{12}|\h{32})\z/
      REQUEST_ID = /\A[A-Za-z0-9_-]{8,100}\z/
      READ_TRIES = 3
      REMEMBERED_TRADES = 2000
      DISCONNECT_LIMIT = 10
      BELIEVE_MISSING_AFTER = 5
      ANSWER_LIMIT = 1_000_000
      LOCAL_HOSTS = %w[localhost 127.0.0.1 [::1]].freeze
      CODES = GRPC::Core::StatusCodes
      CHANNEL_ARGS = {
        # gRPC must not send anything a second time on its own. Only `read` below repeats a call, and it only handles reads.
        "grpc.enable_retries" => 0,
        "grpc.service_config_disable_resolution" => 1,
        "grpc.initial_reconnect_backoff_ms" => 250,
        "grpc.max_reconnect_backoff_ms" => 10_000,
        # A link that died without a word is noticed and replaced.
        "grpc.keepalive_time_ms" => 20_000,
        "grpc.keepalive_timeout_ms" => 10_000,
        "grpc.http2.ping_timeout_ms" => 10_000, # without it gRPC waits 60 seconds for the answer
        "grpc.keepalive_permit_without_calls" => 0,
        "grpc.http2.max_pings_without_data" => 0
      }.freeze
      private_constant :GUID, :REQUEST_ID, :READ_TRIES, :REMEMBERED_TRADES, :DISCONNECT_LIMIT, :BELIEVE_MISSING_AFTER, :ANSWER_LIMIT, :LOCAL_HOSTS, :CODES, :CHANNEL_ARGS

      Stubs = Struct.new(:auth, :connection, :account, :market, :trading, :history, :streams, :capabilities)
      private_constant :Stubs

      # A request id of your own, checked, or a new one.
      def self.request_id(given = nil)
        text = given.to_s
        return SecureRandom.uuid.delete("-") if text.empty?
        raise ArgumentError, "client_request_id must be 8 to 100 characters of A-Z a-z 0-9 _ -" unless text.match?(REQUEST_ID)

        text
      end

      # A connection id as the service spells it: lower case with dashes. Request ids are kept as they are.
      def self.same_spelling(connection_id)
        return connection_id unless connection_id.is_a?(String) && connection_id.match?(GUID)

        connection_id.downcase.delete("-").sub(/\A(.{8})(.{4})(.{4})(.{4})/, '\1-\2-\3-\4-')
      end

      # A number of seconds in the given limits, or an ArgumentError.
      def self.seconds(value, name, limits)
        real = value.is_a?(Integer) || value.is_a?(Float) || value.is_a?(Rational) || value.is_a?(BigDecimal)
        return value if real && value.finite? && limits.cover?(value)

        raise ArgumentError, "#{name} must be a number of seconds from #{limits.begin} to #{limits.end}"
      end

      attr_reader :api_key, :grpc_server

      # The current connection id. Set by connect.
      attr_reader :id

      # The grant from the last sign-in, and the broker accounts it returned.
      attr_reader :grant_id, :accounts

      # Time limit of one ordinary call with all its tries, in seconds (0.1 to 600).
      attr_reader :call_timeout

      # A stream on which nothing arrived for so many seconds (0.1 to 3600) is opened again.
      attr_reader :stream_silence

      def call_timeout=(value)
        @call_timeout = self.class.seconds(value, "call_timeout", 0.1..600)
      end

      def stream_silence=(value)
        @stream_silence = self.class.seconds(value, "stream_silence", 0.1..3600)
      end

      # Creates the client. No network call is made.
      #
      # api_key: the argument, else the environment variable MRPC_API_KEY, else TRIAL.
      # grpc_server: "host:port" (TLS). "http://host:port" means no TLS; it is accepted for localhost, 127.0.0.1 and [::1] only.
      # id: a GUID of your own, to keep the same connection id on every run. A trial ignores it.
      # call_timeout: time limit of one ordinary call, in seconds.
      def initialize(api_key = nil, grpc_server: nil, id: nil, call_timeout: 30)
        @api_key = [api_key, ENV.fetch("MRPC_API_KEY", nil), "TRIAL"].map { |key| key.to_s.strip }.find { |key| !key.empty? }
        raise ArgumentError, "The API key contains characters that cannot be sent." unless @api_key.match?(/\A[\x21-\x7e]+\z/)

        @grpc_server = grpc_server.to_s.strip
        @grpc_server = DEFAULT_SERVER if @grpc_server.empty?
        @given_id = guid(id.to_s)
        @id = @given_id
        @grant_id = ""
        @accounts = []
        self.call_timeout = call_timeout
        self.stream_silence = 45
        @secure, @target = parse_server(@grpc_server)
        @mutex = Mutex.new
        @streams = []
        @open_ids = []
        @unanswered = {}
        @trades = {}
        @commands = ObjectSpace::WeakMap.new
        @used_ids = []
        @eras = Hash.new(0)
        @list_eras = Hash.new(0)
        @account_of = {}
        @in_doubt = Hash.new(0)
        @connecting = {}
        @unclear = {}
        @missing_since = {}
        @process = Process.pid
        @closed = false
      end

      # Without the key, the connection id and the grant.
      def inspect = "#<#{self.class.name} #{@target}>"

      # True when the trial key is used: about 15 minutes, few connections, and whoever knows the connection id can use it.
      def trial? = @api_key.casecmp?("TRIAL")

      # The connections this object opened and did not disconnect. Each one costs money until disconnect.
      # It also holds the id of a Connect whose answer was lost: that connection may be open.
      def connection_ids = @mutex.synchronize { @open_ids.dup }

      # The connection a trade was sent on: of a Command this object got, or of an operation and a request id.
      # nil when this object did not send it. One request id on several connections raises AMBIGUOUS_REQUEST_ID for an operation and id.
      def connection_of(command_or_operation, client_request_id = nil)
        @mutex.synchronize do
          if command_or_operation.is_a?(PB::Command)
            index = @commands[command_or_operation]
            return @used_ids[index] if index

            command_or_operation, client_request_id = command_or_operation.operation, command_or_operation.client_request_id
          end
          sent = @trades[[command_or_operation, client_request_id]]
          next nil if sent.nil?
          next sent.keys.first if sent.size == 1

          raise ApiException.new("AMBIGUOUS_REQUEST_ID", "AMBIGUOUS_REQUEST_ID: #{client_request_id} was sent on several connections; give connection_id",
                                 CODES::FAILED_PRECONDITION, reason: true).tap { |e| e.client_request_id = client_request_id }
        end
      end

      # :resting (a limit or stop order) or :direct, when this object sent the trade on that connection, else nil.
      def sent_trade(operation, client_request_id, connection_id)
        @mutex.synchronize { @trades.dig([operation, client_request_id], self.class.same_spelling(connection_id)) }
      end

      # Used by the layers above: takes the connection for a whole operation. Every step then uses it, or fails when it is gone.
      def lease(connection_id = nil)
        return connection_id if connection_id.is_a?(Lease)

        chosen = self.class.same_spelling(connection_id || @id)
        raise ArgumentError, "connection_id must be a text without spaces or line breaks" unless chosen.is_a?(String) && chosen.match?(/\A[\x21-\x7e]*\z/)

        @mutex.synchronize { Lease.new(chosen, @eras[chosen]) }
      end

      # Used by the layers above: changes whenever the symbol list of a connection has to be read again.
      def list_era(connection_id) = @mutex.synchronize { @list_eras[connection_id] }

      # Ends the streams and closes the network channel. It does not disconnect the account, so the connection still costs money:
      # call disconnect first.
      def close
        channel, streams = @mutex.synchronize do
          @closed = true
          [@channel, @streams.dup]
        end
        streams.each(&:cancel)
        channel&.close
        @channel = @stubs = nil
      end

      # ---------------------------------------------------------------- sign-in

      # Signs in with the TradeLocker e-mail, password and broker server. The password is sent once and not kept by this class.
      def authenticate_with_password(email, password, server)
        authenticate(PB::AuthenticationRequest.new(email: needed(email, "email"), password: needed(password, "password"), server: needed(server, "server")))
      end

      # The raw sign-in call. Fills grant_id and accounts. Not retried.
      def authenticate(request)
        reply = once(stubs.auth, :authenticate, typed(request, PB::AuthenticationRequest), Lease.new("", nil))
        @grant_id = reply.grant_id
        @accounts = reply.accounts.to_a
        reply
      end

      # Opens one account of the grant and makes it the current connection. Not retried.
      #
      # The connection costs money until disconnect. Connecting again does not close the earlier connection: see connection_ids.
      #
      # The id of the new connection is chosen here (a trial gets its id from the service), so a lost answer is no problem:
      # call connect again with the same account, and the same connection is opened, not a second one.
      #
      # A stop (Timeout, Ctrl+C) ends only the waiting. The Connect itself goes on in the background, and disconnect and
      # disconnect_all wait for it, so that it cannot open a connection behind their back.
      def connect(account_id, grant_id = nil, connection_id: nil)
        grant = grant_id.nil? ? @grant_id : grant_id
        needed(account_id, "account_id")
        wait_for_connects { |_, its_account| its_account == account_id }
        chosen = [guid(connection_id.to_s), @given_id, @mutex.synchronize { @unanswered[account_id] }.to_s, SecureRandom.uuid].find { |id| !id.empty? }
        wait_for_connects { |its_id, _| its_id == chosen }
        data, error = start_connect(grant, account_id, chosen).value
        raise error if error

        @mutex.synchronize { @unanswered.delete(account_id) }
        @grant_id = grant
        @id = self.class.same_spelling(data.id)
        data
      end

      # Checks a connection (the current one when none is named) without opening a new one.
      # The connection then counts as open: connection_ids lists it and disconnect_all closes it.
      def connect_by_token(connection_id: nil)
        used = lease(connection_id).id
        reply = read(stubs.connection, :connect_by_token, PB::Empty.new, Lease.new(used, nil))
        found(used, reply.data&.account_id.to_s)
        reply
      end


      # Repairs the broker link of a connection. Nothing is sent to the market. Not retried.
      def reconnect(force: false, connection_id: nil)
        request = force ? PB::ReconnectRequest.new(force_reconnection: true) : PB::ReconnectRequest.new
        used = lease(connection_id)
        once(stubs.connection, :reconnect, request, used).tap { |reply| found(used.id, reply.data&.account_id.to_s) }
      end

      # Closes a connection (the current one when none is named), so it costs nothing any more. Open positions and orders stay at
      # the broker. It takes about 10 seconds at most and is not stopped by a Timeout or Thread#raise meanwhile. It first waits for a
      # Connect of that id that is still on its way. After an unclear Connect, "not found" is believed only when it stays for 5 seconds.
      def disconnect(connection_id = nil)
        target = lease(connection_id).id
        error = undisturbed { send_disconnect(target) }
        raise error if error

        nil
      end

      # Closes every connection in connection_ids, and the current one, all at the same time. It goes on after an error. Returns the
      # ids that could not be closed and may still cost money; an empty list means that all are closed.
      #
      # It takes about 10 seconds (15 after an unclear Connect), and first waits for a Connect that is still on its way (call_timeout at most).
      # A Timeout, Thread#raise or another Ctrl+C meanwhile does not cut it off; it goes on afterwards.
      def disconnect_all
        undisturbed do
          wait_for_connects
          ids = (connection_ids + [id]).uniq.reject(&:empty?)
          errors = ids.map { |connection_id| Thread.new { send_disconnect(connection_id) } }.map(&:value)
          ids.zip(errors).reject { |_, error| error.nil? || (error.is_a?(ApiException) && error.code == "TERMINAL_INSTANCE_NOT_FOUND") }.map(&:first)
        end
      end

      # ---------------------------------------------------------------- reads

      # What this deployment supports. Needs no connection.
      def get_capabilities(connection_id: nil) = read(stubs.capabilities, :get_capabilities, PB::Empty.new, connection_id)

      # Balance, equity, margin and profit. A missing value means "not available", never zero.
      def account_summary(connection_id: nil) = read(stubs.account, :account_summary, PB::Empty.new, connection_id)

      # Open positions and pending orders.
      def opened_orders(connection_id: nil, timeout: nil) = read(stubs.account, :opened_orders, PB::Empty.new, connection_id, timeout)

      # Deals in a time range of at most 31 days. limit is needed: 1 to 1000. Check has_more.
      # TradeLocker normally returns only the current broker session: check coverage. Deal profit is usually not available.
      def history(request, connection_id: nil) = read(stubs.account, :history, typed(request, PB::HistoryRequest), connection_id)

      # Recent events and commands of the connection.
      def journal(connection_id: nil) = read(stubs.account, :journal, PB::Empty.new, connection_id)

      # All instruments.
      def symbols(connection_id: nil) = read(stubs.market, :symbols, PB::Empty.new, connection_id)

      # One instrument.
      def symbol_info(symbol_id, connection_id: nil)
        read(stubs.market, :symbol_info, PB::SymbolRequest.new(symbol_id: needed(symbol_id, "symbol_id")), connection_id)
      end

      # Current bid and ask.
      def quote(symbol_id, connection_id: nil)
        read(stubs.market, :quote, PB::SymbolRequest.new(symbol_id: needed(symbol_id, "symbol_id")), connection_id)
      end

      # Margin an order would need. TradeLocker cannot tell: the service answers REQUIRED_MARGIN_UNSUPPORTED.
      def required_margin(request, connection_id: nil) = read(stubs.market, :required_margin, typed(request, PB::RequiredMarginRequest), connection_id)

      # Price bars, at most 31 days. Periods: M1 M5 M15 M30 H1 H4 D1 W1 MN1. limit is needed: 1 to 1000. Check has_more.
      def bars(request, connection_id: nil) = read(stubs.history, :bars, typed(request, PB::BarsRequest), connection_id)

      # The stored state of a trading command. The service keeps it under the connection that sent the trade.
      # Without connection_id: it asks on the connection this object used for that request id, else on the current one.
      def get_command(operation, client_request_id, connection_id: nil, timeout: nil)
        request = PB::GetCommandRequest.new(operation: needed(operation, "operation"), client_request_id: needed(client_request_id, "client_request_id"))
        target = connection_id || connection_of(operation, client_request_id) || id
        target = lease(target).id
        came_from(read(stubs.trading, :get_command, request, Lease.new(target, nil), timeout), target)
      end

      # ---------------------------------------------------------------- trading: sent exactly once, never replayed
      #
      # A trade the broker refused is not an error: it comes back as a Command with the state REJECTED and an error_code.
      # COMPLETED means "processing finished", not "fully filled": read the position to see its real size.

      # Places an order. Quantities are UNITS, not lots. Sent exactly once.
      def order_send(request, connection_id: nil) = trade("OrderSend", :order_send, PB::PlaceOrderRequest, request, :symbol_id, connection_id)

      # Cancels a pending order. Sent exactly once.
      def order_cancel(request, connection_id: nil) = trade("OrderCancel", :order_cancel, PB::CancelOrderRequest, request, :order_id, connection_id)

      # Changes a pending order. Sent exactly once.
      def order_modify(request, connection_id: nil) = trade("OrderModify", :order_modify, PB::ModifyOrderRequest, request, :order_id, connection_id)

      # Closes a position or part of it. The quantity is needed; TradeLockerSugar#close finds it for you. Sent exactly once.
      def position_close(request, connection_id: nil) = trade("PositionClose", :position_close, PB::ClosePositionRequest, request, :position_id, connection_id)

      # Changes the stop loss or take profit of a position. Sent exactly once.
      def position_modify(request, connection_id: nil) = trade("PositionModify", :position_modify, PB::ModifyPositionRequest, request, :position_id, connection_id)

      # ---------------------------------------------------------------- streams

      # Live quotes of one symbol id, or of a list of 1 to 20.
      #
      # Without a block it returns an EventStream: read it with each, stop it with cancel. With a block it reads the stream at once.
      # on_reconnect is called with a StreamReconnect before the stream opens again.
      def on_quotes(symbol_ids, on_reconnect: nil, connection_id: nil, &block)
        ids = Array(symbol_ids)
        raise ArgumentError, "subscribe to 1 to 20 symbols" unless ids.size.between?(1, 20)

        request = PB::SubscribeRequest.new(symbol_ids: ids.map { |symbol_id| needed(symbol_id, "symbol_id") })
        subscribe("OnQuotes", :on_quotes, request, on_reconnect, connection_id, &block)
      end

      # Positions and orders. Every event is the full list. It comes on every change and is also repeated while nothing changes,
      # so compare it with the previous list to find changes. Used like on_quotes.
      def on_trade(on_reconnect: nil, connection_id: nil, &block)
        subscribe("OnTrade", :on_trade, PB::Empty.new, on_reconnect, connection_id, &block)
      end

      # Account figures, at least once a second. Used like on_quotes.
      def on_account(on_reconnect: nil, connection_id: nil, &block)
        subscribe("OnAccount", :on_account, PB::Empty.new, on_reconnect, connection_id, &block)
      end

      private

      # ---------------------------------------------------------------- plumbing

      def channel_args = CHANNEL_ARGS

      def stubs
        @mutex.synchronize do
          raise ClosedError, "This account object is closed." if @closed
          raise ClosedError, "This account object was made in another process. Make a new one after a fork." if @process != Process.pid

          @stubs ||= make_stubs
        end
      end

      def make_stubs
        creds = @secure ? GRPC::Core::ChannelCredentials.new : :this_channel_is_insecure
        @channel = GRPC::ClientStub.setup_channel(nil, @target, creds, channel_args.dup)
        Stubs.new(*[PB::Authentication, PB::Connection, PB::AccountHelper, PB::MarketInfo, PB::TradingHelper, PB::QuoteHistory,
                    PB::SubscriptionService, PB::Capabilities].map { |service| service::Stub.new(@target, creds, channel_override: @channel) })
      end

      def metadata(connection_id)
        connection_id.empty? ? { "apikey" => @api_key } : { "apikey" => @api_key, "id" => connection_id }
      end

      # The id given to the constructor may be an open connection of an earlier run of the program. From the first call on it counts
      # as open, until the service says that it is not or it was disconnected.
      def used(connection_id)
        return if connection_id.empty? || connection_id != @given_id

        @mutex.synchronize { @open_ids << connection_id unless @open_ids.include?(connection_id) }
      end

      def gone(connection_id)
        @mutex.synchronize do
          still_unclear = @unclear[connection_id] || @connecting.any? { |_, (its_id, _)| its_id == connection_id }
          @open_ids.delete(connection_id) if connection_id == @given_id && !still_unclear
        end
      end

      # Runs one gRPC operation on a thread of its own and waits for it. An exception thrown into the caller's thread
      # (Timeout, Thread#raise, Ctrl+C) then never interrupts gRPC in the middle of its work; it cancels the call instead.
      #
      # Returns the reply, or nil and the error. The error is a value: an error that leaves a thread would also hit the main thread
      # when Thread.abort_on_exception is on, and an error that arrives from outside must not be taken for an answer.
      def execute(stub, method, request, headers, deadline)
        operation = stub.public_send(method, request, metadata: headers, deadline: deadline, return_op: true)
        worker = Thread.new do
          [operation.execute, nil]
        rescue Exception => e # rubocop:disable Lint/RescueException
          [nil, e]
        end
        reply, error = worker.value
        error = ApiException.new("INTERNAL", "the service sent no answer", CODES::INTERNAL) if reply.nil? && error.nil?
        [reply, error]
      ensure
        stop(operation, worker) if worker&.alive?
      end

      def stop(operation, worker)
        operation.cancel
        worker.join(1)
      rescue GRPC::Core::CallError
        nil # it ended already
      end

      def once(stub, method, request, connection, timeout = nil)
        connection = lease(connection)
        verify(connection)
        used(connection.id) unless method == :disconnect
        reply, error = execute(stub, method, request, metadata(connection.id), Time.now + (timeout || @call_timeout))
        raise failed(error, connection.id), cause: error if error

        reply
      end

      def read(stub, method, request, connection, timeout = nil)
        connection = lease(connection)
        deadline = Time.now + (timeout || @call_timeout)
        attempt = 1
        used(connection.id)
        while true
          verify(connection)
          reply, error = execute(stub, method, request, metadata(connection.id), deadline)
          return reply if error.nil?

          again = error.is_a?(GRPC::Unavailable) && attempt < READ_TRIES && Time.now + (0.25 * attempt) < deadline
          raise failed(error, connection.id), cause: error unless again

          sleep(0.25 * attempt)
          attempt += 1
        end
      end

      # The id may have come to belong to another account since the operation began. A lease without an era is not checked.
      def verify(connection)
        return if connection.era.nil?
        return if @mutex.synchronize { @eras[connection.id] == connection.era && !@in_doubt.key?(connection.id) }

        raise ApiException.new("CONNECTION_REPLACED", "CONNECTION_REPLACED: this connection id belongs, or may belong, to another account now; nothing was sent",
                               CODES::FAILED_PRECONDITION, reason: true).tap { |e| e.connection_id = connection.id }
      end

      def failed(error, connection_id)
        problem = case error
                  when GRPC::BadStatus then ApiException.from_status(error)
                  when ApiException then error.dup
                  when Google::Protobuf::ParseError then ApiException.new("INTERNAL", "the answer of the service could not be read", CODES::INTERNAL)
                  else ApiException.new("INTERNAL", "the call failed: #{error.class}", CODES::INTERNAL)
                  end
        problem.connection_id = connection_id
        gone(connection_id) if problem.code == "TERMINAL_INSTANCE_NOT_FOUND"
        problem
      end

      def trade(operation, method, type, request, id_field, connection_id)
        needed(typed(request, type)[id_field.to_s], id_field)
        connection = lease(connection_id)
        copy = Google::Protobuf.deep_copy(request) # the caller's request is never changed
        copy.client_request_id = request_id = self.class.request_id(copy.client_request_id)
        stub = stubs.trading
        headers = metadata(connection.id)
        deadline = Time.now + @call_timeout
        verify(connection)
        used(connection.id)
        remember(operation, request_id, connection.id, request.is_a?(PB::PlaceOrderRequest) && request.type != "market" ? :resting : :direct)
        # From here on the request may be on its way. Whatever goes wrong, it is never sent again.
        stopped = -> { TradeOutcomeUnknown.new(operation, request_id, CODES::CANCELLED, connection.id, by_caller: true) }
        Watched.run(stopped) do
          reply, error = execute(stub, method, copy, headers, deadline)
          next came_from(reply, connection.id) if error.nil?

          if ApiException.refusal?(error)
            raise failed(error, connection.id).tap { |refused| refused.client_request_id = request_id }, cause: error
          end
          status = error.is_a?(GRPC::BadStatus) ? error.code : CODES::INTERNAL
          raise TradeOutcomeUnknown.new(operation, request_id, status, connection.id), cause: error
        end
      end

      def remember(operation, request_id, connection_id, kind)
        @mutex.synchronize do
          sent = @trades.delete([operation, request_id]) || {}
          sent[connection_id] = kind
          @trades[[operation, request_id]] = sent
          @trades.shift if @trades.size > REMEMBERED_TRADES
        end
      end

      # Notes which connection a command belongs to.
      def came_from(command, connection_id)
        @mutex.synchronize do
          @used_ids << connection_id unless @used_ids.include?(connection_id)
          @commands[command] = @used_ids.index(connection_id) # the values must be plain numbers: a WeakMap does not keep others alive
        end
        command
      end

      # Sends Connect on a thread of its own, which also notes the result. Gives the thread; its value is the answer, or nil and the error.
      def start_connect(grant, account_id, chosen)
        was_known = may_be_open(account_id, chosen)
        doubted = doubt(chosen, account_id)
        @mutex.synchronize do
          worker = Thread.new do
            [open_connection(grant, account_id, chosen, was_known, doubted), nil]
          rescue Exception => e # rubocop:disable Lint/RescueException
            [nil, e]
          ensure
            @mutex.synchronize { @connecting.delete(Thread.current) }
          end
          @connecting[worker] = [chosen, account_id]
          worker
        end
      end

      def open_connection(grant, account_id, chosen, was_known, doubted)
        begin
          reply = once(stubs.connection, :connect, PB::ConnectRequest.new(grant_id: grant, account_id: account_id), Lease.new(chosen, nil))
        rescue ApiException => e
          if ApiException.refusal?(e.cause)
            refused_connect(account_id, chosen, was_known, e)
            believe(chosen) if doubted
          else
            @mutex.synchronize { @unclear[chosen] = true }
          end
          raise
        end
        data = reply.data
        if data.nil? || data.id.empty?
          @mutex.synchronize { @unclear[chosen] = true }
          raise ApiException.new("INTERNAL", "the service answered without a connection id", CODES::INTERNAL).tap { |e| e.connection_id = chosen }
        end
        opened(self.class.same_spelling(data.id), chosen, account_id)
        data
      end

      # Waits for Connects that are still on their way: all of them, or those for which the block is true.
      def wait_for_connects
        threads = @mutex.synchronize { @connecting.select { |_, (its_id, its_account)| !block_given? || yield(its_id, its_account) }.keys }
        threads.each { |thread| thread.join(@call_timeout + 2) }
      end

      # Returns whether the id was listed before this call.
      def may_be_open(account_id, chosen)
        @mutex.synchronize do
          @unanswered[account_id] = chosen
          known = @open_ids.include?(chosen)
          @open_ids << chosen unless known
          known
        end
      end

      # A refusal says nothing about an id that was known before: that connection may still be open.
      def refused_connect(account_id, chosen, was_known, error)
        @mutex.synchronize do
          @open_ids.delete(chosen) unless was_known
          @unanswered.delete(account_id) if !was_known || error.code == "CONNECTION_ID_IN_USE"
        end
      end

      def opened(connection_id, chosen, account_id)
        @mutex.synchronize do
          @unanswered[account_id] = connection_id # until the caller got it: a stopped caller opens the same connection next time
          @open_ids.delete(chosen)
          @open_ids << connection_id unless @open_ids.include?(connection_id)
          [@unclear, @missing_since].each { |notes| notes.delete(chosen) }
          @list_eras[connection_id] += 1
          belongs_to(connection_id, account_id)
        end
      end

      # The service said to which account a connection belongs.
      def found(connection_id, account_id)
        return if connection_id.empty? || account_id.empty?

        @mutex.synchronize do
          @open_ids << connection_id unless @open_ids.include?(connection_id)
          belongs_to(connection_id, account_id)
        end
      end

      def belongs_to(connection_id, account_id)
        if @account_of.fetch(connection_id, account_id) != account_id
          @eras[connection_id] += 1
          @list_eras[connection_id] += 1
        end
        @account_of[connection_id] = account_id
        @in_doubt.delete(connection_id)
      end

      # Before Connect is sent for another account on an id: until the answer, nobody knows whose the id is. Operations that began
      # before then send nothing more. When the answer is lost it stays like this until Connect, ConnectByToken or Disconnect tells.
      def doubt(connection_id, account_id)
        @mutex.synchronize do
          next false if @account_of.fetch(connection_id, account_id) == account_id && !@in_doubt.key?(connection_id)

          @in_doubt[connection_id] += 1
          @list_eras[connection_id] += 1
          true
        end
      end

      # The service refused that Connect, so nothing has changed.
      def believe(connection_id)
        @mutex.synchronize { @in_doubt.delete(connection_id) if (@in_doubt[connection_id] -= 1) <= 0 }
      end

      def closed(connection_id)
        @mutex.synchronize do
          @open_ids.delete(connection_id)
          @unanswered.delete_if { |_, waiting| waiting == connection_id }
          [@unclear, @missing_since].each { |notes| notes.delete(connection_id) }
          @list_eras[connection_id] += 1
          @eras[connection_id] += 1 if @in_doubt.delete(connection_id)
        end
      end

      # Returns the error, or nil.
      def send_disconnect(connection_id)
        wait_for_connects { |its_id, _| its_id == connection_id }
        once(stubs.connection, :disconnect, PB::Empty.new, Lease.new(connection_id, nil), [DISCONNECT_LIMIT, @call_timeout].min)
        closed(connection_id)
        nil
      rescue ApiException => e
        if e.code != "TERMINAL_INSTANCE_NOT_FOUND"
          @mutex.synchronize { @missing_since.delete(connection_id) }
          return e
        end
        unless surely_missing?(connection_id)
          sleep(0.5)
          retry
        end
        closed(connection_id)
        e
      rescue StandardError => e
        e
      end

      # After an unclear Connect the service may open the connection a moment later, so "not found" must stay for a while.
      def surely_missing?(connection_id)
        @mutex.synchronize do
          next true unless @unclear[connection_id]

          now = Process.clock_gettime(Process::CLOCK_MONOTONIC)
          now - (@missing_since[connection_id] ||= now) >= BELIEVE_MISSING_AFTER
        end
      end

      # Runs the block on a thread of its own and waits for it. A stop that arrives meanwhile goes on afterwards.
      def undisturbed(&block)
        thread = Thread.new do
          [block.call, nil]
        rescue StandardError => e
          [nil, e]
        end
        stop = nil
        Thread.handle_interrupt(Exception => :never) do
          thread.join
        rescue Exception => e # rubocop:disable Lint/RescueException
          stop = e # a signal cannot be put off
          retry
        end
        raise stop if stop

        value, error = thread.value
        raise error if error

        value
      end

      def subscribe(name, method, request, on_reconnect, connection_id, &block)
        connection = lease(connection_id)
        started = lambda do |stream|
          @mutex.synchronize do
            raise ClosedError, "This account object is closed." if @closed

            @streams << stream
          end
        end
        finished = ->(stream) { @mutex.synchronize { @streams.delete(stream) } }
        # An event of a running subscription is from the old account, so only a sure change ends it. A new subscription needs more.
        check = -> { verify(connection) unless @mutex.synchronize { @eras[connection.id] } == connection.era }
        callbacks = { start: started, finish: finished, check: check }
        stream = EventStream.new(name, @stream_silence, on_reconnect, callbacks) do
          verify(connection)
          used(connection.id)
          stubs.streams.public_send(method, request, metadata: metadata(connection.id), return_op: true)
        end
        block ? stream.each(&block) : stream
      end

      def typed(request, type)
        return request if request.is_a?(type)

        raise TypeError, "expected #{type.name}, got #{request.class}"
      end

      def needed(value, name)
        raise ArgumentError, "#{name} must be a text that is not empty" unless value.is_a?(String) && !value.empty?

        value
      end

      def guid(value)
        raise ArgumentError, "The connection id must be a GUID." unless value.empty? || value.match?(GUID)

        self.class.same_spelling(value)
      end

      def parse_server(server)
        secure = !server.start_with?("http://")
        target = server.sub(%r{\Ahttps?://}, "").sub(%r{/+\z}, "")
        raise ArgumentError, "grpc_server must look like host:port" if target.empty? || target.match?(%r{[/@\s]})

        target += secure ? ":443" : ":80" unless target.match?(/:\d+\z/)
        unless secure || LOCAL_HOSTS.include?(target.sub(/:\d+\z/, "").downcase)
          raise ArgumentError, "http:// without TLS is allowed for localhost, 127.0.0.1 and [::1] only"
        end

        [secure, target]
      end
    end
  end
end
