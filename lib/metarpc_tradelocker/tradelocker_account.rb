# frozen_string_literal: true

require "grpc"
require "securerandom"
require_relative "errors"
require_relative "event_stream"

module MetaRPC
  module TradeLocker
    # What this object remembers of a trade it sent. resting: it was a limit or stop order.
    SentTrade = Struct.new(:operation, :connection_id, :resting)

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
      # Production gRPC endpoint.
      DEFAULT_SERVER = "tl.mrpc.pro:443"

      GUID = /\A(?:\h{8}-\h{4}-\h{4}-\h{4}-\h{12}|\h{32})\z/
      REQUEST_ID = /\A[A-Za-z0-9_-]{8,100}\z/
      READ_TRIES = 3
      REMEMBERED_TRADES = 2000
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
      private_constant :GUID, :REQUEST_ID, :READ_TRIES, :REMEMBERED_TRADES, :LOCAL_HOSTS, :CODES, :CHANNEL_ARGS

      Stubs = Struct.new(:auth, :connection, :account, :market, :trading, :history, :streams, :capabilities)
      private_constant :Stubs

      # A request id of your own, checked, or a new one.
      def self.request_id(given = nil)
        text = given.to_s
        return SecureRandom.uuid.delete("-") if text.empty?
        raise ArgumentError, "client_request_id must be 8 to 100 characters of A-Z a-z 0-9 _ -" unless text.match?(REQUEST_ID)

        text
      end

      attr_reader :api_key, :grpc_server

      # The current connection id. Set by connect.
      attr_reader :id

      # The grant from the last sign-in, and the broker accounts it returned.
      attr_reader :grant_id, :accounts

      # Time limit of one ordinary call, in seconds.
      attr_accessor :call_timeout

      # A stream on which nothing arrived for so many seconds is opened again.
      attr_accessor :stream_silence

      # Creates the client. No network call is made.
      #
      # api_key: the argument, else the environment variable MRPC_API_KEY, else TRIAL.
      # grpc_server: "host:port" (TLS). "http://host:port" means no TLS; it is accepted for localhost, 127.0.0.1 and [::1] only.
      # id: a GUID of your own, to keep the same connection id on every run. A trial ignores it.
      # call_timeout: time limit of one ordinary call, in seconds.
      def initialize(api_key = nil, grpc_server: nil, id: nil, call_timeout: 30)
        @api_key = [api_key, ENV.fetch("MRPC_API_KEY", nil), "TRIAL"].map { |key| key.to_s.strip }.find { |key| !key.empty? }
        @grpc_server = grpc_server.to_s.strip
        @grpc_server = DEFAULT_SERVER if @grpc_server.empty?
        @given_id = guid(id.to_s)
        @id = @given_id
        @grant_id = ""
        @accounts = []
        @call_timeout = call_timeout
        @stream_silence = 45
        @secure, @target = parse_server(@grpc_server)
        @mutex = Mutex.new
        @streams = []
        @open_ids = []
        @unanswered = {}
        @trades = {}
        @closed = false
      end

      # Without the key, the connection id and the grant.
      def inspect = "#<#{self.class.name} #{@target}>"
      alias to_s inspect

      # True when the trial key is used: about 15 minutes, few connections, and whoever knows the connection id can use it.
      def trial? = @api_key.casecmp?("TRIAL")

      # The connections this object opened and did not disconnect. Each one costs money until disconnect.
      # It also holds the id of a Connect whose answer was lost: that connection may be open.
      def connection_ids = @mutex.synchronize { @open_ids.dup }

      # What this object remembers of a trade it sent, or nil.
      def sent_trade(client_request_id) = @mutex.synchronize { @trades[client_request_id] }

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
        reply = once(stubs.auth, :authenticate, request, "")
        @grant_id = reply.grant_id
        @accounts = reply.accounts.to_a
        reply
      end

      # Opens one account of the grant and makes it the current connection. Not retried.
      #
      # The connection costs money until disconnect. Connecting again does not close the earlier connection: see connection_ids.
      #
      # The id of the new connection is chosen here (a trial gets its id from the service), so a lost answer is no problem:
      # call connect again with the same account and grant, and the same connection is opened, not a second one.
      def connect(account_id, grant_id = nil, connection_id: nil)
        grant = grant_id.nil? ? @grant_id : grant_id
        wanted = [grant, needed(account_id, "account_id")]
        chosen = [guid(connection_id.to_s), @given_id, @mutex.synchronize { @unanswered[wanted] }.to_s, SecureRandom.uuid].find { |id| !id.empty? }
        data = open_connection(wanted, chosen)
        @mutex.synchronize do
          @unanswered.delete(wanted)
          @open_ids.delete(chosen)
          @open_ids << data.id unless @open_ids.include?(data.id)
          @grant_id = grant
          @id = data.id
        end
        data
      end

      # Checks a connection (the current one when none is named) without opening a new one.
      def connect_by_token(connection_id: nil) = read(stubs.connection, :connect_by_token, PB::Empty.new, connection_id || id)

      # Repairs the broker link of a connection. Nothing is sent to the market. Not retried.
      def reconnect(force: false, connection_id: nil)
        request = force ? PB::ReconnectRequest.new(force_reconnection: true) : PB::ReconnectRequest.new
        once(stubs.connection, :reconnect, request, connection_id || id)
      end

      # Closes a connection (the current one when none is named), so it costs nothing any more. Open positions and orders stay at
      # the broker. Not retried.
      def disconnect(connection_id = nil)
        target = connection_id || id
        begin
          once(stubs.connection, :disconnect, PB::Empty.new, target)
        rescue ApiException => e
          forget(target) if e.code == "TERMINAL_INSTANCE_NOT_FOUND"
          raise
        end
        forget(target)
        nil
      end

      # ---------------------------------------------------------------- reads

      # What this deployment supports. Needs no connection.
      def get_capabilities(connection_id: nil) = read(stubs.capabilities, :get_capabilities, PB::Empty.new, connection_id || id)

      # Balance, equity, margin and profit. A missing value means "not available", never zero.
      def account_summary(connection_id: nil) = read(stubs.account, :account_summary, PB::Empty.new, connection_id || id)

      # Open positions and pending orders.
      def opened_orders(connection_id: nil) = read(stubs.account, :opened_orders, PB::Empty.new, connection_id || id)

      # Deals in a time range of at most 31 days. limit is needed: 1 to 1000. Check has_more.
      # TradeLocker normally returns only the current broker session: check coverage. Deal profit is usually not available.
      def history(request, connection_id: nil) = read(stubs.account, :history, request, connection_id || id)

      # Recent events and commands of the connection.
      def journal(connection_id: nil) = read(stubs.account, :journal, PB::Empty.new, connection_id || id)

      # All instruments.
      def symbols(connection_id: nil) = read(stubs.market, :symbols, PB::Empty.new, connection_id || id)

      # One instrument.
      def symbol_info(symbol_id, connection_id: nil)
        read(stubs.market, :symbol_info, PB::SymbolRequest.new(symbol_id: needed(symbol_id, "symbol_id")), connection_id || id)
      end

      # Current bid and ask.
      def quote(symbol_id, connection_id: nil)
        read(stubs.market, :quote, PB::SymbolRequest.new(symbol_id: needed(symbol_id, "symbol_id")), connection_id || id)
      end

      # Margin an order would need. TradeLocker cannot tell: the service answers REQUIRED_MARGIN_UNSUPPORTED.
      def required_margin(request, connection_id: nil) = read(stubs.market, :required_margin, request, connection_id || id)

      # Price bars, at most 31 days. Periods: M1 M5 M15 M30 H1 H4 D1 W1 MN1. limit is needed: 1 to 1000. Check has_more.
      def bars(request, connection_id: nil) = read(stubs.history, :bars, request, connection_id || id)

      # The stored state of a trading command. The service keeps it under the connection that sent the trade.
      # Without connection_id: it asks on the connection this object used for that request id, else on the current one.
      def get_command(operation, client_request_id, connection_id: nil, timeout: nil)
        request = PB::GetCommandRequest.new(operation: needed(operation, "operation"), client_request_id: needed(client_request_id, "client_request_id"))
        read(stubs.trading, :get_command, request, connection_id || sent_trade(client_request_id)&.connection_id || id, timeout)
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
          raise "This account object is closed." if @closed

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

      # Runs one gRPC operation on a thread of its own and waits for it. An exception thrown into the caller's thread
      # (Timeout, Thread#raise, Ctrl+C) then never interrupts gRPC in the middle of its work; it cancels the call instead.
      def execute(stub, method, request, headers, deadline)
        operation = stub.public_send(method, request, metadata: headers, deadline: deadline, return_op: true)
        worker = Thread.new do
          Thread.current.report_on_exception = false
          operation.execute
        end
        reply = worker.value
        raise ApiException.new("INTERNAL", "the service sent no answer", CODES::INTERNAL) if reply.nil?

        reply
      rescue Google::Protobuf::ParseError
        raise ApiException.new("INTERNAL", "the answer of the service could not be read", CODES::INTERNAL)
      ensure
        stop(operation, worker) if worker&.alive?
      end

      def stop(operation, worker)
        operation.cancel
        worker.join(1)
      rescue GRPC::BadStatus, GRPC::Core::CallError
        nil # the cancelled call
      end

      def once(stub, method, request, connection_id)
        execute(stub, method, request, metadata(connection_id), Time.now + @call_timeout)
      rescue GRPC::BadStatus => e
        raise failed(e, connection_id)
      end

      def read(stub, method, request, connection_id, timeout = nil)
        attempt = 1
        begin
          execute(stub, method, request, metadata(connection_id), Time.now + (timeout || @call_timeout))
        rescue GRPC::BadStatus => e
          raise failed(e, connection_id) if e.code != CODES::UNAVAILABLE || attempt >= READ_TRIES

          sleep(0.25 * attempt)
          attempt += 1
          retry
        end
      end

      def failed(error, connection_id)
        ApiException.from_status(error).tap { |e| e.connection_id = connection_id }
      end

      def trade(operation, method, type, request, id_field, connection_id)
        raise TypeError, "expected #{type.name}, got #{request.class}" unless request.is_a?(type)

        needed(request[id_field.to_s], id_field)
        used = connection_id || id
        copy = Google::Protobuf.deep_copy(request) # the caller's request is never changed
        copy.client_request_id = request_id = self.class.request_id(copy.client_request_id)
        stub = stubs.trading
        headers = metadata(used)
        deadline = Time.now + @call_timeout
        remember(request_id, SentTrade.new(operation, used, request.is_a?(PB::PlaceOrderRequest) && request.type != "market"))
        # From here on the request may be on its way. Whatever goes wrong, it is never sent again.
        settled = false
        begin
          reply = execute(stub, method, copy, headers, deadline)
          settled = true
          reply
        rescue GRPC::BadStatus => e
          settled = true
          raise TradeOutcomeUnknown.new(operation, request_id, e.code, used) unless ApiException.refusal?(e)

          raise failed(e, used).tap { |refused| refused.client_request_id = request_id }
        rescue ApiException => e
          settled = true
          raise TradeOutcomeUnknown.new(operation, request_id, e.status_code, used)
        ensure
          # Timeout, Thread#raise or Ctrl+C. Not passed on as it is: the caller would lose the request id of a trade that may have happened.
          unless settled || Interrupted.killed?
            raise TradeOutcomeUnknown.new(operation, request_id, CODES::CANCELLED, used), cause: Interrupted.error
          end
        end
      end

      def remember(request_id, trade)
        @mutex.synchronize do
          @trades.delete(request_id)
          @trades[request_id] = trade
          @trades.shift if @trades.size > REMEMBERED_TRADES
        end
      end

      def open_connection(wanted, chosen)
        grant, account_id = wanted
        was_open = may_be_open(wanted, chosen)
        begin
          reply = once(stubs.connection, :connect, PB::ConnectRequest.new(grant_id: grant, account_id: account_id), chosen)
        rescue ApiException => e
          forget(chosen) if !was_open && e.cause.is_a?(GRPC::BadStatus) && ApiException.refusal?(e.cause)
          e.connection_id = chosen
          raise
        end
        return reply.data unless reply.data.nil? || reply.data.id.empty?

        raise ApiException.new("INTERNAL", "the service answered without a connection id", CODES::INTERNAL).tap { |e| e.connection_id = chosen }
      end

      def may_be_open(wanted, chosen)
        @mutex.synchronize do
          @unanswered[wanted] = chosen
          known = @open_ids.include?(chosen)
          @open_ids << chosen unless known
          known
        end
      end

      def forget(connection_id)
        @mutex.synchronize do
          @open_ids.delete(connection_id)
          @unanswered.delete_if { |_, waiting| waiting == connection_id }
        end
      end

      def subscribe(name, method, request, on_reconnect, connection_id, &block)
        used = connection_id || id
        started = lambda do |stream|
          @mutex.synchronize do
            raise "This account object is closed." if @closed

            @streams << stream
          end
        end
        finished = ->(stream) { @mutex.synchronize { @streams.delete(stream) } }
        stream = EventStream.new(name, @stream_silence, on_reconnect, started, finished) do
          stubs.streams.public_send(method, request, metadata: metadata(used), return_op: true)
        end
        block ? stream.each(&block) : stream
      end

      def needed(value, name)
        raise ArgumentError, "#{name} must be a text that is not empty" unless value.is_a?(String) && !value.empty?

        value
      end

      def guid(value)
        raise ArgumentError, "The connection id must be a GUID." unless value.empty? || value.match?(GUID)

        value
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
