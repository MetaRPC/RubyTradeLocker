# frozen_string_literal: true

# An in-process fake of the TradeLocker service. No test talks to the network.
if ENV["MRPC_TEST_INSTALLED"]
  require "metarpc_tradelocker"
else
  require_relative "../lib/metarpc_tradelocker"
end
require "minitest/autorun"
require "timeout"

module Fake
  PB = MetaRPC::TradeLocker::PB
  CODES = GRPC::Core::StatusCodes
  CONNECTION_ID = "0f8fad5b-d9cb-469f-a165-70867728950e"

  def self.decimal(text) = PB::DecimalValue.new(value: text)

  # What the fake service saw and how it should answer.
  class State
    attr_accessor :fail_reads, :fail_streams, :end_streams, :positions, :fail_all, :trade_failure, :trade_detail, :trade_delay, :trade_state, :command_state,
                  :command_missing, :connect_without_id, :symbols_of, :symbols_delay, :stream_failure, :silent_streams, :commands, :fail_commands,
                  :position_after_trade, :connects, :disconnect_unknown, :disconnect_broken, :disconnects, :fail_quotes, :connect_failure, :token_account, :connect_delay, :really_open, :events, :no_position_id
    attr_reader :metadata, :requests, :started, :streams_ended

    def initialize
      @mutex = Mutex.new
      @metadata = {}          # metadata of the last call per method
      @requests = {}          # last request per method
      @fail_reads = 0
      @fail_streams = 0
      @end_streams = 0        # how many quote streams end normally after one event
      @positions = [["p1", "7", "1000.50"], ["p2", "8", "0.00000001"]]
      @fail_all = nil         # status for every call that is not a trade
      @trade_failure = nil
      @trade_detail = ""
      @trade_delay = 0
      @trade_state = :SUBMITTED
      @command_state = :COMPLETED
      @command_missing = 0
      @symbols_of = Hash.new([%w[7 EURUSD]]) # symbols per connection id
      @symbols_delay = 0
      @stream_failure = nil   # [status, detail] of the first quote streams
      @silent_streams = 0     # how many quote streams stay silent after one event
      @commands = []          # states GetCommand answers, one after another, before command_state
      @fail_commands = []     # [status, detail] of the first GetCommand calls
      @position_after_trade = nil # added to the positions by a market order
      @connects = []          # ids Connect was asked with
      @disconnect_unknown = false
      @disconnect_broken = nil
      @disconnects = []
      @fail_quotes = 0
      @connect_failure = nil
      @connect_delay = 0
      @really_open = nil      # ids that are open, when a test wants to follow them
      @events = Queue.new
      @started = Queue.new    # one entry per trade that arrived
      @streams_ended = Queue.new
      reset
    end

    def reset = @calls = Hash.new(0)
    def count(method) = @mutex.synchronize { @calls[method] }
    def calls = @mutex.synchronize { @calls.dup }

    def arrived(method, request, call)
      @mutex.synchronize do
        @calls[method] += 1
        @requests[method] = request
        @metadata[method] = call.metadata
      end
    end

    def saw(method, request, call)
      arrived(method, request, call)
      raise GRPC::BadStatus.new_status_exception(fail_all, "SERVICE_STARTING: wait") if fail_all
    end

    # True as often as the counter says.
    def take(counter)
      @mutex.synchronize do
        left = public_send(counter)
        next false unless left.positive?

        public_send("#{counter}=", left - 1)
        true
      end
    end

    def trade(operation, request, call)
      arrived(operation, request, call)
      started << operation
      sleep(trade_delay) if trade_delay.positive?
      raise GRPC::BadStatus.new_status_exception(trade_failure, trade_detail) if trade_failure

      self.positions += [position_after_trade] if operation == "OrderSend" && position_after_trade
      self.positions -= [position_after_trade] if operation == "PositionClose" && position_after_trade
      PB::Command.new(client_request_id: request.client_request_id, operation: operation, state: trade_state, order_id: "o9", position_id: trade_state == :COMPLETED && !no_position_id ? "p9" : "")
    end
  end

  class Auth < PB::Authentication::Service
    def initialize(state) = @state = state

    def authenticate(request, call)
      @state.saw("Authenticate", request, call)
      PB::AuthenticationReply.new(grant_id: "grant-1", accounts: [PB::ProviderAccount.new(account_id: "42", account_number: "1001", currency: "USD")])
    end
  end

  class Connection < PB::Connection::Service
    def initialize(state) = @state = state

    def connect(request, call)
      @state.connects << call.metadata["id"]
      @state.saw("Connect", request, call)
      sleep(@state.connect_delay) if @state.connect_delay.positive?
      raise GRPC::BadStatus.new_status_exception(*@state.connect_failure) if @state.connect_failure

      @state.events << "connected"
      @state.really_open&.push(call.metadata["id"])
      raise GRPC::NotFound, "GRANT_NOT_FOUND: sign in again" if request.grant_id != "grant-1"
      return PB::ConnectionReply.new if @state.connect_without_id

      PB::ConnectionReply.new(data: PB::ConnectionData.new(id: call.metadata["id"] || CONNECTION_ID, account_id: request.account_id, environment: "demo"))
    end

    def connect_by_token(request, call)
      @state.saw("ConnectByToken", request, call)
      PB::ConnectionReply.new(data: PB::ConnectionData.new(id: CONNECTION_ID, account_id: @state.token_account.to_s))
    end

    def reconnect(request, call)
      @state.saw("Reconnect", request, call)
      PB::ReconnectReply.new(data: PB::ReconnectData.new(id: CONNECTION_ID, link_was_recreated: request.force_reconnection))
    end

    def disconnect(request, call)
      @state.disconnects << call.metadata["id"]
      @state.saw("Disconnect", request, call)
      @state.events << "disconnect"
      raise GRPC::NotFound, "TERMINAL_INSTANCE_NOT_FOUND: Connection not found" if @state.really_open && @state.really_open.delete(call.metadata["id"]).nil?
      raise GRPC::NotFound, "TERMINAL_INSTANCE_NOT_FOUND: Connection not found" if @state.disconnect_unknown == true || @state.disconnect_unknown == call.metadata["id"]
      raise GRPC::Internal, "broken" if @state.disconnect_broken && @state.disconnect_broken == call.metadata["id"]

      PB::Empty.new
    end
  end

  class Account < PB::AccountHelper::Service
    def initialize(state) = @state = state

    def account_summary(request, call)
      @state.saw("AccountSummary", request, call)
      PB::AccountSummaryReply.new(currency: "USD", balance: Fake.decimal("10000.12345678"))
    end

    def opened_orders(request, call)
      @state.saw("OpenedOrders", request, call)
      PB::Snapshot.new(positions: @state.positions.map do |id, symbol, quantity, side|
        PB::Position.new(id: id, symbol_id: symbol, quantity: quantity && Fake.decimal(quantity), side: side || "buy")
      end)
    end

    def history(request, call)
      @state.saw("History", request, call)
      PB::HistoryReply.new(deals: [PB::Deal.new(id: "d1")])
    end

    def journal(request, call)
      @state.saw("Journal", request, call)
      PB::JournalReply.new(entries: [PB::JournalEntry.new(kind: "connection")])
    end
  end

  class Market < PB::MarketInfo::Service
    def initialize(state) = @state = state

    def symbols(request, call)
      @state.saw("Symbols", request, call)
      raise GRPC::Unavailable, "SERVICE_STARTING: wait" if @state.take(:fail_reads)

      sleep(@state.symbols_delay) if @state.symbols_delay.positive?
      PB::InstrumentsReply.new(instruments: @state.symbols_of[call.metadata["id"]].map { |id, name| PB::Instrument.new(id: id, name: name, min_quantity: Fake.decimal("1000")) })
    end

    def symbol_info(request, call)
      @state.saw("SymbolInfo", request, call)
      PB::Instrument.new(id: request.symbol_id)
    end

    def quote(request, call)
      @state.saw("Quote", request, call)
      raise GRPC::FailedPrecondition, "RATE_LIMITED" if @state.take(:fail_quotes)

      PB::Quote.new(symbol_id: request.symbol_id, bid: Fake.decimal("1.10001"))
    end

    def required_margin(request, call)
      @state.saw("RequiredMargin", request, call)
      PB::RequiredMarginReply.new(currency: "USD", margin: Fake.decimal("33.30"))
    end
  end

  class Trading < PB::TradingHelper::Service
    def initialize(state) = @state = state

    def order_send(request, call) = @state.trade("OrderSend", request, call)
    def order_cancel(request, call) = @state.trade("OrderCancel", request, call)
    def order_modify(request, call) = @state.trade("OrderModify", request, call)
    def position_close(request, call) = @state.trade("PositionClose", request, call)
    def position_modify(request, call) = @state.trade("PositionModify", request, call)

    def get_command(request, call)
      @state.saw("GetCommand", request, call)
      status, detail = @state.fail_commands.shift
      raise GRPC::BadStatus.new_status_exception(status, detail) if status
      raise GRPC::NotFound, "Command not found." if @state.take(:command_missing)

      PB::Command.new(client_request_id: request.client_request_id, operation: request.operation, state: @state.commands.shift || @state.command_state, order_id: "o9", position_id: @state.no_position_id ? "" : "p9")
    end
  end

  class History < PB::QuoteHistory::Service
    def initialize(state) = @state = state

    def bars(request, call)
      @state.saw("Bars", request, call)
      PB::BarsReply.new(bars: [PB::Bar.new(timestamp_ms: 1)])
    end
  end

  class Streams < PB::SubscriptionService::Service
    def initialize(state) = @state = state

    def on_quotes(request, call)
      @state.saw("OnQuotes", request, call)
      fails = @state.take(:fail_streams)
      ends = @state.take(:end_streams)
      silent = @state.take(:silent_streams)
      failure = @state.stream_failure&.shift
      Enumerator.new do |events|
        raise GRPC::BadStatus.new_status_exception(*failure) if failure

        events << PB::StreamEvent.new(sequence: 1, kind: "quote", quote: PB::Quote.new(symbol_id: request.symbol_ids[0]))
        raise GRPC::Unavailable, "SERVICE_STARTING: wait" if fails
        next if ends

        sleep(30) if silent
        (2..).each do |sequence|
          sleep(0.05)
          events << PB::StreamEvent.new(sequence: sequence, kind: "quote", quote: PB::Quote.new(symbol_id: request.symbol_ids[0]))
        end
      end
    end

    def on_trade(request, call)
      @state.saw("OnTrade", request, call)
      raise GRPC::PermissionDenied, "INSUFFICIENT_FUNDS: top up"
    end

    # Never ends by itself.
    def on_account(request, call)
      @state.saw("OnAccount", request, call)
      ended = @state.streams_ended
      Enumerator.new do |events|
        (1..).each do |sequence|
          events << PB::StreamEvent.new(sequence: sequence, kind: "account")
          sleep(0.03)
        end
      ensure
        ended << true
      end
    end
  end

  class Capabilities < PB::Capabilities::Service
    def initialize(state) = @state = state

    def get_capabilities(request, call)
      @state.saw("GetCapabilities", request, call)
      PB::CapabilitiesReply.new(provider: "fake")
    end
  end

  # A message that is written as it is, so a test can answer with bytes nobody can read.
  RawBytes = Struct.new(:bytes) do
    def self.encode(message) = message.bytes
    def self.decode(bytes) = new(bytes)
  end

  class GarbageService
    include GRPC::GenericService
    self.marshal_class_method = :encode
    self.unmarshal_class_method = :decode
    self.service_name = PB::TradingHelper::Service.service_name
    rpc :OrderSend, PB::PlaceOrderRequest, RawBytes
  end

  # A trading service that answers OrderSend with bytes nobody can read.
  class GarbageTrading < GarbageService
    def initialize(state) = @state = state

    def order_send(request, call)
      @state.trade("OrderSend", request, call)
      RawBytes.new(([255] * 3).pack("C*"))
    end
  end

  # A running fake service.
  class Server
    attr_reader :state, :address

    def initialize(state, trading: Trading)
      @state = state
      @server = GRPC::RpcServer.new(pool_size: 20, poll_period: 0.2, pool_keep_alive: 0.2, server_args: { "grpc.so_reuseport" => 0 })
      port = @server.add_http2_port("127.0.0.1:0", :this_port_is_insecure)
      [Auth, Connection, Account, Market, trading, History, Streams, Capabilities].each { |service| @server.handle(service.new(state)) }
      @address = "http://127.0.0.1:#{port}"
      @thread = Thread.new { @server.run }
      @server.wait_till_running
    end

    def stop
      return if @stopped

      @stopped = true
      @server.stop
      @thread.join(10)
    end
  end
end
