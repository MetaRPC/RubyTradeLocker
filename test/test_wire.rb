# frozen_string_literal: true

# What really goes over the wire. gRPC can send a call again by itself: a retry or hedging policy from a service config, or its
# "transparent" retry after a refused stream. None of that may ever replay a trading call.
require_relative "fake"
require "json"
require "socket"

module TradeLockerWireTests
  SDK = MetaRPC::TradeLocker
  PB = SDK::PB
  ID = "my-request-1"
  TRADES = {
    order_send: PB::PlaceOrderRequest.new(client_request_id: ID, symbol_id: "7", side: "buy", type: "market", quantity: SDK.dec(1)),
    order_cancel: PB::CancelOrderRequest.new(client_request_id: ID, order_id: "o1"),
    order_modify: PB::ModifyOrderRequest.new(client_request_id: ID, order_id: "o1"),
    position_close: PB::ClosePositionRequest.new(client_request_id: ID, position_id: "p1", quantity: SDK.dec(1)),
    position_modify: PB::ModifyPositionRequest.new(client_request_id: ID, position_id: "p1")
  }.freeze
  NAMES = { order_send: "OrderSend", order_cancel: "OrderCancel", order_modify: "OrderModify", position_close: "PositionClose",
            position_modify: "PositionModify" }.freeze

  # A bare HTTP/2 server that reads each whole request, keeps its body and then does what the test says.
  class RawServer
    DATA = 0
    HEADERS = 1
    RST_STREAM = 3
    SETTINGS = 4
    PING = 6
    GOAWAY = 7
    END_STREAM = 1
    ACK = 1
    END_HEADERS = 4

    attr_reader :bodies, :address
    attr_writer :answer_pings

    def initialize(&answer)
      @answer = answer
      @bodies = Queue.new
      @answer_pings = true
      @listener = TCPServer.new("127.0.0.1", 0)
      @address = "http://127.0.0.1:#{@listener.local_address.ip_port}"
      @thread = Thread.new do
        loop { serve(@listener.accept) }
      rescue IOError, SystemCallError
        nil # stopped
      end
    end

    def stop
      @listener.close
      @thread.join(2)
    end

    def frame(socket, type, flags, stream, payload = "".b)
      socket.write([payload.bytesize >> 16, payload.bytesize & 0xffff, type, flags, stream].pack("CnCCN") + payload)
    end

    def reset(socket, stream, code) = frame(socket, RST_STREAM, 0, stream, [code].pack("N"))
    def go_away(socket) = frame(socket, GOAWAY, 0, 0, [0, 0].pack("NN"))

    # Headers without compression: a literal name and value each.
    def headers(socket, stream, pairs, flags)
      block = pairs.map { |name, value| "\x00".b + [name.bytesize].pack("C") + name.b + [value.bytesize].pack("C") + value.b }.join
      frame(socket, HEADERS, flags | END_HEADERS, stream, block)
    end

    private

    def serve(socket)
      Thread.new do
        read_frames(socket)
      rescue IOError, SystemCallError, NoMethodError
        nil # the connection ended
      ensure
        socket.close
      end
    end

    def read_frames(socket)
      socket.read(24) # the preface
      frame(socket, SETTINGS, 0, 0)
      bodies = Hash.new { |hash, stream| hash[stream] = "".b }
      while (head = socket.read(9))
        high, low, type, flags, stream = head.unpack("CnCCN")
        payload = socket.read((high << 16) | low)
        frame(socket, SETTINGS, ACK, 0) if type == SETTINGS && flags.nobits?(ACK)
        frame(socket, PING, ACK, 0, payload) if type == PING && flags.nobits?(ACK) && @answer_pings
        bodies[stream] << payload if type == DATA
        next unless [DATA, HEADERS].include?(type) && flags.anybits?(END_STREAM)

        @bodies << bodies[stream]
        @answer.call(self, socket, stream)
      end
    end
  end

  GRPC_OK = [[":status", "200"], ["content-type", "application/grpc"]].freeze
  LOST = {
    "a_refused_stream" => ->(server, socket, stream) { server.reset(socket, stream, 7) },
    "a_reset_stream" => ->(server, socket, stream) { server.reset(socket, stream, 8) },
    "a_dropped_connection" => ->(_, socket, _) { socket.close },
    "a_goaway" => lambda { |server, socket, _|
      server.go_away(socket)
      socket.close
    },
    "a_goaway_on_an_open_connection" => ->(server, socket, _) { server.go_away(socket) },
    "a_gateway_error_page" => ->(server, socket, stream) { server.headers(socket, stream, [[":status", "502"], ["content-type", "text/html"]], 1) },
    "a_gateway_timeout" => ->(server, socket, stream) { server.headers(socket, stream, [[":status", "504"], ["content-type", "text/html"]], 1) },
    "a_redirect" => ->(server, socket, stream) { server.headers(socket, stream, [[":status", "307"], ["location", "/elsewhere"]], 1) },
    "a_proxy_that_forbids" => ->(server, socket, stream) { server.headers(socket, stream, [[":status", "403"], ["content-type", "text/html"]], 1) },
    "a_proxy_that_wants_a_sign_in" => ->(server, socket, stream) { server.headers(socket, stream, [[":status", "401"], ["content-type", "text/html"]], 1) },
    "a_proxy_that_finds_nothing" => ->(server, socket, stream) { server.headers(socket, stream, [[":status", "404"], ["content-type", "text/html"]], 1) },
    "a_proxy_that_is_busy" => ->(server, socket, stream) { server.headers(socket, stream, [[":status", "429"], ["content-type", "text/html"]], 1) },
    "a_status_without_a_text" => ->(server, socket, stream) { server.headers(socket, stream, GRPC_OK + [["grpc-status", "7"]], 1) },
    "resource_exhausted_without_a_reason" => ->(server, socket, stream) { server.headers(socket, stream, GRPC_OK + [["grpc-status", "8"], ["grpc-message", "busy"]], 1) },
    "an_unknown_status_number" => ->(server, socket, stream) { server.headers(socket, stream, GRPC_OK + [["grpc-status", "99"], ["grpc-message", "WHAT: x"]], 1) },
    "enhance_your_calm" => ->(server, socket, stream) { server.reset(socket, stream, 11) },
    "inadequate_security" => ->(server, socket, stream) { server.reset(socket, stream, 12) },
    "missing_trailers" => ->(server, socket, stream) { server.headers(socket, stream, GRPC_OK, 1) },
    "trailers_without_a_status" => lambda { |server, socket, stream|
      server.headers(socket, stream, GRPC_OK, 0)
      server.headers(socket, stream, [["x-other", "1"]], 1)
    },
    "an_answer_that_is_too_large" => lambda { |server, socket, stream|
      server.headers(socket, stream, GRPC_OK, 0)
      server.frame(socket, RawServer::DATA, 0, stream, "\x00".b + [50_000_000].pack("N") + "x".b)
    },
    "an_ok_without_a_reply" => lambda { |server, socket, stream|
      server.headers(socket, stream, [[":status", "200"], ["content-type", "application/grpc"]], 0)
      server.headers(socket, stream, [["grpc-status", "0"]], 1)
    }
  }.freeze

  class WireTest < Minitest::Test
    LOST.each do |what, answer|
      define_method("test_a_trade_is_on_the_wire_exactly_once_after_#{what}") do
        TRADES.each do |method, request|
          raw = RawServer.new(&answer)
          account = SDK::TradeLockerAccount.new("key-1", grpc_server: raw.address, call_timeout: 3)
          begin
            e = assert_raises(SDK::TradeOutcomeUnknown) { account.public_send(method, request) }
            assert_equal [NAMES[method], ID], [e.operation, e.client_request_id]
            sleep(0.15)
            bodies = Array.new(raw.bodies.size) { raw.bodies.pop }
            assert_equal 1, bodies.size, "#{method} reached the server #{bodies.size} times"
            assert_includes bodies[0], ID, "the whole request was received"
          ensure
            account.close
            raw.stop
          end
        end
      end
    end
  end

  # A Connect that the network answered, not the service: the connection may be open and cost money.
  class LostConnectTest < Minitest::Test
    (LOST.keys - %w[resource_exhausted_without_a_reason]).each do |what|
      define_method("test_the_id_of_a_connect_is_kept_after_#{what}") do
        raw = RawServer.new(&LOST[what])
        account = SDK::TradeLockerAccount.new("key-1", grpc_server: raw.address, call_timeout: 3)
        e = assert_raises(SDK::ApiException) { account.connect("42", "grant-1") }
        assert_equal [e.connection_id], account.connection_ids
        sleep(0.1)
        assert_equal 1, raw.bodies.size
      ensure
        account&.close
        raw&.stop
      end
    end

    def test_a_real_refusal_forgets_the_id
      raw = RawServer.new { |server, socket, stream| server.headers(socket, stream, GRPC_OK + [["grpc-status", "8"], ["grpc-message", "SESSION_LIMIT_REACHED: x"]], 1) }
      account = SDK::TradeLockerAccount.new("key-1", grpc_server: raw.address)
      assert_equal "SESSION_LIMIT_REACHED", assert_raises(SDK::ApiException) { account.connect("42", "grant-1") }.code
      assert_empty account.connection_ids
    ensure
      account&.close
      raw&.stop
    end
  end

  # What the service really sent is a refusal, not an unknown outcome.
  class RefusalTest < Minitest::Test
    { "7" => "API_KEY_READ_ONLY: no trading", "16" => "API_KEY_INVALID: unknown", "8" => "RATE_LIMITED", "9" => "REAUTHENTICATION_REQUIRED",
      "3" => "client_request_id must be longer.", "6" => "client_request_id was used with a different payload.", "5" => "TERMINAL_INSTANCE_NOT_FOUND: gone",
      "12" => "Unknown command.", "10" => "Another call won." }.each do |status, text|
      define_method("test_status_#{status}_with_a_text_is_a_refusal") do
        raw = RawServer.new { |server, socket, stream| server.headers(socket, stream, GRPC_OK + [["grpc-status", status], ["grpc-message", text]], 1) }
        account = SDK::TradeLockerAccount.new("key-1", grpc_server: raw.address)
        e = assert_raises(SDK::ApiException) { account.order_send(TRADES[:order_send], connection_id: "c-1") }
        assert_instance_of SDK::ApiException, e
        assert_equal [status.to_i, ID, "c-1", text], [e.status_code, e.client_request_id, e.connection_id, e.message]
        assert_equal text[/\A[A-Z_]{3,}(?=:|\z)/] || SDK::ApiException::STATUS_NAMES[status.to_i], e.code
      ensure
        account&.close
        raw&.stop
      end
    end
  end

  # A link on which nothing moves any more: the ping finds it and the stream opens again.
  class DeadLinkTest < Minitest::Test
    class ImpatientAccount < SDK::TradeLockerAccount
      private

      def channel_args = super.merge("grpc.keepalive_time_ms" => 1000, "grpc.keepalive_timeout_ms" => 1000, "grpc.http2.ping_timeout_ms" => 1000)
    end

    def test_a_dead_link_is_noticed
      raw = RawServer.new { |server, socket, stream| server.headers(socket, stream, GRPC_OK, 0) }
      raw.answer_pings = false
      account = ImpatientAccount.new("key-1", grpc_server: raw.address)
      told = Queue.new
      thread = Thread.new { account.on_account(on_reconnect: ->(r) { told << r }) { nil } }
      lost = told.pop(timeout: 15)
      assert_equal [%w[OnAccount UNAVAILABLE]], [[lost&.stream, lost&.code]]
      account.close
      assert thread.join(5)
    ensure
      raw&.stop
    end
  end

  # Wants gRPC to repeat every call.
  class GreedyAccount < SDK::TradeLockerAccount
    attr_accessor :policy

    private

    def channel_args
      super.merge("grpc.service_config" => JSON.generate("methodConfig" => [{ "name" => [{}] }.merge(policy)]))
    end
  end

  class ServiceConfigTest < Minitest::Test
    {
      "retry" => { "retryPolicy" => { "maxAttempts" => 5, "initialBackoff" => "0.01s", "maxBackoff" => "0.02s", "backoffMultiplier" => 1,
                                      "retryableStatusCodes" => ["UNAVAILABLE"] } },
      "hedging" => { "hedgingPolicy" => { "maxAttempts" => 5, "hedgingDelay" => "0.01s", "nonFatalStatusCodes" => ["UNAVAILABLE"] } }
    }.each do |kind, policy|
      define_method("test_a_#{kind}_policy_in_a_service_config_cannot_replay_a_trade") do
        # Only an error and no headers before it: gRPC may repeat such a call.
        server = RawServer.new do |raw, socket, stream|
          raw.headers(socket, stream, [[":status", "200"], ["content-type", "application/grpc"], ["grpc-status", "14"]], 1)
        end
        account = GreedyAccount.new("key-1", grpc_server: server.address)
        account.policy = policy
        TRADES.each do |method, request|
          assert_raises(SDK::TradeOutcomeUnknown) { account.public_send(method, request) }
          sleep(0.15)
          assert_equal 1, Array.new(server.bodies.size) { server.bodies.pop }.size, method
        end
      ensure
        account&.close
        server&.stop
      end
    end
  end
end
