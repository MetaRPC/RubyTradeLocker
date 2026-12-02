# frozen_string_literal: true

# The rules about money and streams, one group of tests each.
require_relative "test_client"

module TradeLockerTests
  class ConnectionRuleTest < FakeServiceTest
    def setup
      super
      @account.authenticate(PB::AuthenticationRequest.new)
      @first = @account.connect("42").id
      @second = nil
      @state.symbols_of = Hash.new([%w[41 EURUSD], %w[7 XAUUSD]]).merge(@first => [%w[7 EURUSD]])
      @state.positions = [%w[p1 7 1000], %w[p2 41 5]]
    end

    def move = @second = @account.connect("43").id
    def sent_on(method) = @state.metadata[method]["id"]

    def test_symbols_belong_to_their_connection
      @sugar.buy_market("EURUSD", 1)
      assert_equal ["7", @first], [@state.requests["OrderSend"].symbol_id, sent_on("OrderSend")]
      move
      @sugar.buy_market("EURUSD", 1)
      assert_equal ["41", @second], [@state.requests["OrderSend"].symbol_id, sent_on("OrderSend")]
      assert_equal %w[p2], @service.positions("EURUSD").map(&:id)
      assert_equal %w[p1], @service.positions("EURUSD", connection_id: @first).map(&:id)
      assert_equal "7", @service.symbol("EURUSD", connection_id: @first).id
      assert_equal 2, @state.count("Symbols"), "each list is read once"
    end

    def test_an_order_that_is_being_prepared_stays_on_its_connection
      @state.symbols_delay = 0.5
      thread = background { @sugar.buy_market("EURUSD", 1) }
      wait_until { @state.count("Symbols") == 1 }
      move
      thread.value
      assert_equal ["7", @first], [@state.requests["OrderSend"].symbol_id, sent_on("OrderSend")]
    end

    def test_closes_stay_on_the_connection_where_they_began
      @account.singleton_class.prepend(Module.new do
        def opened_orders(**)
          found = super
          connect("43")
          found
        end
      end)
      @sugar.close("p1")
      assert_equal @first, sent_on("PositionClose")
      @account.connect("42")
      began = @account.id
      results = @sugar.close_all
      assert_equal 2, results.size
      assert_equal began, sent_on("PositionClose")
      @state.trade_state = :COMPLETED
      @state.position_after_trade = %w[p9 7 1]
      began = @account.id
      @state.symbols_of = Hash.new([%w[7 EURUSD]])
      @sugar.buy_market_and_wait("EURUSD", 1)
      assert_equal began, sent_on("OrderSend")
    end

    def test_the_retries_of_a_read_stay_on_their_connection
      @state.fail_reads = 2
      thread = background { @account.symbols }
      wait_until { @state.count("Symbols") >= 1 }
      move
      thread.value
      assert_equal [3, @first], [@state.count("Symbols"), sent_on("Symbols")]
    end

    def test_a_stream_stays_on_its_connection
      @state.end_streams = 1
      seen = []
      stream = @account.on_quotes("7", on_reconnect: ->(_) { move })
      stream.each do
        seen << sent_on("OnQuotes")
        break if seen.size == 2
      end
      assert_equal [@first, @first], seen
      refute_equal @first, @account.id
      @account.on_quotes("7", connection_id: @first) { break }
      assert_equal @first, sent_on("OnQuotes")
      made = @account.on_quotes("7")
      before = @account.id
      @account.connect("44")
      made.first
      assert_equal before, sent_on("OnQuotes"), "the connection is taken when the stream is made"
    end

    def test_a_lost_trade_is_asked_about_on_its_own_connection
      @state.trade_failure = CODES::UNAVAILABLE
      e = refused(SDK::TradeOutcomeUnknown) { @sugar.buy_market("EURUSD", 1) }
      assert_equal @first, e.connection_id
      move
      assert_equal :COMPLETED, @service.resolve_outcome(e).state
      assert_equal @first, sent_on("GetCommand")
      @account.get_command("OrderSend", e.client_request_id)
      assert_equal @first, sent_on("GetCommand"), "the object remembers where the trade was sent"
      assert_equal @first, @account.connection_of("OrderSend", e.client_request_id)
      @account.get_command("OrderSend", "of-another-program")
      assert_equal @second, sent_on("GetCommand")
      @account.get_command("OrderSend", "of-another-program", connection_id: "c-3")
      assert_equal "c-3", sent_on("GetCommand")
    end

    def test_a_command_is_waited_for_on_its_own_connection
      command = @sugar.buy_market("EURUSD", 1)
      move
      @service.wait_for_result(command)
      assert_equal @first, sent_on("GetCommand")
    end

    def test_connecting_again_keeps_the_earlier_id_so_it_can_be_disconnected
      move
      assert_equal [@first, @second], @account.connection_ids
      @account.disconnect(@first)
      assert_equal [@first, [@second], @second], [sent_on("Disconnect"), @account.connection_ids, @account.id]
      @account.disconnect
      assert_equal [@second, []], [sent_on("Disconnect"), @account.connection_ids]
      move
      @state.disconnect_unknown = true
      assert_equal "TERMINAL_INSTANCE_NOT_FOUND", refused { @account.disconnect }.code
      assert_empty @account.connection_ids
    end

    def test_a_lost_connect_is_repeated_with_the_same_id
      @state.fail_all = CODES::UNAVAILABLE
      e = refused { @account.connect("99") }
      assert_equal @state.connects.last, e.connection_id
      assert_includes @account.connection_ids, e.connection_id, "it may be open"
      assert_equal @first, @account.id
      @state.fail_all = nil
      assert_equal e.connection_id, @account.connect("99").id
      assert_equal 2, @account.connection_ids.size
      refute_equal e.connection_id, @account.connect("99").id, "a new connect is a new connection"
      assert_equal "explicit-no", assert_raises(ArgumentError) { @account.connect("99", connection_id: "explicit-no") } && "explicit-no"
      assert_equal GUID, @account.connect("99", connection_id: GUID).id
    end

    def test_an_interrupted_connect_is_remembered
      def (@state).saw(method, request, call)
        sleep(1) if method == "Connect"
        super
      end
      assert_raises(Timeout::Error) { Timeout.timeout(0.3) { @account.connect("99") } }
      assert_equal 2, @account.connection_ids.size
    end

    def test_a_refused_connect_does_not_forget_an_open_connection
      account = SDK::TradeLockerAccount.new("key-1", grpc_server: @server.address, id: GUID)
      account.connect("42", "grant-1")
      refused { account.connect("43", "wrong") }
      assert_equal [GUID], account.connection_ids
    ensure
      account&.close
    end
  end

  class SymbolRuleTest < FakeServiceTest
    def symbols(*list) = @state.symbols_of = Hash.new(list)

    def test_names_first_exact_then_the_only_one_in_any_case
      symbols(%w[16 Dup], %w[17 DUP], %w[1 EURUSD], %w[2 1], %w[3 日経225], %w[4 Same], %w[5 Same])
      { "Dup" => "16", "DUP" => "17", "eurusd" => "1", "1" => "2", "17" => "17", "日経225" => "3" }.each { |name, id| assert_equal id, @service.symbol(name).id, name }
      %w[dup Same same].each { |name| assert_equal "SYMBOL_AMBIGUOUS", refused { @service.symbol(name) }.code }
      assert_equal %w[1 5], [@service.symbol_by_id("1").id, @service.symbol_by_id("5").id]
      assert_equal "SYMBOL_NOT_FOUND", refused { @service.symbol_by_id("EURUSD") }.code
      assert_equal "SYMBOL_AMBIGUOUS", refused { @sugar.buy_market("dup", 1) }.code
      assert_equal 0, @state.count("OrderSend")
    end

    def test_a_miss_reads_the_list_once_more_and_an_empty_list_is_not_kept
      symbols
      refused { @service.symbol("EURUSD") }
      symbols(%w[1 EURUSD])
      assert_equal "1", @service.symbol("EURUSD").id
      symbols(%w[1 EURUSD], %w[2 NEWPAIR])
      assert_equal "2", @service.symbol("NEWPAIR").id
      assert_equal 3, @state.count("Symbols")
      refused { @service.symbol("NOPE") }
      assert_equal 4, @state.count("Symbols")
    end

    def test_an_error_before_the_trade_carries_the_request_id
      e = refused { @service.order("NOPE", "buy", "market", 1, client_request_id: "my-request-9") }
      assert_equal %w[SYMBOL_NOT_FOUND my-request-9], [e.code, e.client_request_id]
      refute_nil refused { @sugar.close("nope") }.client_request_id
    end
  end

  class WaitRuleTest < FakeServiceTest
    def lost(id = "request-1") = SDK::TradeOutcomeUnknown.new("OrderSend", id, CODES::UNAVAILABLE, "c-1")

    def test_waiting_goes_on_until_the_state_is_final
      @state.commands = %i[ACCEPTED DISPATCHING SUBMITTED EXECUTION_UNKNOWN]
      command = @sugar.buy_market("EURUSD", 1)
      assert_equal :SUBMITTED, command.state
      assert_equal :COMPLETED, @service.wait_for_result(command).state
      assert_equal 5, @state.count("GetCommand")
      %i[COMPLETED REJECTED EXPIRED_BEFORE_DISPATCH].each do |state|
        @state.reset
        assert_equal state, @service.wait_for_result(PB::Command.new(operation: "OrderSend", client_request_id: "request-1", state: state)).state
        assert_equal 0, @state.count("GetCommand")
      end
      assert_equal 1 - 1, @state.count("OrderSend")
    end

    def test_waiting_by_operation_and_request_id
      assert_equal :COMPLETED, @service.wait_for_result("PositionClose", "request-1", connection_id: "c-7").state
      assert_equal ["PositionClose", "c-7"], [@state.requests["GetCommand"].operation, @state.metadata["GetCommand"]["id"]]
      @state.command_missing = 99
      e = refused { @service.wait_for_result("PositionClose", "request-1", timeout: 3) }
      assert_equal ["NOT_FOUND", "request-1"], [e.code, e.client_request_id]
    end

    def test_waiting_goes_on_through_short_troubles
      @state.fail_commands = [[CODES::UNAVAILABLE, "SERVICE_STARTING: wait"]] * 4 + [[CODES::DEADLINE_EXCEEDED, ""], [CODES::FAILED_PRECONDITION, "RATE_LIMITED"], [CODES::RESOURCE_EXHAUSTED, "busy"], [CODES::INTERNAL, ""]]
      assert_equal :COMPLETED, @service.wait_for_result("OrderSend", "request-1").state
      assert_equal 9, @state.count("GetCommand")
      @state.fail_commands = [[CODES::UNAUTHENTICATED, "API_KEY_INVALID: no"]]
      assert_equal "API_KEY_INVALID", refused { @service.wait_for_result("OrderSend", "request-1") }.code
    end

    def test_waiting_never_claims_success
      @state.command_state = :EXECUTION_UNKNOWN
      assert_equal :EXECUTION_UNKNOWN, @service.wait_for_result("OrderSend", "request-1", timeout: 3).state
      @state.command_state = :SUBMITTED
      assert_equal :SUBMITTED, @service.wait_for_result("PositionClose", "request-1", timeout: 3).state
      assert_operator @state.count("GetCommand"), :>=, 4
    end

    def test_a_resting_order_is_not_waited_for
      @state.command_state = :SUBMITTED
      command = @sugar.buy_limit("EURUSD", 1, BigDecimal("1.1"))
      started = Time.now
      assert_equal :SUBMITTED, @service.wait_for_result(command).state
      assert_equal :SUBMITTED, @service.resolve_outcome(SDK::TradeOutcomeUnknown.new("OrderSend", command.client_request_id, 14, "")).state
      assert_operator Time.now - started, :<, 10
      market = @sugar.buy_market("EURUSD", 1)
      assert_equal :SUBMITTED, @service.wait_for_result(market, timeout: 3).state
      assert_operator @state.count("GetCommand"), :>=, 3, "a market order does not rest"
    end

    def test_resolve_keeps_the_original_error_when_the_service_cannot_be_asked
      @state.fail_commands = [[CODES::UNAVAILABLE, ""]] * 99
      original = lost
      assert_same original, refused(SDK::TradeOutcomeUnknown) { @service.resolve_outcome(original, timeout: 1) }
      @state.fail_commands = [[CODES::NOT_FOUND, "TERMINAL_INSTANCE_NOT_FOUND: gone"]] * 99
      assert_same original, refused(SDK::TradeOutcomeUnknown) { @service.resolve_outcome(original, timeout: 1) }
    end

    # A proxy page or a reset stream says nothing about the order, and neither does a refused question.
    def test_resolve_never_turns_a_lost_order_into_a_refusal
      made_up = [[CODES::PERMISSION_DENIED, "Received http2 header with status: 403"], [CODES::UNIMPLEMENTED, "Received http2 header with status: 404"],
                 [CODES::PERMISSION_DENIED, "Stream removed (RST_STREAM (Received RST_STREAM with error code 12))"], [CODES::PERMISSION_DENIED, ""]]
      @state.fail_commands = made_up.dup
      assert_equal :COMPLETED, @service.resolve_outcome(lost).state, "it asks again"
      @state.fail_commands = made_up.dup
      assert_equal :COMPLETED, @service.wait_for_result("OrderSend", "request-1").state
      @state.fail_commands = [[CODES::PERMISSION_DENIED, "INSUFFICIENT_FUNDS: no"]]
      original = lost
      e = refused(SDK::TradeOutcomeUnknown) { @service.resolve_outcome(original) }
      assert_same original, e
      assert_equal "INSUFFICIENT_FUNDS", e.cause.code
    end

    def test_resolve_takes_a_command_and_says_still_unknown
      @state.command_state = :EXECUTION_UNKNOWN
      command = PB::Command.new(operation: "PositionClose", client_request_id: "request-1", state: :EXECUTION_UNKNOWN)
      assert_equal :EXECUTION_UNKNOWN, @service.resolve_outcome(command, timeout: 3).state
      @state.command_state = :COMPLETED
      assert_equal :COMPLETED, @service.resolve_outcome(command).state
    end

    def test_no_record_is_said_only_after_asking_for_a_while
      @state.command_missing = 999
      started = Time.now
      assert_nil @service.resolve_outcome(lost)
      assert_operator Time.now - started, :>, 4
      assert_equal "c-1", @state.metadata["GetCommand"]["id"]
    end

    def test_resolve_never_sends_a_trade
      @service.resolve_outcome(lost)
      assert_empty @state.calls.keys & TRADES.keys
    end
  end

  class MarketRuleTest < FakeServiceTest
    def test_the_real_size_is_shown
      @state.position_after_trade = %w[p9 7 500]
      result = @sugar.buy_market_and_wait("EURUSD", 1000)
      assert_equal [:COMPLETED, "p9", 500, 500, true, nil, nil], [result.command.state, result.position_id, result.size, result.filled, result.checked, result.warning, result.error]
      assert_equal 1, @state.count("OrderSend")
    end

    def test_a_sell_finds_the_position_the_broker_named
      @state.position_after_trade = ["p9", "7", "20", "sell"]
      result = @sugar.sell_market_and_wait("EURUSD", 20)
      assert_equal ["p9", 20, 20, :new, "sell"], [result.position_id, result.size, result.filled, result.origin, @state.requests["OrderSend"].side]
    end

    def test_a_position_that_grew_tells_how_much
      @state.positions = [%w[p9 7 100]]
      @state.position_after_trade = %w[p9 7 130]
      def (@state).trade(operation, request, call) = super.tap { self.positions = [%w[p9 7 130]] }
      result = @sugar.buy_market_and_wait("EURUSD", 30)
      assert_equal [130, 30, :existed], [result.size, result.filled, result.origin]
    end

    def test_filled_is_not_told_when_the_side_does_not_match
      @state.positions = [["p9", "7", "1000", "buy"]]
      # The last one: 100 bought, 600 sold, so 500 are sold now. Their difference of 400 is not what was filled.
      [[%w[p9 7 400 buy], "1000"], [%w[p9 7 2000 sell], "1000"], [%w[p9 7 500 sell], "100"]].each do |after, was|
        @state.positions = [["p9", "7", was, "buy"]]
        @state.define_singleton_method(:trade) { |operation, request, call| super(operation, request, call).tap { self.positions = [after] } }
        result = @sugar.sell_market_and_wait("EURUSD", 600)
        assert_equal ["p9", :existed, nil], [result.position_id, result.origin, result.filled], after.inspect
      end
    end

    def test_no_position_gives_a_warning_and_nothing_hangs
      @state.trade_state = :COMPLETED
      result = @sugar.buy_market_and_wait("EURUSD", 1000)
      assert_equal [nil, nil, nil], [result.position_id, result.size, result.filled]
      assert_includes result.warning, "check your account"
      assert_raises(ArgumentError) { @sugar.protect(result.position_id, stop_loss: 1) }
    end

    def test_several_positions_are_not_guessed
      @state.command_state = :SUBMITTED
      @state.no_position_id = true
      def (@state).trade(operation, request, call) = super.tap { self.positions += [%w[a 7 1], %w[b 7 1]] }
      result = @sugar.buy_market_and_wait("EURUSD", 1, timeout: 0.5)
      assert_equal [nil, %w[a b]], [result.position, result.candidates.map(&:id)]
      assert_includes result.warning, "named none"
    end

    def test_a_refused_order_has_no_position_and_no_warning
      @state.trade_state = :REJECTED
      result = @sugar.buy_market_and_wait("EURUSD", 1)
      assert_equal [:REJECTED, nil, nil], [result.command.state, result.position, result.warning]
    end

    def test_an_error_after_the_order_is_kept_in_the_result
      def (@state).trade(operation, request, call) = super.tap { self.fail_all = GRPC::Core::StatusCodes::PERMISSION_DENIED }
      result = @sugar.buy_market_and_wait("EURUSD", 1)
      assert_equal [:SUBMITTED, CODES::PERMISSION_DENIED, false], [result.command.state, result.error.status_code, result.checked]
      assert_includes result.warning, "could not be read"
    end

    def test_a_timeout_after_the_order_is_not_swallowed_and_keeps_the_answer
      @state.commands = [:SUBMITTED] * 999
      e = refused(SDK::TradeOutcomeUnknown) { Timeout.timeout(5) { @sugar.buy_market_and_wait("EURUSD", 1) } }
      assert_equal [:SUBMITTED, e.client_request_id], [e.results[0].command.state, e.results[0].command.client_request_id]
      assert_equal @state.requests["OrderSend"].client_request_id, e.client_request_id
      assert_predicate e, :by_caller?
      assert_equal 1, @state.count("OrderSend")
    end

    def test_a_stop_after_the_order_goes_on
      [Interrupt, SystemExit, SignalException.new("TERM")].each do |stop|
        @state.commands = [:SUBMITTED] * 99
        @state.reset
        sent = 0
        thread = background do
          loop do
            @sugar.buy_market_and_wait("EURUSD", 1)
            sent += 1
          rescue => e # rubocop:disable Style/RescueStandardError
            sent = e
          end
        rescue Exception => e # rubocop:disable Lint/RescueException
          e
        end
        wait_until { @state.count("GetCommand") >= 1 }
        thread.raise(stop)
        e = thread.value
        assert_kind_of SDK::StoppedTrade, e
        assert_equal [@state.requests["OrderSend"].client_request_id, :SUBMITTED], [e.trade_outcome.client_request_id, e.trade_outcome.results[0].command.state]
        assert_equal [0, 1], [sent, @state.count("OrderSend")]
      end
    end

    def test_closing_the_account_after_the_order_keeps_the_request_id
      @state.commands = [:SUBMITTED] * 99
      thread = background { @sugar.buy_market_and_wait("EURUSD", 1) }
      wait_until { @state.count("GetCommand") >= 1 }
      @account.close
      e = refused(SDK::TradeOutcomeUnknown) { thread.value }
      assert_equal [@state.requests["OrderSend"].client_request_id, SDK::ClosedError], [e.client_request_id, e.cause.class]
    end

    def test_a_lost_order_keeps_its_request_id
      @state.trade_failure = CODES::UNAVAILABLE
      e = refused(SDK::TradeOutcomeUnknown) { @sugar.buy_market_and_wait("EURUSD", 1, client_request_id: "my-request-1") }
      assert_equal ["my-request-1", 1], [e.client_request_id, @state.count("OrderSend")]
    end
  end

  class CloseAllRuleTest < FakeServiceTest
    def setup
      super
      @state.positions = [%w[p1 7 1], %w[p2 7 2], %w[p3 7 3]]
    end

    # The second close fails in the given way.
    def second(failure = nil, state = nil)
      @state.define_singleton_method(:trade) do |operation, request, call|
        if request.position_id == "p2" && failure
          arrived(operation, request, call)
          raise GRPC::BadStatus.new_status_exception(*failure)
        end
        super(operation, request, call).tap { |c| c.state = state if request.position_id == "p2" && state }
      end
    end

    def test_it_goes_on_after_a_refusal
      second([CODES::PERMISSION_DENIED, "INSUFFICIENT_FUNDS: no"])
      seen = []
      results = @sugar.close_all { |r| seen << r }
      assert_equal results, seen
      assert_equal [[:SUBMITTED, nil], [nil, "INSUFFICIENT_FUNDS"], [:SUBMITTED, nil]], results.map { |r| [r.command&.state, r.error&.code] }
      assert_equal 3, results.map(&:client_request_id).uniq.size
      assert_equal results[1].client_request_id, results[1].error.client_request_id
      assert_equal 3, @state.count("PositionClose")
    end

    def test_it_stops_after_a_lost_answer
      second([CODES::UNAVAILABLE, ""])
      results = @sugar.close_all
      assert_equal [[true, false], [true, true], [false, false]], results.map { |r| [r.attempted, r.unknown?] }
      assert_equal 2, @state.count("PositionClose")
    end

    def test_it_stops_after_an_unknown_execution
      second(nil, :EXECUTION_UNKNOWN)
      results = @sugar.close_all
      assert_equal [:SUBMITTED, :EXECUTION_UNKNOWN, nil], results.map { |r| r.command&.state }
      assert_equal [true, true, false], results.map(&:attempted)
    end

    def test_a_timeout_is_not_swallowed_and_loses_no_result
      @state.trade_delay = 2
      e = refused(SDK::TradeOutcomeUnknown) { Timeout.timeout(3.2) { @sugar.close_all } }
      results = e.results
      assert_equal [[:SUBMITTED, false], [nil, true], [nil, false]], results.map { |r| [r.command&.state, r.unknown?] }
      assert_kind_of SDK::TradeOutcomeUnknown, results[1].error
      assert_equal @state.requests["PositionClose"].client_request_id, results[1].error.client_request_id
      assert_equal 2, @state.count("PositionClose")
    end

    def test_an_interrupt_between_two_closes_loses_no_result
      [->(_) { raise Class.new(Exception), "stop" }, ->(_) { raise IOError }, ->(_) { throw :out }].each do |leave|
        @state.reset
        sugar = SDK::TradeLockerSugar.new(@service)
        sugar.define_singleton_method(:close_one) do |result, *rest|
          leave.call(nil) if result.position_id == "p2"
          super(result, *rest)
        end
        sugar.singleton_class.send(:private, :close_one)
        e = begin
          catch(:out) { sugar.close_all }
        rescue Exception => e # rubocop:disable Lint/RescueException
          e
        end
        lost = e.is_a?(SDK::StoppedTrade) ? e.trade_outcome : e
        assert_kind_of SDK::TradeOutcomeUnknown, lost
        results = lost.results
        assert_equal results[0].client_request_id, lost.client_request_id
        assert_equal [:SUBMITTED, nil, nil], results.map { |r| r.command&.state }
        assert_equal [true, false, false], results.map(&:attempted)
        assert_equal 1, @state.count("PositionClose")
      end
    end

    def test_a_stop_goes_on_and_nothing_more_is_sent
      @state.trade_delay = 0.5
      sent = 0
      thread = background do
        loop do
          @sugar.close_all
          sent += 1
          @sugar.buy_market("EURUSD", 1)
        rescue => e # rubocop:disable Style/RescueStandardError
          sent = e
        end
      rescue Exception => e # rubocop:disable Lint/RescueException
        e
      end
      @state.started.pop(timeout: 5)
      @state.started.pop(timeout: 5)
      thread.raise(Interrupt)
      e = thread.value
      assert_equal [Interrupt, 0], [e.class, sent]
      assert_equal [[:SUBMITTED, false], [nil, true], [nil, false]], e.trade_outcome.results.map { |r| [r.command&.state, r.unknown?] }
      assert_equal [2, 0], [@state.count("PositionClose"), @state.count("OrderSend")]
    end

    def test_a_stop_before_anything_was_sent_goes_on_as_it_is
      @state.symbols_delay = 1
      e = assert_raises(Timeout::Error) { Timeout.timeout(0.3) { @sugar.close_all("EURUSD") } }
      refute_kind_of SDK::TradeOutcomeUnknown, e
    end

    def test_the_callers_own_block_may_leave_as_it_likes
      assert_equal :left, @sugar.close_all { break :left }
      assert_raises(ZeroDivisionError) { @sugar.close_all { 1 / 0 } }
      assert_equal 2, @state.count("PositionClose")
    end
  end

  class StreamRuleTest < FakeServiceTest
    def resumes(status, detail)
      @state.stream_failure = [[status, detail]]
      told = []
      assert_equal [1], @account.on_quotes("7", on_reconnect: ->(r) { told << r }).first(1).map(&:sequence)
      assert_equal 2, @state.count("OnQuotes")
      told[0]
    end

    { "internal" => [13, ""], "unknown" => [2, "Exception"], "cancelled" => [1, "Stream removed"], "resource" => [8, "Trade consumer is too slow; resynchronize."],
      "unavailable" => [14, "Provider unavailable"], "rate" => [9, "RATE_LIMITED"], "busy" => [8, "AUTHORITY_BUSY: wait"],
      "overflow" => [9, "TRADE_HISTORY_OVERFLOW_RESYNCHRONIZE"], "resync" => [9, "ACCOUNT_RESYNCHRONIZATION_REQUIRED"] }.each do |name, (status, detail)|
      define_method("test_a_stream_subscribes_again_after_#{name}") do
        assert_equal ["OnQuotes", status], resumes(status, detail).then { |r| [r.stream, r.error.status_code] }
      end
    end

    { "reauthentication" => [9, "REAUTHENTICATION_REQUIRED"], "gone" => [5, "TERMINAL_INSTANCE_NOT_FOUND: gone"], "internal with a reason" => [13, "BROKEN_STATE: x"],
      "funds" => [7, "INSUFFICIENT_FUNDS: x"], "argument" => [3, "bad"], "key" => [16, "API_KEY_INVALID: x"] }.each do |name, (status, detail)|
      define_method("test_a_stream_ends_after_#{name.tr(' ', '_')}") do
        @state.stream_failure = [[status, detail]]
        e = refused { @account.on_quotes("7") { flunk } }
        assert_equal [status, 1], [e.status_code, @state.count("OnQuotes")]
      end
    end

    def test_a_silent_stream_is_opened_again
      @state.silent_streams = 1
      @account.stream_silence = 3
      told = []
      assert_equal [1, 1, 2], @account.on_quotes("7", on_reconnect: ->(r) { told << r.code }).first(3).map(&:sequence)
      assert_equal ["STREAM_SILENT"], told
      assert_equal 45, SDK::TradeLockerAccount.new("k").stream_silence
    end

    def test_slow_reading_is_not_silence
      @account.stream_silence = 0.3
      told = []
      @account.on_quotes("7", on_reconnect: ->(r) { told << r.code }).each do |event|
        sleep(0.6)
        break if event.sequence >= 2
      end
      assert_empty told
    end

    def test_the_wait_grows_until_an_event_arrives
      @state.stream_failure = [[14, ""]] * 3
      times = []
      @account.on_quotes("7", on_reconnect: ->(_) { times << Process.clock_gettime(Process::CLOCK_MONOTONIC) }).first
      waits = times.each_cons(2).map { |a, b| b - a }
      assert_operator waits[0], :>=, 0.49
      assert_operator waits[1], :>=, 0.99
    end

    def test_cancel_while_the_link_breaks_ends_quietly
      20.times do
        stream = @account.on_account
        thread = background { stream.each { nil } }
        sleep(0.05)
        @state.stream_failure = [[13, "BROKEN_STATE: x"]]
        stream.cancel
        thread.value
      end
    end
  end

  class ErrorRuleTest < Minitest::Test
    def error(code, detail) = SDK::ApiException.from_status(GRPC::BadStatus.new(code, detail))

    def test_a_single_token_is_the_code
      { "REAUTHENTICATION_REQUIRED" => "REAUTHENTICATION_REQUIRED", "RATE_LIMITED" => "RATE_LIMITED", "HTTP_401" => "HTTP_401", " HTTP_401 " => "HTTP_401",
        "API_KEY_INVALID: text" => "API_KEY_INVALID", "Command not found." => "FAILED_PRECONDITION", "TWO WORDS" => "FAILED_PRECONDITION",
        "AB" => "FAILED_PRECONDITION", "Mixed_CASE" => "FAILED_PRECONDITION", "" => "FAILED_PRECONDITION" }.each { |detail, code| assert_equal code, error(9, detail).code, detail }
      assert_predicate error(9, "HTTP_401"), :reason?
      refute_predicate error(9, "Command not found."), :reason?
      refute_predicate error(14, "UNAVAILABLE: text"), :reason?, "the name of the status is no reason"
    end

    def test_what_is_a_refusal
      refusal = ->(code, detail) { SDK::ApiException.refusal?(GRPC::BadStatus.new(code, detail)) }
      [[7, "API key does not allow trading."], [7, "API_KEY_READ_ONLY: x"], [8, "RATE_LIMITED"], [3, "limit"], [16, "Grant has been revoked."], [5, "Command not found."]]
        .each { |code, detail| assert refusal.call(code, detail), detail }
      [[7, ""], [8, "busy"], [7, "Stream removed (RST_STREAM (Received RST_STREAM with error code 12))"], [16, "Received http2 header with status: 401"],
       [12, "Received http2 header with status: 404"], [14, "API_X: y"], [13, "API_X: y"], [2, "API_X: y"], [1, "API_X: y"], [4, "API_X: y"], [15, "API_X: y"], [99, "API_X: y"]]
        .each { |code, detail| refute refusal.call(code, detail), "#{code} #{detail}" }
    end
  end

  class HelperRuleTest < FakeServiceTest
    def test_history_and_bars_send_a_limit_and_check_the_range
      @service.history(Time.at(100), Time.at(200))
      assert_equal [100_000, 200_000, 1000], @state.requests["History"].then { |r| [r.from_ms, r.to_ms, r.limit] }
      @service.bars("EURUSD", "H1", 1, 2, limit: 5)
      assert_equal ["7", "H1", 1, 2, 5], @state.requests["Bars"].then { |r| [r.symbol_id, r.period, r.from_ms, r.to_ms, r.limit] }
      @state.reset
      [[0, 32 * 86_400_000], [2, 1], [1, 1]].each { |from, to| assert_raises(ArgumentError) { @service.history(from, to) } }
      [0, 1001, 1.5, nil].each { |limit| assert_raises(ArgumentError) { @service.bars("EURUSD", "H1", 1, 2, limit: limit) } }
      assert_empty @state.calls
    end
  end
end
