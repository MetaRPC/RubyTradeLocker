# frozen_string_literal: true

require "google/protobuf"
require_relative "errors"

module MetaRPC
  module TradeLocker
    # Told to on_reconnect before a stream subscribes again. stream: OnQuotes, OnTrade or OnAccount. code: why. error: the ApiException.
    StreamReconnect = Struct.new(:stream, :code, :error)

    # Holds the events that were not read yet. A newer event takes the place of an older one of the same kind, so a slow reader gets
    # the newest list, figures or price of a symbol and not old ones.
    class EventBuffer
      TIMEOUT = Object.new.freeze
      CLOSED = Object.new.freeze

      def initialize
        @mutex = Mutex.new
        @arrived = ConditionVariable.new
        @waiting = {}
        @closed = false
      end

      # False when nobody reads any more.
      def push(key, item)
        @mutex.synchronize do
          return false if @closed

          @waiting[key] = item
          @arrived.signal
        end
        true
      end

      # The next item, TIMEOUT when nothing arrived in time, or CLOSED.
      def pop(seconds)
        until_time = now + seconds
        @mutex.synchronize do
          until @closed || !@waiting.empty?
            left = until_time - now
            return TIMEOUT if left <= 0

            @arrived.wait(@mutex, left)
          end
          @closed ? CLOSED : @waiting.shift[1]
        end
      end

      def close
        @mutex.synchronize do
          @closed = true
          @waiting.clear
          @arrived.broadcast
        end
      end

      private

      def now = Process.clock_gettime(Process::CLOCK_MONOTONIC)
    end
    private_constant :EventBuffer

    # A live stream of events. Read it with each (or any Enumerable method), stop it with cancel.
    #
    # It belongs to the connection that was current when it was made, also after the account connected somewhere else.
    # Leaving the loop with break, return or an exception also ends the stream on the server.
    #
    # When your loop is slower than the stream you get the newest position list, the newest account figures and the newest price of
    # each symbol; older ones are left out, so sequence numbers can skip. timestamp_ms tells the time of an event.
    #
    # The stream opens again by itself after a short outage, when the service ends it normally (it does so on every update) and when
    # nothing arrived for 45 seconds. Event sequence numbers then start again. on_reconnect (when given) is called first with a
    # StreamReconnect, on the thread that reads the stream. An error in it is ignored, so it cannot stop the stream.
    class EventStream
      include Enumerable

      FIRST_WAIT = 0.5
      LONGEST_WAIT = 10.0
      FINISHED = Object.new.freeze
      CODES = GRPC::Core::StatusCodes
      # Reasons after which the service expects the client to subscribe again.
      AGAIN = %w[STREAM_ENDED STREAM_SILENT RATE_LIMITED AUTHORITY_BUSY TRADE_HISTORY_OVERFLOW_RESYNCHRONIZE ACCOUNT_RESYNCHRONIZATION_REQUIRED].freeze
      private_constant :FIRST_WAIT, :LONGEST_WAIT, :FINISHED, :CODES, :AGAIN

      # OnQuotes, OnTrade or OnAccount.
      attr_reader :name

      # Made by TradeLockerAccount; not meant to be called directly. +open+ starts one gRPC operation, +check+ raises when the connection is gone.
      def initialize(name, silence, on_reconnect, callbacks, &open)
        raise TypeError, "on_reconnect must have a call method" unless on_reconnect.nil? || on_reconnect.respond_to?(:call)

        @name = name
        @silence = silence
        @on_reconnect = on_reconnect
        @callbacks = callbacks
        @open = open
        @mutex = Mutex.new
        @wake = ConditionVariable.new
        @cancelled = false
        @running = false
      end

      # Yields each event until the stream is cancelled or fails. Returns self. Without a block it returns an Enumerator.
      def each(&block)
        return enum_for(:each) unless block_given?

        return self unless start

        begin
          run(&block)
          self
        ensure
          @callbacks[:finish].call(self)
          @mutex.synchronize { @running = false }
        end
      end

      # Stops the stream for good. Safe from any thread, also inside a Signal.trap handler. A running loop ends normally, without an error.
      def cancel
        @cancelled = true
        buffer, operation = @mutex.synchronize do
          @wake.broadcast
          [@buffer, @operation]
        end
        buffer&.close
        operation&.cancel
        nil
      rescue ThreadError
        # Ruby allows no mutex inside a trap handler.
        Thread.new { cancel }
        nil
      end
      alias close cancel

      # True after cancel.
      def cancelled? = @cancelled

      # Without the API key and the connection id.
      def inspect = "#<#{self.class.name} #{name}#{' cancelled' if @cancelled}>"
      alias to_s inspect

      private

      def run
        wait = FIRST_WAIT
        until @cancelled
          lost, cause = read_once do |event|
            wait = FIRST_WAIT # only an event proves that the stream works again
            yield event
          end
          break if lost.nil? || @cancelled
          raise lost, cause: cause unless subscribe_again?(lost)

          tell(lost)
          pause(wait)
          wait = [wait * 2, LONGEST_WAIT].min
        end
      end

      def start
        @mutex.synchronize do
          return false if @cancelled
          raise "This stream is already being read." if @running

          @running = true
        end
        begin
          @callbacks[:start].call(self)
        rescue StandardError
          @mutex.synchronize { @running = false }
          raise
        end
        true
      end

      def tell(lost)
        @on_reconnect&.call(StreamReconnect.new(name, lost.code, lost))
      rescue StandardError
        nil # a faulty callback must not stop the stream
      end

      def subscribe_again?(lost)
        return true if [CODES::UNAVAILABLE, CODES::RESOURCE_EXHAUSTED].include?(lost.status_code) || AGAIN.include?(lost.code)

        [CODES::INTERNAL, CODES::UNKNOWN, CODES::CANCELLED].include?(lost.status_code) && !lost.reason?
      end

      # Reads one subscription to its end. Returns why it ended and the error behind it, or nil when it was cancelled.
      def read_once
        buffer = EventBuffer.new
        operation = reader = nil
        @mutex.synchronize do
          return nil if @cancelled

          @buffer = buffer
          @operation = operation = @open.call
        end
        reader = start_reader(operation, buffer)
        loop_until_lost(buffer) { |event| yield event }
      ensure
        operation&.cancel
        buffer&.close
        stop(reader)
        @mutex.synchronize { @buffer = @operation = nil } # they hold the API key and the connection id
      end

      def loop_until_lost(buffer)
        while true
          item = buffer.pop(@silence)
          return nil if @cancelled || item.equal?(EventBuffer::CLOSED)

          case item
          when EventBuffer::TIMEOUT then return [gone("STREAM_SILENT", "nothing arrived for #{@silence} seconds"), nil]
          when FINISHED then return [gone("STREAM_ENDED", "the service ended the stream"), nil]
          when GRPC::BadStatus then return [ApiException.from_status(item), item]
          when Google::Protobuf::ParseError then return [ApiException.new("INTERNAL", "the answer of the service could not be read", CODES::INTERNAL), item]
          when Exception then raise item
          else
            @callbacks[:check].call
            yield item
          end
        end
      end

      def gone(code, text)
        ApiException.new(code, "#{code}: #{text}; subscribing again", code == "STREAM_ENDED" ? CODES::OK : CODES::UNAVAILABLE)
      end

      # gRPC runs on a thread of its own, so an exception thrown into the caller's thread never interrupts it in the middle of its work.
      def start_reader(operation, buffer)
        Thread.new do
          ended = begin
            operation.execute.each { |event| break unless buffer.push(key_of(event), event) }
            FINISHED
          rescue StandardError => e
            e
          end
          buffer.push(FINISHED, ended)
        end
      end

      def key_of(event)
        return [:quote, event.quote.symbol_id] if event.quote
        return :snapshot if event.snapshot
        return :account if event.account

        [:kind, event.kind]
      end

      def stop(reader)
        reader&.join(2)
      end

      def pause(seconds)
        until_time = now + seconds
        @mutex.synchronize do
          until @cancelled
            left = until_time - now
            break if left <= 0

            @wake.wait(@mutex, [left, 0.5].min)
          end
        end
      end

      def now = Process.clock_gettime(Process::CLOCK_MONOTONIC)
    end
  end
end
