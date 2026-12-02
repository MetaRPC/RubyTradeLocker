# frozen_string_literal: true

require "bigdecimal"

module MetaRPC
  module TradeLocker
    DECIMAL_TEXT = /\A[+-]?\d+(\.\d+)?([eE][+-]?\d+)?\z/
    private_constant :DECIMAL_TEXT

    # Exact decimal text for a request. Takes BigDecimal or Integer; a Float is refused.
    def self.dec(value)
      raise TypeError, "use BigDecimal or Integer, not #{value.class}" unless value.is_a?(BigDecimal) || value.is_a?(Integer)
      raise ArgumentError, "the value must be a finite number" unless value.finite?

      text = value.is_a?(Integer) ? value.to_s : value.to_s("F").sub(/\.?0+\z/, "")
      PB::DecimalValue.new(value: text == "-0" ? "0" : text)
    end

    # The BigDecimal of a reply, or nil when the provider did not send it. nil never means zero.
    def self.to_decimal(value)
      return nil if value.nil? || value.value.empty?
      raise ArgumentError, "not a decimal: #{value.value.inspect}" unless value.value.match?(DECIMAL_TEXT)

      BigDecimal(value.value)
    end
  end
end
