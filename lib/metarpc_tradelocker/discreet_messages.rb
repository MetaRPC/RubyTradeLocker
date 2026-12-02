# frozen_string_literal: true

require_relative "errors"

module MetaRPC
  module TradeLocker
    # The generated messages that hold a password, a token, a grant or a connection id do not show them when they are printed, logged
    # or turned into JSON. The fields themselves, to_h and the class methods encode and encode_json work as always.
    [PB::AuthenticationRequest, PB::AuthenticationReply, PB::ConnectRequest, PB::ConnectionData, PB::ConnectionReply,
     PB::ReconnectData, PB::ReconnectReply].each do |message|
      message.include(Discreet)
      message.define_method(:inspect) { "#<#{self.class.name}>" }
    end
  end
end
