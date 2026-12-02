# frozen_string_literal: true

# Shared by the examples: signs in, lets you choose a DEMO account, connects it, runs one example, disconnects.
#
# Settings come from environment variables:
#   MRPC_API_KEY              your key from https://mrpc.pro/my (without it the key TRIAL is used)
#   MRPC_GRPC_SERVER          another server, for tests only
#   TRADELOCKER_EMAIL         your TradeLocker sign-in
#   TRADELOCKER_PASSWORD
#   TRADELOCKER_SERVER        the broker server name
#   TRADELOCKER_ACCOUNT_NUMBER    the demo account to use; without it you are asked
require_relative "../lib/metarpc_tradelocker" unless defined?(MetaRPC::TradeLocker::TradeLockerAccount) # Bundler alone loads only the version

module SignIn
  # Like puts, but a closed output (| head, a closed terminal) does not stop the clean-up.
  def self.say(text)
    $stdout.puts(text)
  rescue SystemCallError, IOError
    begin
      $stderr.puts(text) # rubocop:disable Style/StderrPuts
    rescue SystemCallError, IOError
      nil
    end
  end

  def self.main
    account = MetaRPC::TradeLocker::TradeLockerAccount.new(grpc_server: ENV.fetch("MRPC_GRPC_SERVER", nil))
    puts "Trial key: about 15 minutes. Do not trade unattended." if account.trial?
    sign_in(account)
    account.connect(choose(account.accounts).account_id)
    yield account
  rescue MetaRPC::TradeLocker::ApiException => e
    abort "#{e.code}: #{e.message}"
  rescue SignalException => e # Ctrl+C or a normal stop, also while it waits for the browser sign-in
    say("Stopped.")
    exit(128 + e.signo)
  ensure
    disconnect(account, hurry: in_a_hurry?(e)) if account
  end

  # A normal stop (TERM) or a closed terminal (HUP) gives a program only a few seconds. Ctrl+C gives time.
  def self.in_a_hurry?(stop) = stop.is_a?(SignalException) && stop.signo != Signal.list["INT"]

  # A second stop must not cut off the clean-up.
  def self.undisturbed
    old = (%w[INT TERM HUP] & Signal.list.keys).to_h { |name| [name, Signal.trap(name) { nil }] }
    yield
  ensure
    old&.each { |name, handler| Signal.trap(name, handler || "DEFAULT") }
  end

  # An open connection costs money until it is disconnected, so this runs in every case, also after Ctrl+C, a normal stop and a
  # closed terminal. In a hurry it waits 2 seconds at most, with the warning first.
  def self.disconnect(account, hurry: false)
    ids = account.connection_ids
    say("WARNING: the connection stays open and costs money if the program is ended now.") if hurry && !ids.empty?
    failed = undisturbed do
      work = Thread.new { account.disconnect_all }
      work.join(hurry ? 2 : nil) ? work.value : ids
    end
    say("WARNING: #{failed.size} connection(s) may still be open and cost money.") unless failed.empty?
  ensure
    account.close
  end

  def self.sign_in(account)
    names = %w[TRADELOCKER_EMAIL TRADELOCKER_PASSWORD TRADELOCKER_SERVER]
    missing = names.select { |name| ENV.fetch(name, "").empty? }
    abort "Set these environment variables: #{missing.join(', ')}" unless missing.empty?

    account.authenticate_with_password(*names.map { |name| ENV.fetch(name) })
  end

  # Shows the accounts and returns the demo account you choose.
  def self.choose(accounts)
    abort "There is no account in this sign-in." if accounts.empty?

    accounts.each { |a| puts "#{a.account_number}  #{a.name}  #{a.currency}  #{a.live ? 'LIVE, cannot be used here' : 'demo'}" }
    wanted = ENV.fetch("TRADELOCKER_ACCOUNT_NUMBER", "")
    if wanted.empty?
      print "Account number to use: "
      wanted = $stdin.gets.to_s.strip
    end
    chosen = accounts.find { |a| a.account_number == wanted } || abort("That is not one of the accounts above.")
    abort "That is a live account. The examples use demo accounts only." if chosen.live

    chosen
  end
end
