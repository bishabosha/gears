//> using scala 3.10.1
// A pool is opened in a scope that ends after that of the client its connections are opened with: those it kept are
// released with the pool, when what they are made of has ended.
import language.experimental.captureChecking

import gears.async.*
import gears.async.streams.{Pool, Scope}

import scala.concurrent.duration.*

class Connection
class Client extends caps.SharedCapability:
  def connect()(using s: Scope^, a: Async^): Connection^{s, this} = Scope.bracket[{this}](Connection())(_ => ())

def client()(using s: Scope^, a: Async^): Client^{s} = Scope.bracket(Client())(_ => ())

def connections[X^](client: Client^)(using s: Scope.Of[X]^, a: Async^): Pool[String, Connection]^{s, client} =
  Pool[String, Connection](1.minute, 2)(_ => client.connect())
