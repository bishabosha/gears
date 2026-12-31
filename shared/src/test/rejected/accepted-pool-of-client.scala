//> using scala 3.10.1
// A pool of the connections of a client, in the client's scope, in one within it, and in one that is said to be. This
// one compiles.
import language.experimental.captureChecking

import gears.async.*
import gears.async.streams.{Pool, Scope}

import scala.concurrent.duration.*

class Connection
class Client extends caps.SharedCapability:
  def connect()(using s: Scope^, a: Async^): Connection^{s, this} = Scope.bracket[{this}](Connection())(_ => ())

def client()(using s: Scope^, a: Async^): Client^{s} = Scope.bracket(Client())(_ => ())

def connections[X^ <: {caps.any.only[caps.SharedCapability]}](client: Client^{X})(using
    s: Scope.Of[X]^,
    a: Async^
): Pool[String, Connection]^{s, client} =
  Pool[String, Connection](1.minute, 2)(_ => client.connect())

def used(lent: Client^)(using Async^): Unit =
  Scope:
    val mine = client()
    val pool = Pool[String, Connection](1.minute, 2)(_ => mine.connect())
    println(Scope(pool.lease("a").reused))
  Scope:
    val pool = Pool[String, Connection](1.minute, 2)(_ => lent.connect())
    println(Scope(pool.lease("a").reused))
  Scope:
    val pool = connections(lent)
    println(Scope(pool.lease("a").reused))
