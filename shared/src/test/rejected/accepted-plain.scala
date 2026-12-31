//> using scala 3.10.1
// The control, where captures are not checked: a server's connections in code that says nothing of captures, with a
// scope that is typed as no more than a scope. This one compiles.
import gears.async.*
import gears.async.streams.Scope
import gears.async.streams.net.{Connection, StreamServer}

def first(server: StreamServer)(using Scope, Async): Connection = server.accept()
def sized(connecting: (Scope, Async) ?=> Connection)(using Async): Int = Scope { connecting.read().size }
def use(server: StreamServer)(using Async): Unit =
  Scope:
    println(sized(server.accept()))
    println(scala.util.Try(Scope(server.accept().read())))
    println(first(server).read())
    println(Scope.extend(server.accept()).read())
