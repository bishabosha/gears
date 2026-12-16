# Lent elements: resource lifetimes of streams, checked by the compiler

Status: two models have been built (Scala 3.10.1, `language.experimental.captureChecking`). This branch,
`streams-accept` (2026-12-11), has the plain one with accepting as a resource, described first; `streams-plain` has
it with an `Owned` for each accepted connection, which is gone here. `streams-regions` has the scoped one, described
after it as it was written there. The sections from "The problem" on are the proposal and the first spike as they
were written, on 3.9.0.

## The eager scope, an experiment on `streams-scoped`

**There is no `Resource`.** Nothing stands for a thing not yet opened. What opens takes the scope it opens in,
implicitly, and returns the thing itself, open: `tcp.bind(address)(using s: Scope^, a: Async^): StreamServer^{s}`.
`Scope { ... }` opens a scope, runs its body, and closes what was opened in it, the last first, as `use` did.

| the plain model | here |
| --- | --- |
| `r.use(f)` | `Scope(f(open()))` |
| `Resource { a.acquire(); b.acquire() }` | a method that opens both; `Scope.extend { ... }` to close what it had opened at once if it fails |
| `r.stream(f)` | `Stream.scoped(f(open()))` |
| `server.accept: Resource[Connection]` | `server.accept()`, in a scope |
| `server.accepts.map(_.stream(serve))` | `server.sessions(serve)` |
| `Resource.bracket`, `Resource.onRelease` | `Scope.bracket` |

**What the checker holds to is the opener's own type.** In the plain model `use` lent its value (`f: (x: A^) => R`),
so the value was tracked whoever made the resource, checked or not. Here nothing stands between the opener and its
caller: a value is tracked only if the method that opened it says `^{s}`. So every opener has to be capture checked,
and the whole of the streams package now is: every file of `gears.async.streams`, `files` and `net`.

**A cleanup is always some value's.** There is no `onRelease`. `Scope.bracket(make)(close)` is the only way to have
something done when a scope ends, and it gives the value back as the scope's (`A^{s}`). So a checked opener cannot
leave the scope out of its result by forgetting to: what it returns is made of what `bracket` gave it. A server's
queue of connections accepted and not yet taken is such a value, and the server made of it is the scope's because of
it. What is not stopped is done on purpose: a cleanup attached to a value that is not the thing
(`Scope.bracket(())(_ => c.close())`).

**What checking the rest found.**

- The platform's buffers are the scope's: `IoSupport.buffers()` gives `Int ->{s} ByteBuffer`, so a pool made of it is
  `Buffers^{s}`, and a server, client or file made of the pool is the scope's for that reason too. A pool handed to
  another method is `Buffers^`.
- A datagram client's socket captures the client (`ConnectedDatagramSocket[A]^{s, this}`): it sends from the
  client's buffers, and so may not outlive the client, whichever scope it was connected in. A stream client's
  connection does not: it borrows its two buffers into its own scope and keeps nothing of the pool.
- `Scope.extend` is typed by what its value captures besides its scope (`extend[A, C^]`): a socket made over a pool that is
  the caller's captures the pool.
- How a client's datagram sockets are made was a function to a context function, which is not supported when the
  result depends on both (`(b: Buffers^, ...) -> (s: Scope^, a: Async^) ?-> X^{s, b}`). It is a trait with one method.
- A release is kept as a pure function (`Releases`), and `bracket` is where it is trusted to be.
- A stage is a method whose result names its input: `def writes(chunks: Stream[Chunk[Byte]]^): Stream[Nothing]^{chunks,
  this}`, `Text.lines(texts)`, `Text.decoding(charset)(chunks)`. `through` takes it as it is (`.through(c.writes)`,
  `.through(Text.decoding(UTF_8))`): the method becomes the function `through` wants. So no stage of the library has
  its function type written out any more.
- `Pipe` has a capture set for what the stage captures: `Pipe[-A, +B, C^]` is
  `(upstream: Stream[A]^) ->{C} Stream[B]^{upstream, C}`, and it is the type of `through`'s argument. With the set as
  a parameter the alias is usable from checked code, which the alias without one was not.

**Checked by.** `StreamScopeBehavior` on what happens, and `shared/src/test/rejected`: three controls, twenty-seven
rejected, the same three that leak and compile. New among the rejected: the scope itself returned from its body, a
closure that opens in it later, a server returned from the scope it was bound in, an opener whose result leaves the
scope out, and, now that they are tracked, a datagram socket, its stream of packets, a FIFO's end and a pool of
buffers returned from their scope, and a client's socket kept beyond the client. Something opened in a scope that has
ended, by code that is not checked, throws.

**Trusted.** Three `unsafeAssumePure` in `Scope.scala`: the value of `Scope.extend`, and `bracket`'s value and close.

**TLS on the scope** (`streams-scoped-tls`). A client and a server are opened in a scope (`Tls.client()`,
`Tls.server(context)`), and `secure` takes a connection that is open and gives one that is:
`secure(connection: Connection^, serverName)(using s: Scope^, a: Async^): SecureConnection^{s, connection, this}`. Its
type says the three things it must not outlive: the scope that ends it, the connection underneath, and the client or
server whose buffers it encrypts in. There is no form that takes something not yet opened: `client.connect(host, port)`
opens and secures as one (`Scope.extend`), and a server's session is
`listener.sessions(c => Stream.scoped(serve(server.secure(c))))`. `Tls.scala`, `Context.scala`, `Engine.scala` and
`Secured.scala` are capture checked; each platform's `Platform.scala` is not, and is behind them. For this
`StreamServer.sessions` takes a function that captures (`sessions[B, C^]`), as a session that secures captures the
server it secures with. Its cases (`tls/shared/src/test/rejected`): one control, six rejected, a secured connection
kept, returned, emitted by its own stream, kept beyond the connection underneath or beyond its client, and an opener
that leaves the connection underneath out of its type.

**What it costs.**

- A thing to be opened later, handed to another method, is a context function,
  `(s: Scope^, a: Async^) ?=> Connection^{s}`: the resource again, without a name, and it cannot be given to an
  overloaded method, which is typed before its argument is known to be one. The demos that took a `Resource` now take
  the open thing, and their callers open the scope.
- A method that opens several things and fails part way leaves the first open until the scope ends, unless it is
  written with `Scope.extend`. A `Resource` block did that for every resource.
- A server's loop has no stream of connections to map: it is `server.sessions(serve)`, or a stream of nothing
  repeated, each of whose futures opens a scope and accepts in it.
- `Stream.scoped`'s stream may capture the `Async` it was made with, which a resource's stream did not need.

## The plain model

**A resource is never an element.** There is no `Stream.resource`, no `ScopedStream`, and no stage knows what an
element owns. A resource is used with `use`, by whoever needs it, and a stream that reads it is run within that:

```scala
file.use(f => f.reads().through(Text.lines).evalSink(println).foreachDrop)       // around a run
ids.parEvalMap(8)(id => open(id).use(c => work(c)))                              // for each element, in its stage
file.stream(f => f.reads().through(Text.lines))                                  // a stream that holds one
```

**`stream`**, of a `Resource`, is the stream its function makes of the value, which a run of it
uses for as long as the run lasts: `stream[B](f: (x: A^) => Stream[B]^{x}): Stream[B]`. Only what that stream emits
comes out, and `B` cannot name the value, so it is an ordinary stream, for any stage:
`(listening ++ server.accepts.map(_.stream(session))).parJoin(n)`.

**`Async` is as it was.** Nothing of this is carried by it: no region, and a future takes nothing from its spawner.
What a `Resource` block acquired is its `Resource.Owner`'s, which the block is given implicitly, with the `Async`:
`acquire()(using Resource.Owner, Async)`, `onRelease(...)(using Resource.Owner)`. So an `acquire()` where no block is
there to release it does not compile. The owner appears in the signature of a method that acquires for its caller's
block, and in no stream stage. Something acquired for an owner that has been released throws.

To capture checked code, what is acquired is typed by its owner (`A^{o}`).

**Accepting is a resource.** `StreamServer.accept` is a `Resource[Connection]`: a connection is accepted as it is
acquired, a new one each time, and closed when it is released. Nothing is ever handed over open, so there is no type
for that (`Owned`, of `streams-plain`), no rule that something is used once, and nothing that is closed if it is
forgotten. A resource of something that is open already (`Resource.of`) is gone too.

```scala
binding.use: server =>
  server.accepts.map(_.stream(serve)).parJoin(server.connections).foreachDrop
```

`accepts` is `Stream(accept).repeat`, a `Stream[Resource[Connection]]`: its elements are how to get a connection,
and not connections, so they are ordinary elements. A stage that runs `n` of them at once has `n` acquiring at once.
A layer over a connection takes the resource and gives one, for a server as for a client:
`tls.secure(server.accept)`.

Inside the server those acquiring take turns. Whose turn it is takes a connection that was accepted already, or
accepts all that are pending in one op (at most 64), takes the first and leaves the rest for the turns after: the
listener's queue is emptied in bursts, as it was. What was accepted and never taken is closed with the server. If an
acquiring is cancelled as its accept completes, what it accepted is kept for the next.

**What is capture checked.** `Stream.scala`, `Resource.scala`, `ByteSource.scala`, `Text.scala`, `files/file.scala`
and `net/Connection.scala`; and, as code that uses them, the stream demos of the testkit (`gears.streams.demos`) and
the TLS interop program. What that took of the library:

- A stage is typed by what it does with its input: `(upstream: Stream[A]^) -> Stream[B]^{upstream}`, or `->{this}`
  with `this` in the result for one that belongs to something, as a connection's `writes` does. `through` takes that
  and gives a stream that captures both. The alias `Pipe` cannot be used for this from checked code on 3.10.1: the
  root capability in an alias is its own, and no stream that captures something local fits it. So the library's
  stages have their types written out, and `Pipe` is left for code that is not checked.
- A connection's `reads` captures the connection (`Stream[Chunk[Byte]]^{this}`): it cannot leave the connection's use.
- `Stream.merge` of several is typed by what they capture, as `parJoin` is.
- `net/DatagramSocket.scala` is not checked: its resources are of values that capture what their block closed over,
  which a `Resource` block's type does not allow. Its `sends` is still a `Pipe`, so a checked demo writes
  `evalSink(socket.send(_))`. `use` is `use[R](f: (x: A^) => R)`,
the plain form of function, which 3.10.1 checks: the `Option` that leaked from the scoped model's stages is rejected
here. There is no callback type of the scoped model's kind.

**Checked by.** `StreamBehavior` and the testkit's `StreamServerContract` on what happens, and `shared/src/test/rejected` on what does not
compile: two controls, seventeen cases rejected, three that leak and compile (`uncaught*`), each given to code that is
not capture checked: a gears channel, a Java collection, a future of an outer group. Where there is a TLS
module the same script checks its cases too (`tls/shared/src/test/rejected`): one control, and three rejected, a
secured connection kept, returned, or emitted by its own stream.

**What it costs.**

- A connection cannot be looked at without being used. To refuse a peer cheaply, with no buffers and no graceful
  close, `accept` would take a filter, applied before the connection is made. That is not built.
- A client that connects while every one of the stage's futures is busy waits in the system's queue, and not in the
  server: as before, but it is now only ever accepted for a future that is free, or in a batch with one that was.
- Of 36 sites in the testkit and demos, 29 became a `use` around the run, 5 a `stream`, 1 a server's
  `parEvalSink(n)(_.use(...))`, and 1 a `withEmitter` around a `use`, where the element is the connection itself (the
  race of connection attempts, which is not capture checked).
- Where a timeout was on a stream that also acquired, it is now within the `use`: the acquiring is not under it.
- `use` gives its block no owner: `acquire()` is for a `Resource` block.

## The scoped model, as built on `streams-regions`

**One lifetime, carried by `Async`.** `Scope` and `Resource.Owner` are gone. An `Async` may have a `Region`
(`gears.async.Region`): what was acquired with it, released when the block it was lent to is done and every lease of
it has ended. A context made of one that has a region has it too: a new group's (`withGroup` copies it), and a
future's, which takes its spawner's. So no stream signature names a scope: a sink is `apply(x: A)(using Async^)`.

- `Resource.use` and a `Resource` block each lend an `Async` with a region of its own; `acquire()` adds to the region
  of the `Async` it is given, and throws where there is none.
- `Stream.resource` emits its value on an `Async` with the element's region. A stage that keeps an element past its
  emit (`parRun`, `raceJoin`, `runToChannel`, the Ox conversion) leases `async.region`, and gives its worker
  `worker.withRegion(region)`.

**What is capture checked.** `Stream.scala`, `Resource.scala` and `ScopedStream.scala`. Nothing else is: the rest of
gears and of the streams (`net`, `files`, `Text`, `ByteSource`, `Publishers`) compiles against them unchanged and
unchecked.

- `Resource[A]`: `acquire()(using a: Async^): A^{a}`, `use[R](f: (x: A^) => R)`.
- `Stream`: each stage's result names what it captures (`map[B](f: A => B): Stream[B]^{this, f}`), so a stream that
  reads something lent cannot leave the block that lent it.
- `ScopedStream[R]` (the `Lent` of the proposal below): a stream that lends its elements, whose stages are given the
  element as `R^{a}` or `R^`, performed by the ordinary stream's stages. It is the only way a resource gets into a
  stream: `Stream.resource(r)` gives one, and `scoped`, of a stream of resources. Its stages: `map`, `evalMap`,
  `filter`, `flatMap`, `parFlatMap`, `parEvalMap`, `parEvalMapUnordered`, `evalSink`, `parEvalSink`. Each gives an
  ordinary `Stream` of what it made, but `filter`. There is no way from it to an ordinary stream of its elements
  outside the streams' own package (`unchecked` is `private[streams]`).
- `StreamServer.accepts` is a `ScopedStream[Connection]`.

**The callback type.** A stage's function of a lent element and an `Async` is written with the context first, and
the element capturing it: `(a: Async^) ?=> R^{a} ->{a, caps.any} B`. A lambda `c => ...` is one. The direct form,
`(x: R^) => Async^ ?=> B`, is an implementation restriction on 3.10.1, and on the nightly (3.11.0-RC1) its body
cannot use `x`.

**Checked by.** `ScopedStreamChecked` (run by `ScopedStreamBehavior` on JVM, Native and JS) is what such code may do.
`shared/src/test/rejected` is what it may not, each case a file the checker is to reject, with controls that compile
(`accepted*`), and what leaks and compiles all the same (`uncaught*`); `check.sh` there runs them with `scala-cli`,
as a rejected case cannot be an sbt source.

**Trusted.** Three `unsafeAssumePure` in `Resource.scala` (a block's value, a kept release, `bracket`'s value), and
one with a cast in `Stream.merge`, whose result is taken to capture anything.

**What leaks and compiles** (a server's connection, in `shared/src/test/rejected/uncaught*`):

- Wrapped in an `Option` and kept in a variable outside its stage, where the stage's function takes an `Async`
  (`evalSink`, `evalMap`, the parallel ones): Scala 3.10.1 compiles it. The nightly of 2026-12-10 (3.11.0-RC1) rejects
  it, and a `List` likewise. With the plain form of function (`map`, `filter`, `flatMap`) 3.10.1 rejects it too.
- Given to code that is not capture checked, which is taken on trust: sent to a gears channel, added to a Java
  collection, read by a future of an outer group (an explicit `(using spawn, spawn)`; gears' own
  `Spawn & async.type` check stops the plain spelling). Both compilers compile these.

**Not done.**

- `acquire()` where no block lends a region throws at run time; it is not a compile error.
- `held`, for an element its consumer owns, is not built: `consume` needs separation checking.
- `Async.fromSync` does not pass the checker (an inline method with a path-dependent result), so checked code is
  called from an unchecked suite.
- The formatter needs `runner.dialect = Scala3Future` for `(using Async^)`.

## The problem

A stream keeps what it acquired for an element (`Stream.resource`, a borrowed buffer) until the element's emit
returns. Nothing in the element's type says so: a `Stream[Connection]` of connections that are closed behind each
emit is the same type as one of connections that are the consumer's to keep.

Inside the streams this holds together by discipline. A stage that keeps an element for longer (`parEvalMap`,
`parJoin`, `runToChannel`) leases the element's scope by hand. Nothing checks that it does, and nothing stops a
program from keeping an element itself:

```scala
var kept: Connection = null
Stream.resource(connection).evalMap(c => kept = c).foreachDrop
kept.read() // released
```

At a boundary it does not hold together at all. A `Flow.Subscriber`, or a stage of Ox's that hands the element to
another thread (`buffer`, `mapPar`), takes the element and returns at once, so the resource is released while it is
still in use, silently. `toFlow` leases the scope until Ox's emit returns, which covers the stages that are done
with the element by then and no others. `toPublisher` can do nothing.

## The proposal

A stream of what is acquired for each element is its own type, `Lent[R]`, and not a `Stream[R]`. Each of its
operators hands its function an element that is tracked, and fresh for that call, so the function can use it and
cannot let it out.

```scala
trait Stream[+A]:
  def foreach(f: A => Unit): Unit
  def map[B](f: A => B): Stream[B]^{this, f}
  def toPublisher[B >: A]: Publisher[B]^{this}

/** A stream of what is acquired for each element, and only lent to what is downstream. */
trait Lent[+R]:
  def foreach(f: (x: R^) => Unit): Unit
  def map[B](f: (x: R^) => B): Stream[B]^{this, f}
  def flatMap[B](f: (x: R^) => Stream[B]^{x}): Stream[B]^{this, f}
  def filter(p: (x: R^) => Boolean): Lent[R]^{this, p}
  def held: Stream[Held[R]]^{this}

object Stream:
  def resource[R](open: () => R^, release: (x: R^) => Unit): Lent[R]^{open, release}
```

Three things follow.

- **An element cannot outlive its emit.** What a function makes of a lent element is a value that does not capture
  it (`map`), or a stream that may, and is run while the element is still there (`flatMap`, whose function returns
  `Stream[B]^{x}`).
- **A lent stream cannot cross a boundary.** `Lent` has no `toPublisher`, `toFlow` or `runToChannel`. They are
  `Stream`'s.
- **To cross one, the element is made the consumer's own**, with `held`: a `Stream[Held[R]]`, an ordinary stream
  of values. A `Held` is the element and the lease on what it needs, which whoever has it ends
  (`AutoCloseable`). The boundaries need no resource handling of their own: `conns.held.toFlow(64, dropped =
  _.close())`, `conns.held.toPublisher`.

So one rule covers every consumer. A `Stream[A]`'s elements are values and may be kept. A `Lent[R]`'s elements are
valid for the function they are given to. A `Held[R]` is valid until it is closed.

## What the spike found

Accepted, as they should be:

```scala
conns.foreach(c => println(c.read()))
val n: Stream[Int] = conns.map(c => c.read())
val all: Stream[String] = conns.flatMap(c => lines(c)) // lines(c: Connection^): Stream[String]^{c}
val some: Stream[String] = conns.filter(c => c.read() > 0).flatMap(c => lines(c).map(_.trim))
val p: Publisher[Held[Connection]] = conns.held.toPublisher
// and keeping ordinary values from an ordinary stream:
Stream.of[User](User("a")).foreach(x => all = x :: all)
```

Rejected by the compiler, each for the element outliving its scope:

```scala
conns.foreach(c => kept = c)                              // kept: Connection^
conns.foreach(c => kept = c :: kept)                      // kept: List[Connection]
conns.map(c => c)                                         // Stream[Connection]
conns.map(c => () => c.read())                            // a closure over it
conns.map(c => lines(c))                                  // a stream built from it, as an element
conns.flatMap(c => Stream.of[Connection](c))              // carried out as an element
conns.flatMap(c => Stream.of[() => Int](() => c.read()))  // or in a closure
conns.foreach(c => kept = lines(c))                       // kept: Stream[String]^
conns.toPublisher                                         // not a member of Lent
```

A small implementation, with the operators' bodies written out, compiles with no unsafe cast and runs. It is at
the end of this document.

## What does not work

- **The lifetime in the element type of `Stream` itself**, `Stream[Connection^]`. A type variable cannot be
  instantiated with a type that captures the root capability.
- **Every operator of `Stream` handing out a tracked element**, `foreach(f: (x: A^) => Unit)` for every `A`. It
  rejects the escapes, and also rejects keeping ordinary values: collecting a case class into a list no longer
  compiles.
- **Resources as capability classes**, `class Connection extends caps.SharedCapability`, in a `Stream[Connection]`.
  That is one capability for the whole stream, not one per element, and the uses that should compile do not.
- **Inferring the element type from the opener**: `Stream.resource(() => Connection())` fails on capture
  variables, where `Stream.resource[Connection](() => Connection())` is accepted. Whether a different signature
  avoids writing the type has not been looked at.

## What it does not catch

**An element handed to another thread or future.**

```scala
conns.foreach(c => new Thread(() => println(c.read())).start()) // compiles
```

Capture checking follows where a value may be referred to, not when. The closure does not outlive `c`'s scope as
the compiler sees it, though it does in time. So stages that work on an element in a future of their own
(`parEvalMap`, `parJoin`) still need the lease, taken at run time, and a program that starts a future of its own
with a lent element is not stopped.

The earlier spike on I/O handles found a way to close this for a handle opened in a block: a capture parameter on
the spawner, `Spawn[C^]`, so that only a group made within the handle's scope may run what uses it. Whether that
reaches a stream's elements has not been tried.

## What it would cost

- **It is checked only where capture checking is on.** That is an experimental language feature, enabled per
  source file. A program compiled without it compiles as it does today, with nothing checked.
- **Every operator says what it captures.** A stream holds the functions it was made with, so each result is
  `Stream[B]^{this, f}`, across the whole of the streams.
- **`Stream.resource` changes type**, which breaks what uses it as a `Stream`, and `Lent` repeats those of
  `Stream`'s operators that make sense for it. Whether one definition can serve both has not been worked out.
- **The spike is a toy.** It has no `Async`, no `Scope`, no concurrent stage, no cancellation.

## Open questions

1. What `Lent` looks like on the real `Stream`, with `Async`, `Scope` and `parEvalMap`: the next spike, with
   capture checking on for the streams package.
2. What a `Held` that is still open does when its stream's run ends. Proposed: on normal completion the run waits
   for it to be closed, since a subscriber may still be working through what it was sent; on cancellation or
   failure it is released at once, and reading it afterwards throws. The alternative, always releasing at the end
   of the run, never hangs, and breaks a slow consumer that did nothing wrong.
3. Where a `Held` is released. Releasing needs an `Async`, which a foreign thread does not have: so `close` would
   say so to the stream's own run, which does it.
4. Whether `Spawn[C^]` closes the hole above.
5. Whether `Lent` and `Stream` can share their operators.

## The implementation the spike ran

With `scala-cli`, Scala 3.9.0. It prints `1` twice.

```scala
//> using scala 3.9.0
import language.experimental.captureChecking

class Connection:
  def read(): Int = 1
  def close(): Unit = ()

trait Stream[+A]:
  self =>
  def run(sink: A => Unit): Unit
  def foreach(f: A => Unit): Unit = run(f)
  def map[B](f: A => B): Stream[B]^{this, f} = new Stream[B]:
    def run(sink: B => Unit): Unit = self.run(x => sink(f(x)))

trait Lent[+R]:
  self =>
  def run(sink: (x: R^) => Unit): Unit
  def foreach(f: (x: R^) => Unit): Unit = run(f)
  def map[B](f: (x: R^) => B): Stream[B]^{this, f} = new Stream[B]:
    def run(sink: B => Unit): Unit = self.run(x => sink(f(x)))
  def flatMap[B](f: (x: R^) => Stream[B]^{x}): Stream[B]^{this, f} = new Stream[B]:
    def run(sink: B => Unit): Unit = self.run(x => f(x).run(sink))
  def filter(p: (x: R^) => Boolean): Lent[R]^{this, p} = new Lent[R]:
    def run(sink: (x: R^) => Unit): Unit = self.run(x => if p(x) then sink(x))

object Stream:
  def resource[R](open: () => R^, release: (x: R^) => Unit): Lent[R]^{open, release} = new Lent[R]:
    def run(sink: (x: R^) => Unit): Unit =
      val r = open()
      try sink(r)
      finally release(r)
  def of[A](xs: A*): Stream[A] = new Stream[A]:
    def run(sink: A => Unit): Unit = xs.foreach(sink)

def lines(c: Connection^): Stream[String]^{c} = Stream.of[Int](1, 2).map(_ => c.read().toString)

@main def demo(): Unit =
  val conns = Stream.resource[Connection](() => Connection(), _.close())
  conns.filter(_.read() > 0).flatMap(c => lines(c)).foreach(println)
```
