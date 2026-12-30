# A request's body is of its request's scope

The shape a server's handler has: decided on 2026-12-16, over the handler that is a function of a request whose body is
lent on trust, and since built into every branch from where a handler begins (plain on those that are not capture
checked, where keeping a body fails only when it is read). What follows is the sketch it began as, and, at its end, how
it was built ("As built"), first at the top of the branches: the commits it names are of the branches as they were
then, kept as `before-fold/*`. It closes the one misuse of the HTTP interface that capture checking
did not catch: a handler that keeps its request's body beyond the request
(`http/shared/src/test/rejected/uncaught-request-body-kept.scala`, as it was).

Everything below was compiled with Scala 3.10.1 against a cut-down request type (`Req`, `Res`), each case in a file of
its own, the accepted ones with no errors at all. It was not tried against the real `HttpBody`, `ContentEncoding`,
`WebSocket.accept`, or `Http1`.

## Where it stands today

```scala
type HttpHandlerOf[C^] = HttpRequest[ByteSource] ->{C} Async^ ?->{C} HttpResponse[HttpBody^{C}]
```

The request's body is pure in the type, and the server lends it with `unsafeAssumePure`. A handler may keep it, and
read bytes that belong to the next request of the connection.

## The design

The body is of two things: what lasts (`C`: the connection, or the listener it came from), and the scope of the one
request (`s`). The server opens a scope for each request and closes it before the next. Nothing is cast.

```scala
// The connection gives the body of the request it is reading, as the client gives a response's.
def body()(using s: Scope^): ByteSource^{s, this}

trait HttpHandlerOf[C^]:
  def apply(using s: Scope^, a: Async^)(request: HttpRequest[ByteSource^{s, C}]): HttpResponse[HttpBody^{s, C}]

def serveOne[C^](handler: HttpHandlerOf[C]^{C}, connection: Connection^{C})(using Async^) =
  Scope: s ?=>
    val body = connection.body()          // ByteSource^{s, connection}
    write(handler(request(body)))         // the scope is closed before the next request
```

Two requests of one connection that is used again have bodies of different capture sets, because they have different
scopes. A handler is one value for all of them, so it has nowhere to keep what is of a scope it cannot name.

| Case | 3.10.1 |
|---|---|
| a handler that reads the body | compiles |
| a handler that answers with the request's body (echo, proxy) | compiles |
| the server, two requests of one connection, no cast | compiles |
| the body kept in `var kept: Option[ByteSource^{C}]` | rejected |
| the body kept in `var kept: Option[ByteSource^]` | rejected |
| a closure over the body kept outside | rejected |

`C` is given from outside, by `serve[C^](listener: StreamServer^{C}, handler: HttpHandlerOf[C]^{C})`. It also carries
what the handler itself is made of, and what its responses may be made of.

## Why a trait, and not a function

The binder of the scope has to be a method. The same design as a function type does not check on 3.10.1:

- `(s: Scope^, a: Async^) ?->{C} Req[ByteSource^{s, C}] ->{s, a, C} Res[...]`: a handler that only reads the body is
  rejected ("`s` leaks into outer capture set of parameter request"), and a handler that keeps the body in an outer
  `var` compiles. The link to `s` is lost when the lambda's parameter type is inferred.
- `(s: Scope^, request: Req[ByteSource^{s, C}]) -> Async^ ?-> ...`: refused, "an illegal function type because it
  has inter-parameter dependencies", and "a curried dependent context function type. Such types are not yet supported".

A lambda can be had through a factory whose function takes the body as a parameter of its own, which is then the
call's own and cannot be kept:

```scala
def streamed[C^](answer: (a: Async^) ?->{C} ByteSource^ ->{a, C} HttpResponse[HttpBody^{C}]): HttpHandlerOf[C]^{C}
```

As first written, with the body's capture set left out of the result, such a lambda could not answer with the body it
was given (the echo). It can: see "The echo, as a lambda" below.

## The echo, as a lambda

A route that answers with the body it was given, written as a lambda, with nothing cast and every way of keeping the
body still rejected. Two forms do it (`handler-scope-spikes/echo`).

**The body as the lambda's parameter, its type written.** The function's type names the body in its result:

```scala
def streamed[C^](path: String)(
    answer: (a: Async^) ?->{C} (body: ByteSource^) ->{a, C} Out[{body, C}]
): Route[C]^{C}

Route.streamed("/echo")((body: ByteSource^) => Res(200, Some(body)))
```

The `: ByteSource^` is needed. Without it (`body => Res(200, Some(body))`) the lambda is rejected, "capability
`fresh` cannot flow into capture set {body, C}": under the `Async` context function the parameter's type is inferred
with a capture set of its own. Without the context function the bare lambda compiles, but then the route has no
`Async` to read with.

**The body at hand, as `Async` is.** The body is a context parameter beside `Async`, so the function type is one
dependent context function, and is not curried:

```scala
def streamed[C^](path: String)(answer: (a: Async^, body: ByteSource^) ?->{C} Out[{body, C}]): Route[C]^{C}
def body(using it: ByteSource^): ByteSource^{it} = it

Route.streamed("/echo")(Res(200, Some(Route.body)))
```

No parameter is written at all. Whether that is still "a lambda" is a matter of taste: it is a block.

For both, on 3.10.1, each in a file of its own, the rejections at the line that leaks:

| Case | parameter | at hand |
|---|---|---|
| the router, the echo, a route that reads, the server with no cast | compiles | compiles |
| the body kept in `var kept: Option[ByteSource^]` | rejected | rejected |
| the body kept in `var kept: Option[ByteSource^{C}]` | rejected | rejected |
| a closure over the body kept outside | rejected | rejected |
| the body kept in a field of something outside | rejected | rejected |
| the server keeping an answer beyond the request's scope | rejected | rejected |
| an answer of one request's body given for a later request | rejected | rejected |

Set aside on the way:

- **A single-method trait for the function**, `trait Streamed[C^] { def apply(body: ByteSource^): Out[{body, C}] }`,
  so that `body => Res(200, Some(body))` is its lambda. The bare lambda compiles, and the first five leaks are
  rejected, but the last compiles: an answer of an earlier request's body, kept in `var last: Option[Out[C]]`, is
  given for a later request (`echo/unsound-single-method-trait.scala`, and with nothing of gears' in
  `echo/unsound-single-method-trait-alone.scala`). It is the parameter's type being inferred that lets it through:
  with `(body: ByteSource^) =>` written, 3.10.1 rejects it at the assignment, as it does for a function. The nightly
  3.11.0-RC1-bin-20261214-e658a87 rejects the bare lambda at its parameter and still compiles the bare echo, so it is
  mended upstream; no issue reported for it was found (scala/scala3 #25430 and #24901 are of single-method traits and
  capture checking, and both were closed before 3.10.1). Not to be used on 3.10.1 with the parameter bare.
- The capture parameter of a route has to be written where it is not a function's: `Route.streamed[C](...)` in a
  body that is a block. Within `routes[C](...)` it is inferred for the function forms.
- `(body: ByteSource^) ->{C} Async^ ?->{body, C} Out[{body, C}]`: "a curried dependent context function type. Such
  types are not yet supported".
- `(body: ByteSource^, a: Async^) ->{C} Out[{body, C}]` compiles, the echo as `(body, a) => ...`, with `Async`
  passed by hand to every read.

## What was tried and set aside

- **A capture parameter for each call**, `def apply[C^](request: Req[ByteSource^{C}])`, the server asking for the
  handler at the body itself (`handler[{body}]`). It rejects the same leaks with nothing cast. It says less: the body
  has no lifetime that ends, only no place to be put. As a function type it is `[C^] => () -> ...`, the `()` being
  the compiler's own way round "polymorphic function types cannot wrap impure function types".
- **The capture set given from outside only**, `HandlerOf[C]` with bodies of `^{C}`. Plain lambdas, the echo works,
  and a body cannot outlive `C`; but every request's body has the one capture set, so a body kept from one request to
  the next compiles.
- **Separation checking** (`language.experimental.separationChecking`, the connection and the body `Mutable`, `body`
  an `update` method). Two bodies at once are rejected where each is taken as `Body^`, and so is one after another:
  hiding the connection wants it consumed, and there is no loan that ends. One encoding was tried.
- **`HttpRequest[ByteSource^]`** as the parameter of a function: the handler cannot read the body ("local `any`
  leaks into capture scope").

## A framework over it

What a framework gives its users is functions of plain data: it reads and decodes the body inside the request's
scope, before their function is called, so most routes have nothing of the scope in their types and are ordinary
lambdas. Only a route that reads its body as it comes is given the body, as a parameter of its own.

```scala
trait Route[C^]:
  def attempt(using s: Scope^, a: Async^)(request: HttpRequest[ByteSource^{s, C}]): Option[HttpResponse[HttpBody^{s, C}]]

object Route:
  def get[C^](path: String)(answer: String ->{C} Async^ ?->{C} Out[C]): Route[C]^{C}
  def post[C^, A](path: String, decode: String -> A)(answer: A ->{C} Async^ ?->{C} Out[C]): Route[C]^{C}
  def streamed[C^](path: String)(answer: (a: Async^) ?->{C} ByteSource^ ->{a, C} Out[C]): Route[C]^{C}

def app[C^]: HttpHandlerOf[C]^{C} = routes[C](
  Route.get("/hello")(path => Res(200, None)),
  Route.post("/users", User(_))(user => Res(if user.name.isEmpty then 400 else 201, None)),
  Route.streamed("/upload"): body =>
    var count = 0
    var chunk = body.readOrNull()
    while chunk != null do { count += chunk.size; chunk = body.readOrNull() }
    Res(if count > 0 then 200 else 204, None)
)
```

This compiled as written (with `Req`, `Res`, and `routes` of three), and the streamed route that keeps its body in an
outer `var` was rejected.

## Not yet tried

- the real `HttpBody` enum, and a response that is a stream of the application's
- `ContentEncoding.handler`, as a wrapper that passes the request on
- `WebSocket.accept`, and upgrades
- `Http1` and `Http2` giving bodies by scope, and what closing the request's scope does to a body that was not read
- the tapir and sttp adapters

## The request as the capability

Tried after the handler was built, and not built into it. The request is a class that holds its body, and the body is
of the request: nothing is split, no scope is in the handler's type, and the type is a function's
(`handler-scope-spikes/request-capability`).

```scala
final class Req(val method: String, val path: String, source: ByteSource^):
  def body: ByteSource^{this} = source

type Handler[C^] = (a: Async^) ?->{C} (request: Req^) ->{a, C} Out[{request, C}]

def echo[C^]: Handler[C] = request => Res(200, Some(request.body))
```

On 3.10.1, each in a file of its own, the server giving each request in a scope of its own with nothing cast:

| Case | `(request: Req^) =>` | `request =>` |
|---|---|---|
| the echo | compiles | compiles |
| a handler that reads; a wrapper that passes on a request made of the first one's body | compiles | |
| the body kept in `var kept: Option[ByteSource^]` | rejected, at the assignment | rejected, at the handler |
| the body kept in `var kept: Option[ByteSource^{C}]` | rejected, at the assignment | rejected, at the handler |
| the request kept in `var kept: Option[Req^{C}]` | rejected, at the assignment | rejected, at the handler |
| a closure over the body kept outside, reading or not | rejected, at the closure | rejected |
| an answer of one request's body given for a later request | rejected, at the assignment | rejected, at the handler |
| the server keeping an answer beyond the request's scope | rejected, at the assignment | |

**With `HttpRequest[+B]` over it.** The real `HttpRequest`, `HttpResponse` and `HttpBody` are kept as they are, and
the capability is what a server gives, underneath them (`handler-scope-spikes/request-capability/wrapped`):

```scala
final class Incoming(val head: HttpRequest[Unit], source: ByteSource^):
  def body: ByteSource^{this} = source
  def request: HttpRequest[ByteSource^{this}] = head.copy(body = body)
  def read[A](make: Array[Byte] -> A)(using Async^): HttpRequest[A]   // read to its end: plain data

type Handler[C^] = (a: Async^) ?->{C} (incoming: Incoming^) ->{a, C} HttpResponse[HttpBody^{incoming, C}]

object Handler:
  def of[C^, A](make: Array[Byte] -> A)(
      answer: (a: Async^) ?->{C} HttpRequest[A] ->{a, C} HttpResponse[HttpBody^{C}]
  ): Handler[C] = (incoming: Incoming^) => answer(incoming.read(make))
```

Compiled, nothing cast: a handler of `HttpRequest[String]` as a bare lambda, one that keeps such requests in a `var`,
the echo by `HttpBody.Source(incoming.request.body)` and by `HttpBody.Streamed(... .reads)` as bare lambdas, and a
wrapper passing on an `Incoming` made of the first one's body. Rejected, with the parameter's type written (at the
line that leaks) and bare (at the handler): `incoming.request` kept as `HttpRequest[ByteSource^{C}]` and as
`HttpRequest[ByteSource^]`, its body kept, the `Incoming` kept, a closure over the body kept, an answer of one
request's body given for a later request; and the server keeping an answer beyond the request's scope.

**`read` given the body itself.** Rather than bytes already read, what makes the `A` is given the body, and reads it
with the `Async` it is written in (`handler-scope-spikes/request-capability/read-given-body`):

```scala
final class Incoming(val head: HttpRequest[Unit], source: ByteSource^):
  def body: ByteSource^{this} = source
  def read[A](make: ByteSource^{this} => A): HttpRequest[A] = head.copy(body = make(body))
  def request: HttpRequest[ByteSource^{this}] = read(body => body)

object Handler:
  def of[C^, A](make: (a: Async^) ?->{C} (body: ReceivedBody^) ->{a, C} A)(
      answer: (a: Async^) ?->{C} HttpRequest[A] ->{a, C} HttpResponse[HttpBody^{C}]
  ): Handler[C] = (incoming: Incoming^) => answer(incoming.read(body => make(body)))

def text(body: ByteSource^)(using Async^): String

val request = incoming.read(text)                        // HttpRequest[String], of nothing
Handler.of[C, String](text)(request => ...)              // and Handler.of(body => text(body))(...), nothing written
```

`read` does not ask that `A` be plain: what is made of the body is of the request (`read(body => body)` is `request`,
an `HttpRequest[ByteSource^{incoming}]`), and is rejected where it is kept. `of` does ask it, since its body is any
body: `Handler.of[C, ByteSource^{C}](body => body)` is rejected at `body => body`, written or inferred, kept or only
answered with, as is a closure over the body, and a `make` that puts the body in a `var`. Within a handler, `read`
whose function puts the body in a `var`, and `read`'s result (the body, or a closure over it) kept, are rejected at
the line, with the handler's parameter written, and at the handler with it bare.

**A router over it.** A route is a handler that may not answer, and is a function too
(`handler-scope-spikes/request-capability/router`):

```scala
type Route[C^] = (a: Async^) ?->{C} (incoming: Incoming^) ->{a, C} Option[HttpResponse[HttpBody^{incoming, C}]]

object Route:
  def get[C^](path: String)(answer: (a: Async^) ?->{C} HttpRequest[Unit] ->{a, C} HttpResponse[HttpBody^{C}]): Route[C]
  def post[C^, A](path: String)(make: (a: Async^) ?->{C} (body: ByteSource^) ->{a, C} A)(
      answer: (a: Async^) ?->{C} HttpRequest[A] ->{a, C} HttpResponse[HttpBody^{C}]
  ): Route[C]
  def streamed[C^](path: String)(handler: Handler[C]): Route[C]

def routes[C^](all: Route[C]*): Handler[C]

def app[C^]: Handler[C] = routes(
  Route.get("/hello")(request => HttpResponse(200, Nil, HttpBody.text("hello " + request.target))),
  Route.post("/users")(body => User(text(body))): request =>
    HttpResponse(if request.body.name.isEmpty then 400 else 201, Nil, HttpBody.Empty),
  Route.streamed("/echo")(incoming => HttpResponse(200, Nil, HttpBody.Source(incoming.body)))
)
```

That compiles as written, with a route that reads its body by hand, routes made of a `Database^` of the
application's, and the server. No capture parameter or parameter type is written in `app`. Rejected: a streamed route
keeping its body, and giving an answer of one request's body for a later request (at the line with
`(incoming: Incoming^) =>`, at the route with it bare); and `Route.post(...)(body => body)`, whether its function
keeps the body or only answers with it. `routes` is written as a recursion over its routes: as a `while` over an
iterator with the answer in a `var`, it is rejected ("capability `any` cannot flow into capture set").

Not tried against it: web sockets and upgrades, `ContentEncoding.handler`, and the HTTP/1 and HTTP/2 servers.

## As built

On the branch `streams-scoped-http-scope`, in `Messages.scala`. It was built twice: first as a request's body of the
request's scope, the handler a trait of the scope and a function of the head and the body apart
(`bb197871`), and then as the request that is the capability, which is what stands:

```scala
sealed trait NoBody
case object NoBody extends NoBody

final class Incoming(val head: HttpRequest[NoBody], source: ByteSource^, val connection: ConnectionInfo)(using within: Scope^):
  def body: ReceivedBody^{this}   // a ByteSource, with the `trailers` that came after it
  def scope: Scope^{this} = within
  def read[A](make: ReceivedBody^{this} => A): HttpRequest[A] = head.copy(body = make(body))
  def request: HttpRequest[ReceivedBody^{this}] = read(body => body)
  // and the head's: method, scheme, authority, target, headers, header(name)

trait HttpHandlerOf[C^]:
  def apply(incoming: Incoming^)(using a: Async^): HttpResponse[HttpBody^{incoming, C}]

type HttpHandler = HttpHandlerOf[{}]

object HttpHandler:
  def apply[C^](
      answer: (a: Async^) ?->{C} (incoming: Incoming^) ->{a, C} HttpResponse[HttpBody^{incoming, C}]
  ): HttpHandlerOf[C]^{C}
  def of[C^, A](make: (a: Async^) ?->{C} (body: ReceivedBody^) ->{a, C} A)(
      answer: (a: Async^) ?->{C} HttpRequest[A] ->{a, C} HttpResponse[HttpBody^{C}]
  ): HttpHandlerOf[C]^{C}

HttpHandler: incoming =>
  incoming.target match
    case "/echo" => HttpResponse(200, Nil, HttpBody.Source(incoming.body))
    case _       => HttpResponse(404)
```

It differs from the spike in three things.

- **A handler is a trait, made from the function.** As the function's type itself (`type HttpHandlerOf[C^] = (a:
  Async^) ?->{C} ...`) it compiled, and passed on the JVM, and the tapir suite died on Native ("the boundary does not
  enclose the caller"). A value of a context function's type, named where there is an `Async` already
  (`val handler = GearsServer.handler(...)`), is given that `Async` there and then, and is from then on a plain
  function that runs with it: here the test's, in a future of the server's. Nothing rejects it, checked or not. A
  trait's method is asked with the `Async` of whoever asks. The function is still what is written, as the argument
  of `HttpHandler(...)`, where it is never a value on its own.
- **A request with no body is `HttpRequest[NoBody]`**, and not `HttpRequest[Unit]`.
- **The request has its scope**, `incoming.scope`. A server answers each request in a scope of its own, and what a
  handler opens in it is closed when the request has been answered: `ContentEncoding.handler` frees what reads a
  compressed body so. What is of the scope is of the request, and cannot be kept either.

Since then the request also says what it came over, and its body what came after it.

- **`incoming.connection`** is the connection's addresses (`localAddress`, `peerAddress`) and, where it is secured,
  `tls`: the version, the cipher, the protocol agreed on, and the client's certificate (DER) if one was asked for. It
  is plain values, read when asked for, and not the connection: there is nothing of it to keep.
- **`incoming.body` is a `ReceivedBody`**, a `ByteSource` with `trailers`: the headers that came after the body,
  known once it has been read to its end. A response sends them with `HttpBody.Trailed(body, () => headers)`, the
  function asked when the body has been written. A client's response body is a `ReceivedBody` too.
- **A response that fails when part of it is sent** is not ended as if it were whole: over HTTP/1 the connection is
  reset, and over HTTP/2 the stream is (`INTERNAL_ERROR`), the connection and its other requests as they were.

The body a server gives is one that reads through to the connection's until the request's scope ends, and fails
after (`IllegalStateException`): code that is not capture checked can still keep a body, and is told so when it reads
it.

- `HttpServer.serve` has one form: serving one connection is `HttpServer.serveConnection`, which is not public.
- `ContentEncoding.handler` passes on an `Incoming` of its own making where the body was compressed. Taking a body
  apart to compress it is trusted, as it was.
- `WebSocket.accept` is given the request's head, `incoming.head`.
- The tapir adapter asks for `incoming.request`, and is not capture checked.

The misuse cases (`http/shared/src/test/rejected`). `accepted-http` has handlers that answer with the body they were
sent, with a stream of the application's, and with a web socket; one that reads the body into a number; one of plain
data (`HttpHandler.of`) that keeps the requests it was given; and one over another that passes on a request of its
own making. Rejected: the body kept (the parameter's type written, and not), the request kept whole
(`incoming.request`, and `incoming.read(body => body)`), the `Incoming` kept, the body put aside by what reads it,
something opened in the request's scope kept, an answer made of an earlier request's body, and `HttpHandler.of` whose
plain data is the body, kept or only answered with.
