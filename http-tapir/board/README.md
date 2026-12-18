# Board

A board of notes that everyone looking at it shares: pin a note, drag it about, drop a file on it, and whoever else
has the page open sees it happen. It is one program, a server or a client of one, built for the JVM, Scala Native and
Node.js from the same sources.

It is here to show `gears.async.http` at work under the libraries most programs would use it through:

- the server is [tapir](https://tapir.softwaremill.com) endpoints served by `GearsServer`;
- the client is [sttp](https://sttp.softwaremill.com) over `GearsBackend`, its requests made by tapir from the same
  endpoint descriptions the server serves;
- a browser is given a page of the server's own, which asks the same `/api`.

## Running it

```
sbt "httpBoardJVM/run serve"          # the board, at http://localhost:8080/
sbt "httpBoardJVM/run tour"           # in another terminal: a client that tries everything, and says what it saw
```

Then open <http://localhost:8080/>, twice if you can, sign in with any name, and:

- double-click the board to pin a note, and a note to change what it says;
- drag a note, and watch it move in the other window as you do;
- drop a file on a note (sent as a stream), or use its paperclip (sent as a form);
- switch "told by" between a web socket and server-sent events.

The other platforms run the same program:

```
sbt "httpBoardNative/run serve"
sbt httpBoardJS/fastLinkJS && node --wasm-stack-switching-stack-size=6144 \
  target/out/sjs1/scala-3.10.1/httpboard/httpboard-fastopt/main.js serve
```

(Node.js is given more stack than it gives by default to code that suspends, which tapir's reading of a request
needs: without it the program ends with "Maximum call stack size exceeded".)

and any client talks to any server. The commands:

```
board serve [--port 8080] [--everywhere] [--tls certificate.pem key.pem] [--quiet]
board tour  [url] [--trust certificate.pem]
board watch [url] [--trust certificate.pem]            # says what happens on the board, until Ctrl-C
board post  [url] [--trust certificate.pem] --as name text...
```

### Secured, and over HTTP/2

```
./http-tapir/board/certificate.sh /tmp                 # a certificate for localhost, and its key
sbt "httpBoardJVM/run serve --port 8443 --tls /tmp/board-certificate.pem /tmp/board-key.pem"
sbt "httpBoardJVM/run tour https://localhost:8443 --trust /tmp/board-certificate.pem"
curl --cacert /tmp/board-certificate.pem https://localhost:8443/api/info
```

Secured, the server speaks HTTP/2 to the clients that offer to, which the tour and browsers do: the badge at the top of
the page, and the tour's first line, say which was spoken.

## What is in it

| What | Where | What it shows |
| --- | --- | --- |
| Endpoint descriptions | `Api.scala` | One description of each endpoint, for the server and the client alike |
| JSON | `Model.scala` | Case classes read and written by upickle, as tapir's `jsonBody` |
| Signing in | `Api.login`, `BoardServer.letIn` | A session's token as a bearer token or an `HttpOnly` cookie; tapir's security logic; 401 |
| Notes | `create`, `change`, `remove` | Paths, queries, statuses, refusals with a reason (404, 422) |
| A file, streamed | `Api.attach`, `Api.attachment` | A request's body written to a file as it arrives, and a response read from one as it is sent |
| A file, as a form | `Api.attachForm` | `multipart/form-data`, as a browser's form sends it |
| The board as lines | `Api.exported` | A response that is a stream of text |
| Events | `Api.events` | Server-sent events: a response that stays open |
| Live | `Api.live` | A web socket both ways, its messages compressed (`permessage-deflate`) |
| The page | `BoardServer.page`, `web/` | Static content with `ETag` and 304; compressed for those that accept it |
| The connection | `Api.info` | The version of HTTP and how the connection is secured, as an endpoint is told |
| Logging | `BoardServer.described` | Tapir's interceptors: each request and how it was answered, on the console |
| Stopping | `BoardServer.run` | Ctrl-C: requests being answered are answered, sockets are closed, files removed |

`Board.scala` is the board itself, which knows nothing of HTTP: its notes, and those who watch it, each told what
happens through a channel of its own, and dropped if it does not keep up. `Tour.scala` is the client that tries all of
the above and checks every answer, which is also what the tests run (`httpBoardJVM/testFull`, and the same for
`httpBoardNative` and `httpBoardJS`).

The page (`web/index.html`, `app.js`, `style.css`) is put into the program by the build, as text, so that the server
is one program with nothing beside it to find when it runs.

## What it is not

It keeps everything in memory, lets anyone in who gives a name, and makes its tokens with a generator that is not
fit for secrets: it is a demonstration of the server and client, and not of how to keep a board.

Not all of the client's requests are made by tapir from the endpoints: those answered with a stream (a file taken
down, the board as lines, the events) and the web socket are written out with sttp, of the same paths. Tapir's client
hands such a stream or socket out to be read after the request has returned, and `GearsBackend` gives one only for as
long as what reads it runs (`asStream`, `asWebSocket`).
