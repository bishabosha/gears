package gears.async.http.tapirserver

import gears.async.Async
import gears.async.http.direct.Direct

import sttp.tapir.Endpoint
import sttp.tapir.server.PartialServerEndpoint
import sttp.tapir.server.ServerEndpoint

// An endpoint's logic, written as gears code is: a function that may suspend, with nothing said of the effect it is
// of. These are tapir's own (`serverLogic`, `serverSecurityLogic`, and the rest) with the effect said once, here.
// {{{
// import gears.async.http.tapirserver.*
//
// val hello = endpoint.get.in("hello").in(query[String]("name")).out(stringBody).logicSuccess(name => s"hello, $name")
// val mine = secured.get.in("mine").out(stringBody).securityLogic(known).serverLogicSuccess(who => _ => who.name)
// }}}
// What follows `securityLogic` is tapir's as it is (`serverLogic`): the effect is known by then.

extension [I, E, O, R](endpoint: Endpoint[Unit, I, E, O, R])

  /** The endpoint with its logic: what it answers a request with, or refuses it with. */
  def logic(answer: I => Async ?=> Either[E, O]): ServerEndpoint.Full[Unit, Unit, I, E, O, R, Direct] =
    endpoint.serverLogic[Direct](answer)

  /** The endpoint with logic that refuses nothing. */
  def logicSuccess(answer: I => Async ?=> O): ServerEndpoint.Full[Unit, Unit, I, E, O, R, Direct] =
    endpoint.serverLogicSuccess[Direct](answer)

extension [A, I, E, O, R](endpoint: Endpoint[A, I, E, O, R])

  /** The endpoint with the logic of who may ask: who it is that asks, by what they said of themselves, or the refusal.
    * The rest of its logic is told who that is (`serverLogic`).
    */
  def securityLogic[P](known: A => Async ?=> Either[E, P]): PartialServerEndpoint[A, P, I, E, O, R, Direct] =
    endpoint.serverSecurityLogic[P, Direct](known)

  /** The endpoint with logic of who may ask that refuses no one. */
  def securityLogicSuccess[P](known: A => Async ?=> P): PartialServerEndpoint[A, P, I, E, O, R, Direct] =
    endpoint.serverSecurityLogicSuccess[P, Direct](known)
