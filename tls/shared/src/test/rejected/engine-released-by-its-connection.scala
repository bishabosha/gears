//> using scala 3.10.1
// What drives an engine releases it as it is released itself, by code of the module's own: the scope is to, once.
package gears.async.tls

import language.experimental.captureChecking

import gears.async.*
import gears.async.streams.Resource
import gears.async.streams.Resource.Opening

class Driver(engine: Engine^)(using Opening^) extends Resource:
  def release()(using Ending^, Async^): Unit = engine.release()
