package gears.async.streams

/** For the tests of what the stages keep of an element, which run a scoped stream's elements through ordinary stages:
  * what only the streams themselves may do.
  */
object UncheckedElements:
  def of[R](stream: ScopedStream[R]): Stream[R] = stream.unchecked
