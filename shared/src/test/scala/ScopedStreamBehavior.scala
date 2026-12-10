import gears.async.Async
import gears.async.default.given

/** Runs what `ScopedStreamChecked` has had capture checked. */
class ScopedStreamBehavior extends munit.FunSuite {

  test("what a resource lends is its user's until the use ends") {
    Async.fromSync(ScopedStreamChecked.used)
  }

  test("a stream's lent elements are worked on, some at once, and each released when its work is done") {
    Async.fromSync(ScopedStreamChecked.streamed)
  }
}
