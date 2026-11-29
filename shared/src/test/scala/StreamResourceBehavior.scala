import gears.async.Async
import gears.async.default.given
import gears.async.streams.Resource

class StreamResourceBehavior extends munit.FunSuite {

  private class Log:
    var entries = Vector.empty[String]
    def res(name: String, failing: Boolean = false): Resource[String] =
      Resource.bracket { entries :+= s"open $name"; name } { _ =>
        entries :+= s"close $name"
        if failing then throw new IllegalStateException(s"close $name")
      }

  test("a block's resource is what it returns, released with what it acquired, the last first, anew each time") {
    Async.fromSync:
      val log = Log()
      val both = Resource:
        val a = log.res("a").acquire()
        Resource.onRelease(log.entries :+= "between")
        val b = log.res(s"b of $a").acquire()
        s"$a and $b"
      assertEquals(both.use { v => log.entries :+= s"use $v"; v.length }, 12)
      val once = Vector("open a", "open b of a", "use a and b of a", "close b of a", "between", "close a")
      assertEquals(log.entries, once)
      both.use(_ => ())
      assertEquals(log.entries.size, once.size + 5)
  }

  test("a block that fails releases what it had acquired, and throws its own failure") {
    Async.fromSync:
      val log = Log()
      val failing = Resource[String]:
        log.res("a").acquire()
        log.res("b").acquire()
        throw new IllegalStateException("block")
      val e = intercept[IllegalStateException](failing.use(_ => fail("used")))
      assertEquals(e.getMessage, "block")
      assertEquals(log.entries, Vector("open a", "open b", "close b", "close a"))
      // One that fails as it acquires: the same, of what came before it.
      val log2 = Log()
      val second = Resource[String]:
        log2.res("a").acquire()
        Resource.bracket[String](throw new IllegalStateException("acquire"))(_ => ()).acquire()
      assertEquals(intercept[IllegalStateException](second.use(_ => ())).getMessage, "acquire")
      assertEquals(log2.entries, Vector("open a", "close a"))
  }

  test("each release is tried whatever the others did, and the first failure is thrown with the rest in it") {
    Async.fromSync:
      val log = Log()
      val all = Resource:
        log.res("a", failing = true).acquire()
        log.res("b").acquire()
        log.res("c", failing = true).acquire()
      val e = intercept[IllegalStateException](all.use(_ => ()))
      assertEquals(e.getMessage, "close c")
      assertEquals(e.getSuppressed.toList.map(_.getMessage), List("close a"))
      assertEquals(log.entries.drop(3), Vector("close c", "close b", "close a"))
      // What using it threw is not lost to a release's failure.
      val used = intercept[IllegalStateException](all.use(_ => throw new IllegalStateException("use")))
      assertEquals(used.getMessage, "use")
      assertEquals(used.getSuppressed.toList.map(_.getMessage), List("close c"))
  }
}
