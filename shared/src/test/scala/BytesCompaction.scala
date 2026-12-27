package gears.async.streams

/** What bytes are in once they have been copied into one array, which only the streams can see. */
class BytesCompaction extends munit.FunSuite {

  private def bytes(xs: Int*): Bytes = Bytes.wrap(xs.map(_.toByte).toArray)

  test("joined bytes are compacted into one array, and a cut of them to the cut alone") {
    val joined = bytes(1, 2) ++ bytes(3) ++ bytes(4, 5)
    assert(!joined.isInstanceOf[Bytes.Piece])
    assert(joined.compact.isInstanceOf[Bytes.Piece])
    assertEquals(joined.compact.toArray.toList, List[Byte](1, 2, 3, 4, 5))
    assertEquals(joined.drop(1).take(3).compact.toArray.toList, List[Byte](2, 3, 4))
  }

  test("bytes joined past the depth limit are compacted") {
    val n = 10 * Bytes.MaxDepth
    var built = Bytes.empty
    for i <- 0 until n do
      built ++= bytes(i)
      assert(built.depth <= Bytes.MaxDepth)
    assertEquals(built.toArray.toList, List.tabulate(n)(_.toByte))
    // The last compaction's array is the deepest piece of them as they are now.
    var deepest = built
    var down = true
    while down do
      deepest match
        case joined: Bytes.Joined => deepest = joined.left
        case _                    => down = false
    assert(deepest.size > 1)
  }
}
