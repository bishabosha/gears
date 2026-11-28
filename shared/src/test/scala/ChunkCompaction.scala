package gears.async.streams

/** What a chunk is made of once it has been copied into one array, which only the streams can see. */
class ChunkCompaction extends munit.FunSuite {

  private def arrayOf[A](chunk: Chunk[A]): Class[?] = chunk match
    case leaf: Chunk.Leaf[A @unchecked] => leaf.arrayClass
    case _                              => fail("not one array")

  test("a chunk is compacted into an array of its own kind: primitives are not boxed") {
    val ints = Chunk(1, 2) ++ Chunk(3) ++ Chunk(4, 5)
    assertEquals(arrayOf(ints.compact), classOf[Array[Int]])
    assertEquals(ints.compact.toArray.toList, List(1, 2, 3, 4, 5))
    val doubles = Chunk(1.5) ++ Chunk(2.5)
    assertEquals(arrayOf(doubles.compact), classOf[Array[Double]])
    val bytes = ByteChunk.wrap(Array[Byte](1, 2)) ++ Chunk(3.toByte) ++ ByteChunk.wrap(Array[Byte](4)).map(b => b)
    assert(bytes.compact.isInstanceOf[Chunk.Bytes])
    assertEquals(bytes.compact.toArray.toList, List[Byte](1, 2, 3, 4))
    val words = Chunk("a") ++ Chunk("b", "c")
    assertEquals(words.compact.toArray.toList, List("a", "b", "c"))
    // A cut of a chunk is compacted to the cut alone.
    assertEquals(ints.drop(1).take(3).compact.toArray.toList, List(2, 3, 4))
  }

  test("a chunk of more than one kind of array is compacted into references") {
    val mixed: Chunk[Any] = (Chunk(1, 2): Chunk[Any]) ++ Chunk("three") ++ Chunk(4.0)
    assertEquals(arrayOf(mixed.compact), classOf[Array[AnyRef]])
    assertEquals(mixed.compact.toArray.toList, List[Any](1, 2, "three", 4.0))
  }

  test("a chunk joined past the depth limit is compacted, in its own kind") {
    var ints: Chunk[Int] = Chunk.empty
    for i <- 0 until 10 * Chunk.MaxDepth do
      ints ++= Chunk(i)
      assert(ints.depth <= Chunk.MaxDepth)
    assertEquals(ints.toArray.toList, List.range(0, 10 * Chunk.MaxDepth))
    assertEquals(arrayOf(ints.compact), classOf[Array[Int]])
    // The last compaction's array is the deepest piece of the chunk as it is now.
    var deepest: Chunk[Int] = ints
    while deepest.isInstanceOf[Chunk.Conc[?]] do deepest = deepest.asInstanceOf[Chunk.Conc[Int]].left
    assertEquals(arrayOf(deepest), classOf[Array[Int]])
    assert(deepest.size > 1)
  }
}
