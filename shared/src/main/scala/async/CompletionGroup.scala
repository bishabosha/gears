package gears.async
import scala.collection.mutable
import scala.util.Success

import Future.Promise

/** A group of cancellable objects that are completed together. Cancelling the group means cancelling all its
  * uncompleted members.
  *
  * What is to be done as the group ends may be added to it too (`defer`). The end undoes what was done in the group,
  * the last first: a member is cancelled and waited for before what was deferred ahead of it is done, and after what
  * was deferred since. So what a member may use, being there as it began, is there until it is over.
  */
class CompletionGroup extends Cancellable.Tracking:
  import CompletionGroup.Part

  // All guarded by the monitor.
  private var top: Part = Part(null, null) // those added since the last thing was deferred, if any was
  private var ending = false
  private var ended = false
  private var cancelWait: Promise[Unit] | Null = null // of whoever waits until `top` has no members
  @volatile private var canceled: Boolean = false // written with the monitor held, and read by any thread

  /** Cancel all members, whenever they were added: what was deferred is done as the group ends. */
  def cancel(): Unit =
    synchronized:
      if canceled then Seq.empty
      else
        canceled = true
        Iterator.iterate[Part | Null](top)(_.nn.below).takeWhile(_ != null).flatMap(_.nn.all).toSeq
    .foreach(_.cancel())

  /** Has `last` done as the group ends, once the members added from here on are over, and before those added so far are
    * cancelled. Not where the group has ended, and then it is `false`.
    */
  private[async] def defer(last: Async ?=> Unit): Boolean = synchronized:
    if !ended then top = Part(() => async ?=> last(using async), top)
    !ended

  /** Undoes what was done in the group, the last first, whatever fails or is cancelled meanwhile: the first failure of
    * what was deferred is thrown at the end of it, with the others suppressed in it.
    */
  private[async] def end()(using async: Async): Unit =
    val waiting = if CompletionGroup.Unlinked == async.group then async else async.withGroup(CompletionGroup.Unlinked)
    var failure: Throwable | Null = null
    while
      val members = synchronized:
        ending = true
        if top.below == null then canceled = true
        top.all
      members.foreach(_.cancel())
      waitForTop()(using waiting.uninterrupted)
      // Unless something was added meanwhile, by one that is going on still: that is next, then.
      val (last, more) = synchronized:
        val part = top
        if !part.isEmpty then (null, true)
        else if part.below == null then
          ended = true
          (null, false)
        else
          top = part.below.nn
          (part.last, true)
      if last != null then
        try uninterruptible(last())
        catch
          case e: Throwable => if failure == null then failure = e else if e ne failure then failure.addSuppressed(e)
      more
    do ()
    unlink()
    if failure != null then throw failure

  private def waitForTop()(using Async): Unit =
    val wait = synchronized:
      if !top.isEmpty && cancelWait == null then cancelWait = Promise()
      cancelWait
    if wait != null then
      wait.await
      synchronized { if cancelWait eq wait then cancelWait = null }

  /** Wait for all members of the group to complete and unlink themselves. */
  private[async] def waitCompletion()(using Async): Unit =
    waitForTop()
    unlink()

  /** Add given member to the members set. If the group has already been cancelled, cancels that member immediately. */
  def add(member: Cancellable): Unit =
    if register(member) then member.cancel()

  /** Adds `member` to the current group. Note that the caller has to manually cancel the member if this function
    * returns `true`.
    * @return
    *   Whether the group has already been cancelled.
    */
  private[async] def register(member: Cancellable): Boolean = synchronized:
    top.add(member) // Add this member no matter what since we'll wait for it still
    canceled || ending

  /** Remove given member from the members set if it is an element */
  def drop(member: Cancellable): Unit =
    // Whoever waits for the group to be empty is told with the monitor let go: telling them runs their listeners.
    val emptied = synchronized:
      var part: Part | Null = top
      while part != null && !part.remove(member) do part = part.below
      if top.isEmpty then cancelWait else null
    if emptied != null then emptied.complete(Success(()))

  def isCancelled = canceled

object CompletionGroup:
  /** The members added since `last` was deferred, over those added before it. */
  private final class Part(val last: (() => Async ?=> Unit) | Null, val below: Part | Null):
    private var members: mutable.Set[Cancellable] | Null = null // made with the first, as most have none
    def isEmpty: Boolean = members == null || members.nn.isEmpty
    def all: Seq[Cancellable] = if members == null then Nil else members.nn.toSeq
    def add(member: Cancellable): Unit =
      if members == null then members = mutable.Set()
      members.nn += member
    def remove(member: Cancellable): Boolean = members != null && members.nn.remove(member)

  /** A sentinel group of cancellables that are in fact not linked to any real group. `cancel`, `add`, and `drop` do
    * nothing when called on this group.
    */
  object Unlinked extends CompletionGroup:
    override def cancel(): Unit = ()
    override private[async] def end()(using Async): Unit = ()
    override private[async] def waitCompletion()(using Async): Unit = ()
    override def add(member: Cancellable): Unit = ()
    override private[async] def register(member: Cancellable): Boolean = false
    override def drop(member: Cancellable): Unit = ()
  end Unlinked

end CompletionGroup
