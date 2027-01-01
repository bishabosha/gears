package gears.async
import scala.collection.mutable
import scala.util.Success

import Future.Promise

/** A group of cancellable objects that are completed together. Cancelling the group means cancelling all its
  * uncompleted members.
  *
  * What is to be done as the group ends may be added to it too (`defer`): it is done once every member is over, the
  * last first. So what a member uses is there until it is over, whoever opened it, and when.
  */
class CompletionGroup extends Cancellable.Tracking:
  // All guarded by the monitor.
  private var members: mutable.Set[Cancellable] | Null = null // made with the first, as most groups have none
  private var deferred = List.empty[() => Async ?=> Unit] // the last first
  private var ended = false
  private var cancelWait: Promise[Unit] | Null = null // of whoever waits until there are no members
  @volatile private var canceled: Boolean = false // written with the monitor held, and read by any thread

  /** The group this one ends before, as what is done in this is done within that; or `null`, where it is none's. */
  @volatile private[async] var within: CompletionGroup | Null = null

  /** Whether this ends with the one it is within, and not before: for a scope that gave what it has to another. */
  @volatile private[async] var handedOver = false

  /** Whether this has ended by the time `other` has: it is that, or within it. */
  private[async] def endsBy(other: CompletionGroup): Boolean =
    var last = other
    while last.handedOver do last = last.within.nn
    var group: CompletionGroup | Null = this
    while group != null && (group ne last) do group = group.nn.within
    group != null

  private def isEmpty: Boolean = members == null || members.nn.isEmpty

  /** Cancel all members: what was deferred is done as the group ends. */
  def cancel(): Unit =
    synchronized:
      if canceled || isEmpty then
        canceled = true
        Seq.empty
      else
        canceled = true
        members.nn.toSeq
    .foreach(_.cancel())

  /** Has `last` done as the group ends, once its members are over, and before what was deferred earlier. Not where the
    * group has ended, and then it is `false`.
    */
  private[async] def defer(last: Async ?=> Unit): Boolean = synchronized:
    if !ended then deferred = (() => async ?=> last(using async)) :: deferred
    !ended

  /** Cancels the members, waits for them, and does what was deferred, whatever fails or is cancelled meanwhile: the
    * first failure of what was deferred is thrown at the end of it, with the others suppressed in it.
    */
  private[async] def end()(using async: Async): Unit =
    val waiting = if CompletionGroup.Unlinked == async.group then async else async.withGroup(CompletionGroup.Unlinked)
    var failure: Throwable | Null = null
    cancel()
    while
      waitForMembers()(using waiting.uninterrupted)
      // Unless something was added meanwhile, cancelled at once: it is waited for next, then.
      val (last, more) = synchronized:
        if !isEmpty then (null, true)
        else if deferred.isEmpty then
          ended = true
          (null, false)
        else
          val last = deferred.head
          deferred = deferred.tail
          (last, true)
      if last != null then
        try uninterruptibleIn(this)(last()) // while what was deferred earlier is there still
        catch
          case e: Throwable => if failure == null then failure = e else if e ne failure then failure.addSuppressed(e)
      more
    do ()
    unlink()
    if failure != null then throw failure

  private def waitForMembers()(using Async): Unit =
    val wait = synchronized:
      if !isEmpty && cancelWait == null then cancelWait = Promise()
      cancelWait
    if wait != null then
      wait.await
      synchronized { if cancelWait eq wait then cancelWait = null }

  /** Wait for all members of the group to complete and unlink themselves. */
  private[async] def waitCompletion()(using Async): Unit =
    waitForMembers()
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
    if members == null then members = mutable.Set()
    members.nn += member // Add this member no matter what since we'll wait for it still
    canceled

  /** Remove given member from the members set if it is an element */
  def drop(member: Cancellable): Unit =
    // Whoever waits for the group to be empty is told with the monitor let go: telling them runs their listeners.
    val emptied = synchronized:
      if members != null then members.nn -= member
      if isEmpty then cancelWait else null
    if emptied != null then emptied.complete(Success(()))

  def isCancelled = canceled

object CompletionGroup:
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
