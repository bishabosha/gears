//> using scala 3.10.1
// Compiles on 3.10.1, and should not. Rejected by 3.11.0-RC1-bin-20261214-e658a87-NIGHTLY, at the parameter,
// and by 3.10.1 where the parameter's type is written, `(body: Body^) =>`, at the assignment.
import language.experimental.captureChecking

class Body
class Async

trait Streamed[C^]:
  def apply(body: Body^): Option[Body^{body, C}]

def streamed[C^](answer: (a: Async^) ?->{C} Streamed[C]^{a, C}): Streamed[C]^{C} = ???

// An answer made of an earlier call's body, given for a later call.
def app[C^]: Streamed[C]^{C} =
  var last: Option[Body^{C}] = None
  streamed[C]: body =>
    val answer = Some(body)
    val before = last
    last = answer
    if before.isEmpty then answer else before
