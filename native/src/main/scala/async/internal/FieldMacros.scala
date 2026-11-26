package gears.async.internal

import java.lang.invoke.VarHandle
import scala.quoted.*

/** The lookups of `Fields`' handles, written out as Scala Native's compiler needs to find them: with the class, the
  * field's name and its type each a literal.
  */
private[async] object FieldMacros:
  def int[C <: AnyRef: Type, N <: String: Type](using Quotes): Expr[VarHandle] =
    lookup[C, N](quotes.reflect.TypeRepr.of[Int])

  def long[C <: AnyRef: Type, N <: String: Type](using Quotes): Expr[VarHandle] =
    lookup[C, N](quotes.reflect.TypeRepr.of[Long])

  def boolean[C <: AnyRef: Type, N <: String: Type](using Quotes): Expr[VarHandle] =
    lookup[C, N](quotes.reflect.TypeRepr.of[Boolean])

  def ref[C <: AnyRef: Type, N <: String: Type](using Quotes): Expr[VarHandle] =
    lookup[C, N](quotes.reflect.TypeRepr.of[Object])

  /** `MethodHandles.privateLookupIn(classOf[C], MethodHandles.lookup()).findVarHandle(classOf[C], N, classOf[F])`. */
  private def lookup[C <: AnyRef: Type, N <: String: Type](using
      Quotes
  )(field: quotes.reflect.TypeRepr): Expr[VarHandle] =
    import quotes.reflect.*
    val name = TypeRepr.of[N] match
      case ConstantType(StringConstant(name)) => name
      case other => report.errorAndAbort(s"The field's name is a literal string type, not ${other.show}")
    val owner = Literal(ClassOfConstant(TypeRepr.of[C].typeSymbol.typeRef))
    val handles = Ref(Symbol.requiredModule("java.lang.invoke.MethodHandles"))
    val caller = Apply(Select.unique(handles, "lookup"), Nil)
    val lookup = Apply(Select.unique(handles, "privateLookupIn"), List(owner, caller))
    Apply(
      Select.unique(lookup, "findVarHandle"),
      List(owner, Literal(StringConstant(name)), Literal(ClassOfConstant(field)))
    ).asExprOf[VarHandle]
