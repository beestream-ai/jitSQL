/*
 * Copyright (c) 2026 Beestream Ltd.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package ai.beestream.jitsql.spark

import java.math.{BigDecimal => JBigDecimal}

import scala.collection.mutable
import scala.jdk.CollectionConverters._

import org.apache.calcite.avatica.util.TimeUnitRange
import org.apache.calcite.rel.RelNode
import org.apache.calcite.rel.core.JoinRelType
import org.apache.calcite.rel.`type`.RelDataType
import org.apache.calcite.rex.{RexNode, RexSubQuery}
import org.apache.calcite.sql.`type`.SqlTypeName
import org.apache.calcite.sql.fun.SqlStdOperatorTable
import org.apache.calcite.tools.RelBuilder
import org.apache.calcite.util.DateString
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate._
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

import ai.beestream.jitsql.columnar.{Catalog, SqlType}

/**
 * A Spark optimized logical plan as a Calcite logical plan over jitSQL's tables, whose fields are the Spark
 * plan's output in order. Only the operators and expressions jitSQL's translator knows are converted; anything
 * else throws [[UnsupportedOperationException]].
 *
 * A Parquet relation is a jitSQL table when its directory is named as the table; a cast of one of its columns
 * to the decimal scale jitSQL keeps for it is the column itself.
 */
final class CatalystToCalcite(builder: RelBuilder, catalog: Catalog, schema: String) {

  private def unsupported(what: Any): Nothing =
    throw new UnsupportedOperationException(s"Spark ${what.getClass.getSimpleName}: $what".take(300))

  /** `plan` as a Calcite plan, its fields in the order of `plan.output`. */
  def convert(plan: LogicalPlan): RelNode = {
    val fields = rel(plan)
    // The plan's output order: a projection when the conversion's fields differ.
    val at = plan.output.map(a => fields.getOrElse(a.exprId, unsupported(a)))
    if (at != builder.peek().getRowType.getFieldList.asScala.indices) {
      builder.project(at.map(i => builder.field(i)).asJava, plan.output.map(_.name).asJava, true)
    }
    builder.build()
  }

  /** Field index on the builder's top node of each attribute `plan` outputs. */
  private type Fields = Map[ExprId, Int]

  /** Columns read from a jitSQL table (exprId to its table column name), for the cast rule. */
  private val columns = mutable.Map[ExprId, SqlType]()

  private def rel(plan: LogicalPlan): Fields = plan match {
    case l: LogicalRelation => relation(l)
    case Project(list, child) =>
      val in = rel(child)
      val exprs = list.map(e => rex(e, in))
      builder.project(exprs.asJava, list.map(_.name).asJava, true)
      list.zipWithIndex.map { case (e, i) => e.exprId -> i }.toMap
    case Filter(cond, child) =>
      val in = rel(child)
      builder.filter(rex(cond, in))
      in
    case j: Join => join(j)
    case a: Aggregate => aggregate(a)
    case Sort(order, _, child, _) =>
      val in = rel(child)
      builder.sort(order.map(sortKey(_, in)).asJava)
      in
    case GlobalLimit(IntegerLiteral(n), LocalLimit(_, child)) =>
      val in = rel(child)
      builder.limit(0, n)
      in
    case GlobalLimit(IntegerLiteral(n), child) =>
      val in = rel(child)
      builder.limit(0, n)
      in
    case u: Union if !u.byName && !u.allowMissingCol =>
      u.children.foreach { c =>
        val in = rel(c)
        val at = c.output.map(a => in(a.exprId))
        builder.project(at.map(i => builder.field(i)).asJava)
      }
      builder.union(true, u.children.size)
      u.output.zipWithIndex.map { case (a, i) => a.exprId -> i }.toMap
    case other => unsupported(other)
  }

  private def relation(l: LogicalRelation): Fields = l.relation match {
    case fs: HadoopFsRelation =>
      val paths = fs.location.rootPaths
      if (paths.size != 1) unsupported(l)
      val table = paths.head.getName.stripSuffix(".parquet")
      val def0 = try catalog.table(table) catch { case _: RuntimeException => unsupported(l) }
      builder.scan(schema, table)
      val names = l.output.map(_.name)
      builder.project(names.map(n => builder.field(n): RexNode).asJava, names.asJava, true)
      l.output.foreach(a => columns(a.exprId) = def0.column(a.name).`type`())
      l.output.zipWithIndex.map { case (a, i) => a.exprId -> i }.toMap
    case _ => unsupported(l)
  }

  private def join(j: Join): Fields = {
    val left = rel(j.left)
    val leftCount = builder.peek().getRowType.getFieldCount
    val right = rel(j.right)
    val both = left ++ right.map { case (k, v) => k -> (v + leftCount) }
    // The condition over the two inputs: fields of the left then the right.
    val cond = j.condition.map(c => rexTwo(c, both, leftCount)).getOrElse(builder.literal(true))
    val t = j.joinType match {
      case Inner | Cross => JoinRelType.INNER
      case LeftOuter => JoinRelType.LEFT
      case RightOuter => JoinRelType.RIGHT
      case FullOuter => JoinRelType.FULL
      case LeftSemi => JoinRelType.SEMI
      case LeftAnti => JoinRelType.ANTI
      case other => unsupported(other)
    }
    builder.join(t, cond)
    if (t == JoinRelType.SEMI || t == JoinRelType.ANTI) left else both
  }

  /** `e` over a join's two inputs, both on the builder's stack. */
  private def rexTwo(e: Expression, fields: Fields, leftCount: Int): RexNode =
    convertExpr(e, a => {
      val i = fields.getOrElse(a.exprId, unsupported(a))
      if (i < leftCount) builder.field(2, 0, i) else builder.field(2, 1, i - leftCount)
    })

  private def aggregate(a: Aggregate): Fields = {
    val in = rel(a.child)
    val aggs = mutable.ArrayBuffer[AggregateExpression]()
    a.aggregateExpressions.foreach(_.foreach {
      case ae: AggregateExpression if !aggs.exists(_.semanticEquals(ae)) => aggs += ae
      case _ =>
    })
    // The input as the grouping keys in order, then each aggregate's arguments: Calcite orders an aggregate's
    // keys by field, so keys first keep Spark's order.
    val exprs = mutable.ArrayBuffer[RexNode]()
    a.groupingExpressions.foreach(e => exprs += rex(e, in))
    val args = aggs.map { ae =>
      if (ae.filter.isDefined) unsupported(ae)
      val children = ae.aggregateFunction match {
        case Count(Seq(Literal(1, _))) if !ae.isDistinct => Nil
        case Count(cs) => cs
        case f => f.children.take(1)
      }
      children.map { c => exprs += rex(c, in); exprs.size - 1 }
    }
    builder.project(exprs.asJava)
    val calls = aggs.zip(args).map { case (ae, at) =>
      val d = ae.isDistinct
      val xs = at.map(i => builder.field(i): RexNode)
      ae.aggregateFunction match {
        case _: Sum => builder.sum(d, null, xs.head)
        case Count(Seq(Literal(1, _))) if !d => builder.count(false, null)
        case _: Count => builder.count(d, null, xs.asJava)
        case _: Average => builder.avg(d, null, xs.head)
        case _: Min => builder.min(null, xs.head)
        case _: Max => builder.max(null, xs.head)
        case _: StddevSamp => builder.aggregateCall(SqlStdOperatorTable.STDDEV_SAMP, xs.head)
        case _: First => builder.aggregateCall(SqlStdOperatorTable.ANY_VALUE, xs.head)
        case other => unsupported(other)
      }
    }
    val keys = a.groupingExpressions.indices.map(i => builder.field(i): RexNode)
    builder.aggregate(builder.groupKey(keys.asJava), calls.asJava)
    val g = a.groupingExpressions.size
    // The aggregate's outputs over the grouping keys and the aggregate calls.
    def out(e: Expression): RexNode = e match {
      case ae: AggregateExpression => builder.field(g + aggs.indexWhere(_.semanticEquals(ae)))
      case _ if a.groupingExpressions.exists(_.semanticEquals(e)) => builder.field(a.groupingExpressions.indexWhere(_.semanticEquals(e)))
      case ar: AttributeReference => unsupported(ar)
      case other => convertExpr(other, _ => unsupported(other), Some(out))
    }
    val list = a.aggregateExpressions
    builder.project(list.map(e => out(e match { case Alias(c, _) => c; case x => x })).asJava, list.map(_.name).asJava, true)
    list.zipWithIndex.map { case (e, i) => e.exprId -> i }.toMap
  }

  private def sortKey(o: SortOrder, in: Fields): RexNode = {
    var r = rex(o.child, in)
    if (o.direction == Descending) r = builder.desc(r)
    if (o.nullOrdering == NullsFirst) builder.nullsFirst(r) else builder.nullsLast(r)
  }

  private def rex(e: Expression, in: Fields): RexNode =
    convertExpr(e, a => builder.field(in.getOrElse(a.exprId, unsupported(a))))

  private def factory = builder.getTypeFactory

  private def sqlType(t: DataType): RelDataType = {
    val r = t match {
      case IntegerType => factory.createSqlType(SqlTypeName.INTEGER)
      case LongType => factory.createSqlType(SqlTypeName.BIGINT)
      case ShortType => factory.createSqlType(SqlTypeName.SMALLINT)
      case ByteType => factory.createSqlType(SqlTypeName.TINYINT)
      case DoubleType => factory.createSqlType(SqlTypeName.DOUBLE)
      case FloatType => factory.createSqlType(SqlTypeName.REAL)
      case d: DecimalType => factory.createSqlType(SqlTypeName.DECIMAL, d.precision, d.scale)
      case DateType => factory.createSqlType(SqlTypeName.DATE)
      case StringType => factory.createSqlType(SqlTypeName.VARCHAR)
      case BooleanType => factory.createSqlType(SqlTypeName.BOOLEAN)
      case other => unsupported(other)
    }
    factory.createTypeWithNullability(r, true)
  }

  /**
   * `e` as a Calcite expression; `attr` gives an attribute's field, and `inner`, when given, converts operands
   * (an aggregate's outputs substitute their grouping keys and aggregate calls).
   */
  private def convertExpr(e: Expression, attr: AttributeReference => RexNode, inner: Option[Expression => RexNode] = None): RexNode = {
    def r(x: Expression): RexNode = inner.map(_(x)).getOrElse(convertExpr(x, attr, None))
    def call(op: org.apache.calcite.sql.SqlOperator, xs: Expression*): RexNode = builder.call(op, xs.map(r): _*)
    def like(x: Expression, pattern: String): RexNode = builder.call(SqlStdOperatorTable.LIKE, r(x), builder.literal(pattern))
    def escape(s: String): String = s.replace("%", "\\%").replace("_", "\\_")
    e match {
      case a: AttributeReference => attr(a)
      case Alias(c, _) => r(c)
      case Literal(null, t) => builder.getRexBuilder.makeNullLiteral(sqlType(t))
      case Literal(v, t) => t match {
        case IntegerType | ShortType | ByteType => builder.literal(v.asInstanceOf[Number].intValue())
        case LongType => builder.literal(v.asInstanceOf[Long])
        case d: DecimalType => builder.getRexBuilder.makeExactLiteral(v.asInstanceOf[Decimal].toJavaBigDecimal,
          factory.createSqlType(SqlTypeName.DECIMAL, d.precision, d.scale))
        case DoubleType => builder.getRexBuilder.makeApproxLiteral(JBigDecimal.valueOf(v.asInstanceOf[Double]))
        case StringType => builder.literal(v.asInstanceOf[UTF8String].toString)
        case DateType => builder.getRexBuilder.makeDateLiteral(DateString.fromDaysSinceEpoch(v.asInstanceOf[Int]))
        case BooleanType => builder.literal(v.asInstanceOf[Boolean])
        case other => unsupported(other)
      }
      // A jitSQL column cast to its own decimal scale is the column.
      case Cast(a: AttributeReference, d: DecimalType, _, _)
        if columns.get(a.exprId).exists(c => c.kind() == SqlType.Kind.DECIMAL && c.scale() == d.scale) => r(a)
      case Cast(c, t, _, _) => builder.cast(r(c), sqlType(t).getSqlTypeName,
        t match { case d: DecimalType => d.precision; case _ => -1 }, t match { case d: DecimalType => d.scale; case _ => -1 })
      case CheckOverflow(c, _, _) => r(c)
      case KnownNotNull(c) => r(c)
      case KnownFloatingPointNormalized(c) => r(c)
      case Add(x, y, _) => call(SqlStdOperatorTable.PLUS, x, y)
      case Subtract(x, y, _) => call(SqlStdOperatorTable.MINUS, x, y)
      case Multiply(x, y, _) => call(SqlStdOperatorTable.MULTIPLY, x, y)
      case Divide(x, y, _) => call(SqlStdOperatorTable.DIVIDE, x, y)
      case UnaryMinus(x, _) => call(SqlStdOperatorTable.UNARY_MINUS, x)
      case Abs(x, _) => call(SqlStdOperatorTable.ABS, x)
      case EqualTo(x, y) => call(SqlStdOperatorTable.EQUALS, x, y)
      case LessThan(x, y) => call(SqlStdOperatorTable.LESS_THAN, x, y)
      case LessThanOrEqual(x, y) => call(SqlStdOperatorTable.LESS_THAN_OR_EQUAL, x, y)
      case GreaterThan(x, y) => call(SqlStdOperatorTable.GREATER_THAN, x, y)
      case GreaterThanOrEqual(x, y) => call(SqlStdOperatorTable.GREATER_THAN_OR_EQUAL, x, y)
      case Not(EqualTo(x, y)) => call(SqlStdOperatorTable.NOT_EQUALS, x, y)
      case And(x, y) => call(SqlStdOperatorTable.AND, x, y)
      case Or(x, y) => call(SqlStdOperatorTable.OR, x, y)
      case Not(x) => call(SqlStdOperatorTable.NOT, x)
      case IsNull(x) => call(SqlStdOperatorTable.IS_NULL, x)
      case IsNotNull(x) => call(SqlStdOperatorTable.IS_NOT_NULL, x)
      case In(x, list) => builder.or(list.map(v => builder.call(SqlStdOperatorTable.EQUALS, r(x), r(v))).asJava)
      case InSet(x, set) =>
        builder.or(set.toSeq.map(v => builder.call(SqlStdOperatorTable.EQUALS, r(x), r(Literal(v, x.dataType)))).asJava)
      case Like(x, Literal(p: UTF8String, StringType), '\\') => like(x, p.toString)
      case StartsWith(x, Literal(p: UTF8String, StringType)) => like(x, escape(p.toString) + "%")
      case EndsWith(x, Literal(p: UTF8String, StringType)) => like(x, "%" + escape(p.toString))
      case Contains(x, Literal(p: UTF8String, StringType)) => like(x, "%" + escape(p.toString) + "%")
      case CaseWhen(branches, otherwise) =>
        val ops = branches.flatMap { case (c, v) => Seq(r(c), r(v)) } ++
          Seq(otherwise.map(r).getOrElse(builder.getRexBuilder.makeNullLiteral(sqlType(e.dataType))))
        builder.call(SqlStdOperatorTable.CASE, ops: _*)
      case If(c, x, y) => builder.call(SqlStdOperatorTable.CASE, r(c), r(x), r(y))
      case Substring(s, p, l) => call(SqlStdOperatorTable.SUBSTRING, s, p, l)
      case Year(d) => builder.call(SqlStdOperatorTable.EXTRACT, builder.getRexBuilder.makeFlag(TimeUnitRange.YEAR), r(d))
      case Coalesce(xs) => builder.call(SqlStdOperatorTable.COALESCE, xs.map(r): _*)
      case Upper(x) => call(SqlStdOperatorTable.UPPER, x)
      case Lower(x) => call(SqlStdOperatorTable.LOWER, x)
      case s: ScalarSubquery if s.outerAttrs.isEmpty && s.joinCond.isEmpty =>
        val sub = new CatalystToCalcite(builder, catalog, schema).convert(s.plan)
        RexSubQuery.scalar(sub)
      case other => unsupported(other)
    }
  }
}
