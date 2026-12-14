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

import java.math.{BigDecimal => JBigDecimal, RoundingMode}
import java.nio.file.Path
import java.util.concurrent.ConcurrentHashMap
import java.util.function.Supplier

import scala.jdk.CollectionConverters._

import org.apache.calcite.jdbc.CalciteSchema
import org.apache.calcite.rel.RelNode
import org.apache.calcite.tools.{Frameworks, RelBuilder}
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{SparkSession, SparkSessionExtensions}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, GenericInternalRow, UnsafeProjection}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, GlobalLimit, LogicalPlan, ReturnAnswer}
import org.apache.spark.sql.execution.{LeafExecNode, SparkPlan, SparkStrategy}
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

import ai.beestream.jitsql.calcite.{JitsqlCalcite, JitsqlSchema, JitsqlTypeSystem}
import ai.beestream.jitsql.columnar.SqlType
import ai.beestream.jitsql.runtime.Engine

/**
 * jitSQL under Apache Spark SQL. [[JitsqlSpark.install]] declares a jitSQL engine's tables as temporary views
 * of their Parquet files and adds a planner strategy: every largest subtree of a query's optimized plan that
 * holds an aggregate or a limit, and that jitSQL runs, becomes a [[JitsqlExec]] leaf, and Spark plans the rest.
 * A subtree goes to jitSQL through Calcite: the Catalyst plan becomes a Calcite plan, which jitsql-calcite
 * normalizes and translates as for any other Calcite engine.
 *
 * {{{
 * JitsqlSpark.install(spark, engine, data, Engine.Mode.CPU_RESIDENT)
 * spark.sql("SELECT l_returnflag, sum(l_quantity) FROM lineitem GROUP BY l_returnflag").show()
 * }}}
 *
 * For `spark.sql.extensions`, [[JitsqlExtensions]] adds the same strategy for whatever engine was installed.
 */
object JitsqlSpark {
  /** The installed engine, for the strategy of sessions built with [[JitsqlExtensions]]. */
  @volatile private var current: Option[Installed] = None

  private[spark] final case class Installed(engine: Engine, mode: Engine.Mode, builder: () => RelBuilder) {
    val repeats: java.util.Set[String] = ConcurrentHashMap.newKeySet[String]()
  }

  /** Declares `engine`'s tables (in `data/<table>`) as views in `spark` and adds jitSQL's strategy to it. */
  def install(spark: SparkSession, engine: Engine, data: Path, mode: Engine.Mode): Unit = {
    val catalog = engine.catalog()
    val names = catalog.tables().asScala.map(_.name()).toList
    val root = CalciteSchema.createRootSchema(false).plus()
    root.add(JitsqlCalcite.SCHEMA, new JitsqlSchema(catalog, names.asJava, data, engine))
    val config = Frameworks.newConfigBuilder().defaultSchema(root).typeSystem(JitsqlTypeSystem.INSTANCE).build()
    current = Some(Installed(engine, mode, () => RelBuilder.create(config)))
    for (t <- catalog.tables().asScala) {
      // Decimal columns as jitSQL keeps them, whatever the Parquet type.
      val cols = t.columns().asScala.map { c =>
        if (c.`type`().kind() == SqlType.Kind.DECIMAL) s"CAST(`${c.name()}` AS DECIMAL(18, ${c.`type`().scale()})) AS `${c.name()}`"
        else s"`${c.name()}`"
      }
      spark.read.parquet(data.resolve(t.name()).toAbsolutePath.toString).selectExpr(cols.toSeq: _*).createOrReplaceTempView(t.name())
    }
    if (!spark.experimental.extraStrategies.exists(_.isInstanceOf[JitsqlStrategy])) {
      spark.experimental.extraStrategies = spark.experimental.extraStrategies :+ new JitsqlStrategy
    }
  }

  /** Removes the installed engine: the strategy plans nothing until the next [[install]]. */
  def uninstall(): Unit = current = None

  /** What the strategy ran on jitSQL, and why it did not run the subtrees it tried. */
  val offloaded: java.util.List[String] = java.util.Collections.synchronizedList(new java.util.ArrayList[String]())
  val refused: java.util.List[String] = java.util.Collections.synchronizedList(new java.util.ArrayList[String]())

  private[spark] def installed: Option[Installed] = current

  /** Subtrees jitSQL planned but failed to run: Spark plans them. */
  private[spark] val failed: java.util.Set[LogicalPlan] = ConcurrentHashMap.newKeySet[LogicalPlan]()

  /** A jitSQL result value as Spark's internal value of `t`. */
  private[spark] def internal(v: Any, t: DataType): Any = (v, t) match {
    case (null, _) => null
    case (n: Number, IntegerType) => n.intValue()
    case (n: Number, LongType) => n.longValue()
    case (n: Number, ShortType) => n.shortValue()
    case (n: Number, ByteType) => n.byteValue()
    case (n: Number, DoubleType) => n.doubleValue()
    case (n: Number, FloatType) => n.floatValue()
    case (n: Number, d: DecimalType) =>
      val b = n match {
        case b: JBigDecimal => b
        case b: java.math.BigInteger => new JBigDecimal(b)
        case x => JBigDecimal.valueOf(x.doubleValue())
      }
      Decimal(b.setScale(d.scale, RoundingMode.HALF_UP), d.precision, d.scale)
    case (n: Number, DateType) => n.intValue()
    case (d: java.time.LocalDate, DateType) => d.toEpochDay.toInt
    case (s, StringType) => UTF8String.fromString(s.toString)
    case (b: Boolean, BooleanType) => b
    case (x, other) => throw new UnsupportedOperationException(s"jitSQL value ${x.getClass.getSimpleName} as $other")
  }
}

/** Plans a subtree jitSQL runs as a [[JitsqlExec]]. */
final class JitsqlStrategy extends SparkStrategy {
  override def apply(plan: LogicalPlan): Seq[SparkPlan] = plan match {
    // The root marker: the query whole, before Spark's limit strategies take the top apart.
    case ReturnAnswer(child) => offload(child)
    case _ => offload(plan)
  }

  private def offload(plan: LogicalPlan): Seq[SparkPlan] = JitsqlSpark.installed match {
    case Some(in) if worthIt(plan) && !JitsqlSpark.failed.contains(plan.canonicalized) =>
      val refused = new java.util.ArrayList[String]()
      try {
        val builder = in.builder()
        val rel: RelNode = new CatalystToCalcite(builder, in.engine.catalog(), JitsqlCalcite.SCHEMA).convert(plan)
        val normal = JitsqlCalcite.normalize(rel)
        if (java.lang.Boolean.getBoolean("jitsql.spark.debug")) {
          System.err.println("== " + plan.nodeName + "\n" + org.apache.calcite.plan.RelOptUtil.toString(normal))
          try System.err.println(ai.beestream.jitsql.calcite.PlanTranslator.translate(normal, in.engine.catalog()).node())
          catch { case e: RuntimeException => System.err.println("not translated: " + e) }
        }
        val run = JitsqlCalcite.prepareWhole(in.engine, in.mode, normal, in.repeats, refused, false)
        if (run == null) {
          JitsqlSpark.refused.add(plan.nodeName + ": " + refused.get(0))
          Nil
        } else {
          JitsqlSpark.offloaded.add(plan.nodeName)
          Seq(JitsqlExec(plan.output, run, plan))
        }
      } catch {
        case e: RuntimeException =>
          JitsqlSpark.refused.add(plan.nodeName + ": " + e.getMessage)
          Nil
      }
    case _ => Nil
  }

  /** A subtree whose result is small enough to hand back: it aggregates or it ends in a limit. */
  private def worthIt(plan: LogicalPlan): Boolean =
    plan.isInstanceOf[GlobalLimit] || plan.exists(_.isInstanceOf[Aggregate])
}

/** A jitSQL result: the subtree runs on jitSQL when Spark executes this node. */
final case class JitsqlExec(output: Seq[Attribute], @transient run: Supplier[java.util.List[Array[AnyRef]]], @transient logical: LogicalPlan)
  extends LeafExecNode {
  override protected def doExecute(): RDD[InternalRow] = {
    val types = output.map(_.dataType)
    val unsafe = UnsafeProjection.create(schema)
    val result = try run.get() catch {
      case e: RuntimeException =>
        // jitSQL failed after planning: Spark runs the subtree itself, and plans it so from now on.
        JitsqlSpark.refused.add(s"${logical.nodeName} at run: ${e.getMessage}")
        JitsqlSpark.failed.add(logical.canonicalized)
        return org.apache.spark.sql.classic.SparkSession.active.sessionState.executePlan(logical).toRdd
    }
    val rows = result.asScala.map { r =>
      unsafe(new GenericInternalRow(r.indices.map(i => JitsqlSpark.internal(r(i), types(i))).toArray)).copy(): InternalRow
    }.toSeq
    sparkContext.parallelize(rows, 1)
  }

  override def simpleString(maxFields: Int): String = s"JitsqlExec ${output.mkString("[", ", ", "]")}"
}

/** `spark.sql.extensions` entry: adds jitSQL's strategy, which runs on the engine [[JitsqlSpark.install]] set. */
final class JitsqlExtensions extends (SparkSessionExtensions => Unit) {
  override def apply(e: SparkSessionExtensions): Unit = e.injectPlannerStrategy(_ => new JitsqlStrategy)
}
