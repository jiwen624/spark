/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.spark.sql.catalyst.optimizer

import java.time.{Instant, LocalDate}

import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.dsl.plans._
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.PlanTest
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.RuleExecutor
import org.apache.spark.sql.types.{DateType, TimestampType}

class UnwrapDateTruncInBinaryComparisonSuite extends PlanTest {

  private object Optimize extends RuleExecutor[LogicalPlan] {
    override protected val batches: Seq[Batch] =
      Batch("Unwrap date trunc", FixedPoint(10), UnwrapDateTruncInBinaryComparison) :: Nil
  }

  private val testRelation = LocalRelation(
    $"d".date, $"ts".timestamp, $"s".string, $"st".struct($"d".date))
  private val Seq(d, ts, s, st) = testRelation.output

  private def date(value: String): Literal = Literal(LocalDate.parse(value))
  private def instant(value: String): Literal = Literal(Instant.parse(value))
  private def truncTs(unit: String, zone: String = "America/Los_Angeles"): Expression =
    TruncTimestamp(Literal(unit), ts, Some(zone))

  private def assertRewrite(condition: Expression, expected: Expression): Unit = {
    comparePlans(
      Optimize.execute(testRelation.where(condition).analyze),
      testRelation.where(expected).analyze)
  }

  private def assertUnchanged(condition: Expression): Unit = assertRewrite(condition, condition)

  test("literal at the start of a unit") {
    val month = TruncDate(d, Literal("MM"))
    val (start, end) = (date("2020-03-01"), date("2020-04-01"))
    assertRewrite(month === start, d >= start && d < end)
    assertRewrite(month > start, d >= end)
    assertRewrite(month >= start, d >= start)
    assertRewrite(month < start, d < start)
    assertRewrite(month <= start, d < end)
  }

  test("literal inside a unit") {
    val month = TruncDate(d, Literal("MM"))
    val (middle, end) = (date("2020-03-15"), date("2020-04-01"))
    assertUnchanged(month === middle)
    assertRewrite(month > middle, d >= end)
    assertRewrite(month >= middle, d >= end)
    assertRewrite(month < middle, d < end)
    assertRewrite(month <= middle, d < end)
  }

  test("literal on the left side") {
    val month = TruncDate(d, Literal("MM"))
    val (start, end) = (date("2020-03-01"), date("2020-04-01"))
    assertRewrite(start === month, d >= start && d < end)
    assertRewrite(start < month, d >= end)
    assertRewrite(start <= month, d >= start)
    assertRewrite(start > month, d < start)
    assertRewrite(start >= month, d < end)
  }

  test("range of each unit") {
    Seq(
      "WEEK" -> ("2020-03-02", "2020-03-09"),
      "QUARTER" -> ("2020-01-01", "2020-04-01"),
      "YEAR" -> ("2020-01-01", "2021-01-01")).foreach { case (unit, (start, end)) =>
      assertRewrite(
        TruncDate(d, Literal(unit)) === date(start), d >= date(start) && d < date(end))
    }
    Seq(
      "MILLISECOND" -> ("2020-03-01T08:00:00Z", "2020-03-01T08:00:00.001Z"),
      "SECOND" -> ("2020-03-01T08:00:00Z", "2020-03-01T08:00:01Z"),
      "MINUTE" -> ("2020-03-01T08:00:00Z", "2020-03-01T08:01:00Z"),
      "HOUR" -> ("2020-03-01T08:00:00Z", "2020-03-01T09:00:00Z"),
      "DAY" -> ("2020-03-08T08:00:00Z", "2020-03-09T07:00:00Z"),
      "MONTH" -> ("2020-03-01T08:00:00Z", "2020-04-01T07:00:00Z")).foreach {
      case (unit, (start, end)) =>
        assertRewrite(
          truncTs(unit) === instant(start), ts >= instant(start) && ts < instant(end))
    }
  }

  test("equality is rewritten only if the argument is a column or a struct field") {
    val (start, end) = (date("2020-03-01"), date("2020-04-01"))
    Seq(GetStructField(st, 0), Cast(ts, DateType, Some("UTC"))).foreach { e =>
      assertRewrite(TruncDate(e, Literal("MM")) === start, e >= start && e < end)
    }
    val computed = Cast(s, DateType)
    assertUnchanged(TruncDate(computed, Literal("MM")) === start)
    assertRewrite(TruncDate(computed, Literal("MM")) > start, computed >= end)
  }

  test("comparisons that are not rewritten") {
    val start = date("2020-03-01")
    assertUnchanged(TruncDate(d, Literal("MM")) <=> start)
    assertUnchanged(TruncDate(d, Literal("DAY")) >= start)
    assertUnchanged(TruncDate(d, s) >= start)
    assertUnchanged(TruncDate(d, Literal("YEAR")) >= date("9999-01-01"))
    assertUnchanged(TruncDate(d, Literal("YEAR")) >= Literal(Int.MinValue, DateType))
    assertUnchanged(truncTs("MICROSECOND") >= instant("2020-03-01T08:00:00Z"))
  }

  test("bounds near a time zone offset change are not rewritten") {
    val first = instant("2020-11-01T04:00:00Z")
    val second = instant("2020-11-01T05:00:00Z")
    Seq(first, second).foreach { midnight =>
      assertUnchanged(truncTs("MONTH", "America/Havana") >= midnight)
    }
    assertUnchanged(truncTs("MONTH", "America/Havana") > instant("2020-10-01T04:00:00Z"))
    assertUnchanged(truncTs("DAY", "Pacific/Apia") > instant("2011-12-29T10:00:00Z"))
    assertUnchanged(TruncDate(
      Cast(ts, DateType, Some("America/Havana")), Literal("MM")) >= date("2020-11-01"))
    val otherZone = Cast(Cast(ts, DateType, Some("UTC")), TimestampType, Some("Asia/Tokyo"))
    assertUnchanged(TruncDate(
      Cast(otherZone, DateType, Some("Asia/Tokyo")), Literal("MM")) >= date("2020-03-01"))
  }
}
